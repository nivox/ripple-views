use super::{ConfigOverrides, MatrixSpec, Result, invalid};
use rand::{Rng, RngCore, SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs, path::Path};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    Source,
    View,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Timing {
    Setup,
    Benchmark,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Distribution {
    #[default]
    Uniform,
    HotSet,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Visibility {
    #[default]
    Existing,
    Planned,
    Acknowledged,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Create,
    Read,
    Increment,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationSpec {
    kind: Kind,
    keys: String,
    count: usize,
    #[serde(default)]
    distribution: Distribution,
    hot_keys: Option<usize>,
    #[serde(default)]
    missing_percent: u8,
    #[serde(default)]
    visibility: Visibility,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PhaseSpec {
    name: String,
    timing: Timing,
    operations: Vec<OperationSpec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeySetSpec {
    role: Role,
    size: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workload {
    version: u32,
    seed: u64,
    #[serde(default)]
    config: Option<ConfigOverrides>,
    #[serde(default)]
    matrix: Option<MatrixSpec>,
    key_sets: BTreeMap<String, KeySetSpec>,
    phases: Vec<PhaseSpec>,
}

impl Workload {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        Ok(toml::from_str(&fs::read_to_string(path)?)?)
    }

    pub fn config(&self) -> Option<&ConfigOverrides> {
        self.config.as_ref()
    }

    pub fn matrix(&self) -> Option<&MatrixSpec> {
        self.matrix.as_ref()
    }

    pub(super) fn compile(&self) -> Result<Plan> {
        if self.version != 1 {
            return Err(invalid("workload version must be 1"));
        }
        if self.key_sets.is_empty() || self.phases.is_empty() {
            return Err(invalid("workload requires key sets and phases"));
        }

        let mut ids = BTreeMap::new();
        let mut sets = Vec::new();
        for (name, spec) in &self.key_sets {
            if name.is_empty() || spec.size == 0 {
                return Err(invalid("key sets require a name and nonzero size"));
            }
            ids.insert(name.clone(), sets.len());
            sets.push(KeySet {
                name: name.clone(),
                role: spec.role,
                size: spec.size,
            });
        }

        let mut rng = StdRng::seed_from_u64(self.seed);
        let mut created = vec![0usize; sets.len()];
        let mut phases = Vec::new();
        for phase in &self.phases {
            if phase.name.is_empty() || phase.operations.is_empty() {
                return Err(invalid("each phase requires a name and operations"));
            }

            let mut end = created.clone();
            for op in &phase.operations {
                let set = *ids
                    .get(&op.keys)
                    .ok_or_else(|| invalid(format!("unknown key set {}", op.keys)))?;
                if op.kind == Kind::Create {
                    end[set] = end[set]
                        .checked_add(op.count)
                        .filter(|&count| count <= sets[set].size)
                        .ok_or_else(|| invalid(format!("create exceeds key set {}", op.keys)))?;
                }
            }

            let mut next_create = created.clone();
            let mut operations = Vec::new();
            for op in &phase.operations {
                let set = ids[&op.keys];
                op.generate(
                    set,
                    &created,
                    &end,
                    &mut next_create,
                    &mut rng,
                    &mut operations,
                )
                .map_err(|error| invalid(format!("phase {}: {error}", phase.name)))?;
            }
            operations.shuffle(&mut rng);
            phases.push(Phase {
                name: phase.name.clone(),
                timing: phase.timing,
                operations,
            });
            created = end;
        }

        Ok(Plan {
            seed: self.seed,
            sets,
            phases,
        })
    }
}

impl OperationSpec {
    fn generate(
        &self,
        set: usize,
        created: &[usize],
        end: &[usize],
        next_create: &mut [usize],
        rng: &mut StdRng,
        operations: &mut Vec<Operation>,
    ) -> Result<()> {
        if self.count == 0 || self.missing_percent > 100 {
            return Err(invalid(
                "count must be positive and missing_percent at most 100",
            ));
        }
        if self.kind != Kind::Read
            && (self.missing_percent != 0 || self.visibility != Visibility::Existing)
        {
            return Err(invalid(
                "missing_percent and visibility apply only to reads",
            ));
        }
        if self.kind == Kind::Create {
            if self.distribution != Distribution::Uniform || self.hot_keys.is_some() {
                return Err(invalid("creates use distinct keys from their key set"));
            }
            let first = next_create[set];
            next_create[set] += self.count;
            operations.extend((first..next_create[set]).map(|index| Operation {
                kind: Kind::Create,
                key: Key::record(set, index),
                visibility: Visibility::Existing,
            }));
            return Ok(());
        }

        let misses = (self.count as u128 * u128::from(self.missing_percent) / 100) as usize;
        let range = match self.visibility {
            Visibility::Existing => 0..created[set],
            Visibility::Planned => created[set]..end[set],
            Visibility::Acknowledged => 0..end[set],
        };
        if range.is_empty() && misses < self.count {
            return Err(invalid(format!("no eligible keys in {}", self.keys)));
        }
        let hot = match (self.distribution, self.hot_keys) {
            (Distribution::Uniform, None) => Vec::new(),
            (Distribution::HotSet, Some(size))
                if size > 0
                    && size <= range.len()
                    && self.visibility != Visibility::Acknowledged =>
            {
                rand::seq::index::sample(rng, range.len(), size)
                    .iter()
                    .map(|index| range.start + index)
                    .collect()
            }
            _ => {
                return Err(invalid(
                    "hot_set needs a valid hot_keys count and fixed key range",
                ));
            }
        };

        for index in 0..self.count {
            let key = if index < misses {
                Key {
                    set,
                    index,
                    missing: true,
                }
            } else if self.visibility == Visibility::Acknowledged {
                Key::record(set, rng.next_u64() as usize)
            } else if hot.is_empty() {
                Key::record(set, rng.gen_range(range.clone()))
            } else {
                Key::record(set, hot[rng.gen_range(0..hot.len())])
            };
            operations.push(Operation {
                kind: self.kind,
                key,
                visibility: self.visibility,
            });
        }
        Ok(())
    }
}

pub(super) struct Plan {
    pub seed: u64,
    pub sets: Vec<KeySet>,
    pub phases: Vec<Phase>,
}

pub(super) struct KeySet {
    pub name: String,
    pub role: Role,
    size: usize,
}

pub(super) struct Phase {
    pub name: String,
    pub timing: Timing,
    pub operations: Vec<Operation>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Key {
    pub set: usize,
    pub index: usize,
    pub missing: bool,
}

impl Key {
    pub fn record(set: usize, index: usize) -> Self {
        Self {
            set,
            index,
            missing: false,
        }
    }

    pub fn entity_id(self, sets: &[KeySet]) -> String {
        let class = if self.missing { "missing" } else { "record" };
        format!("{class}/{}/{}", sets[self.set].name, self.index)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Operation {
    pub kind: Kind,
    pub key: Key,
    pub visibility: Visibility,
}
