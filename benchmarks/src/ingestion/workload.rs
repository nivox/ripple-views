use super::{ConfigOverrides, MatrixSpec, Result, invalid};
use crate::store::Timing;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde::Deserialize;
use std::{collections::BTreeMap, fs, path::Path};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Pattern {
    Distinct,
    Uniform,
    HotSet,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectsSpec {
    count: usize,
    #[serde(default = "default_instances_per_view")]
    instances_per_view: usize,
}

fn default_instances_per_view() -> usize {
    1
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntityTypeSpec {
    count: usize,
    #[serde(default)]
    parent: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OperationSpec {
    #[serde(default)]
    entities: Option<Vec<String>>,
    count: usize,
    pattern: Pattern,
    #[serde(default)]
    hot_projects: Option<usize>,
    #[serde(default)]
    hot_entities: Option<usize>,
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
pub struct Workload {
    version: u32,
    seed: u64,
    #[serde(default)]
    config: Option<ConfigOverrides>,
    #[serde(default)]
    matrix: Option<MatrixSpec>,
    projects: ProjectsSpec,
    entities: BTreeMap<String, EntityTypeSpec>,
    #[serde(default)]
    metadata_keys: usize,
    phases: Vec<PhaseSpec>,
}

impl Workload {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        Ok(toml::from_str(&fs::read_to_string(path)?)?)
    }

    pub fn from_toml(toml_str: &str) -> Result<Self> {
        Ok(toml::from_str(toml_str)?)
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
        if self.projects.count == 0 || self.projects.instances_per_view == 0 {
            return Err(invalid(
                "projects.count and instances_per_view must be positive",
            ));
        }
        if self.entities.is_empty() || self.phases.is_empty() {
            return Err(invalid("workload requires entities and phases"));
        }

        let mut type_ids = BTreeMap::new();
        for (idx, (name, spec)) in self.entities.iter().enumerate() {
            if name.is_empty() || spec.count == 0 {
                return Err(invalid("entity types require a name and nonzero count"));
            }
            type_ids.insert(name.clone(), idx);
        }

        let mut entity_types = Vec::with_capacity(self.entities.len());
        for (name, spec) in &self.entities {
            let parent = match &spec.parent {
                Some(parent_name) => {
                    let &parent_idx = type_ids.get(parent_name).ok_or_else(|| {
                        invalid(format!(
                            "entity {name} references unknown parent {parent_name}"
                        ))
                    })?;
                    if self.entities[parent_name].parent.is_some() {
                        return Err(invalid(format!(
                            "entity {name} parent {parent_name} must be a root entity (no multi-level chains)"
                        )));
                    }
                    Some(parent_idx)
                }
                None => None,
            };
            entity_types.push(CompiledEntityType {
                name: name.clone(),
                count: spec.count,
                parent,
            });
        }

        let all_type_indices: Vec<usize> = (0..entity_types.len()).collect();
        let mut rng = StdRng::seed_from_u64(self.seed);
        let mut next_ts: u64 = 1;
        let mut phases = Vec::with_capacity(self.phases.len());

        for phase in &self.phases {
            if phase.name.is_empty() || phase.operations.is_empty() {
                return Err(invalid("each phase requires a name and operations"));
            }

            let mut targets = Vec::new();
            for op in &phase.operations {
                let selected_types = match &op.entities {
                    Some(names) => {
                        if names.is_empty() {
                            return Err(invalid("operation entities list must not be empty"));
                        }
                        names
                            .iter()
                            .map(|name| {
                                type_ids
                                    .get(name)
                                    .copied()
                                    .ok_or_else(|| invalid(format!("unknown entity type {name}")))
                            })
                            .collect::<Result<Vec<_>>>()?
                    }
                    None => all_type_indices.clone(),
                };

                op.generate(
                    self.projects.count,
                    &entity_types,
                    &selected_types,
                    &mut rng,
                    &mut targets,
                )
                .map_err(|err| invalid(format!("phase {}: {err}", phase.name)))?;
            }

            targets.shuffle(&mut rng);
            let changes = targets
                .into_iter()
                .map(|(project_idx, type_idx, entity_idx)| {
                    let changed_at = next_ts;
                    next_ts += 1;
                    PlannedChange {
                        project_idx,
                        type_idx,
                        entity_idx,
                        changed_at,
                    }
                })
                .collect();

            phases.push(CompiledPhase {
                name: phase.name.clone(),
                timing: phase.timing,
                changes,
            });
        }

        Ok(Plan {
            seed: self.seed,
            projects_count: self.projects.count,
            instances_per_view: self.projects.instances_per_view,
            metadata_keys: self.metadata_keys,
            entity_types,
            phases,
        })
    }
}

impl OperationSpec {
    fn generate(
        &self,
        projects_count: usize,
        entity_types: &[CompiledEntityType],
        selected_types: &[usize],
        rng: &mut StdRng,
        out: &mut Vec<(usize, usize, usize)>,
    ) -> Result<()> {
        if self.count == 0 {
            return Err(invalid("operation count must be positive"));
        }

        match self.pattern {
            Pattern::Distinct => {
                if self.hot_projects.is_some() || self.hot_entities.is_some() {
                    return Err(invalid(
                        "hot_projects and hot_entities apply only to hot_set",
                    ));
                }
                let total_pool: usize = selected_types
                    .iter()
                    .map(|&t| projects_count.saturating_mul(entity_types[t].count))
                    .fold(0usize, usize::saturating_add);
                if self.count > total_pool {
                    return Err(invalid(format!(
                        "distinct count {} exceeds pool size {total_pool}",
                        self.count
                    )));
                }
                let mut pool = Vec::with_capacity(total_pool);
                for project_idx in 0..projects_count {
                    for &type_idx in selected_types {
                        for entity_idx in 0..entity_types[type_idx].count {
                            pool.push((project_idx, type_idx, entity_idx));
                        }
                    }
                }
                for idx in rand::seq::index::sample(rng, pool.len(), self.count) {
                    out.push(pool[idx]);
                }
            }
            Pattern::Uniform => {
                if self.hot_projects.is_some() || self.hot_entities.is_some() {
                    return Err(invalid(
                        "hot_projects and hot_entities apply only to hot_set",
                    ));
                }
                for _ in 0..self.count {
                    let project_idx = rng.gen_range(0..projects_count);
                    let type_idx = selected_types[rng.gen_range(0..selected_types.len())];
                    let entity_idx = rng.gen_range(0..entity_types[type_idx].count);
                    out.push((project_idx, type_idx, entity_idx));
                }
            }
            Pattern::HotSet => {
                let hot_projects = self.hot_projects.unwrap_or(1);
                let hot_entities = self.hot_entities.unwrap_or(1);
                if hot_projects == 0 || hot_projects > projects_count {
                    return Err(invalid("hot_projects must be in 1..=projects.count"));
                }
                let min_entities = selected_types
                    .iter()
                    .map(|&t| entity_types[t].count)
                    .min()
                    .unwrap_or(0);
                if hot_entities == 0 || hot_entities > min_entities {
                    return Err(invalid(
                        "hot_entities must be positive and at most the smallest selected entity count",
                    ));
                }

                let chosen_projects: Vec<usize> =
                    rand::seq::index::sample(rng, projects_count, hot_projects)
                        .into_iter()
                        .collect();
                let mut hot_pool =
                    Vec::with_capacity(hot_projects * selected_types.len() * hot_entities);
                for &project_idx in &chosen_projects {
                    for &type_idx in selected_types {
                        for entity_idx in rand::seq::index::sample(
                            rng,
                            entity_types[type_idx].count,
                            hot_entities,
                        ) {
                            hot_pool.push((project_idx, type_idx, entity_idx));
                        }
                    }
                }

                for _ in 0..self.count {
                    out.push(hot_pool[rng.gen_range(0..hot_pool.len())]);
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Plan {
    pub seed: u64,
    pub projects_count: usize,
    pub instances_per_view: usize,
    pub metadata_keys: usize,
    pub entity_types: Vec<CompiledEntityType>,
    pub phases: Vec<CompiledPhase>,
}

#[derive(Debug)]
pub(super) struct CompiledEntityType {
    pub name: String,
    pub count: usize,
    pub parent: Option<usize>,
}

#[derive(Debug)]
pub(super) struct CompiledPhase {
    pub name: String,
    pub timing: Timing,
    pub changes: Vec<PlannedChange>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PlannedChange {
    pub project_idx: usize,
    pub type_idx: usize,
    pub entity_idx: usize,
    pub changed_at: u64,
}
