use super::{ConfigOverrides, MatrixSpec, Result, invalid};
use crate::store::Timing;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
};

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
    #[serde(default = "default_one")]
    instances_per_view: usize,
}

fn default_one() -> usize {
    1
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewSpec {
    root: String,
    #[serde(default)]
    stability_period_ms: u64,
    #[serde(default)]
    max_latency_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntityTypeSpec {
    count: usize,
    #[serde(default)]
    parent: Option<String>,
    #[serde(default = "default_one")]
    fanout: usize,
    #[serde(default = "default_one")]
    relationships: usize,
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
    #[serde(default)]
    drain: Option<bool>,
    #[serde(default)]
    rate_limit_per_sec: u64,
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
    views: BTreeMap<String, ViewSpec>,
    entities: BTreeMap<String, EntityTypeSpec>,
    phases: Vec<PhaseSpec>,
}

pub(super) struct CompiledRelationship {
    pub id: Arc<str>,
    /// `[project_idx][entity_idx]` -> sorted distinct parent entity indices.
    pub parents_of: Vec<Vec<Vec<usize>>>,
}

pub(super) struct CompiledEntityType {
    pub name: Arc<str>,
    pub count: usize,
    pub parent: Option<usize>,
    pub relationships: Vec<CompiledRelationship>,
    /// `[project_idx][entity_idx]` -> direct child `(child_type_idx, child_entity_idx)` pairs.
    pub children_of: Vec<Vec<Vec<(usize, usize)>>>,
    pub slot_offset: usize,
}

pub(super) struct CompiledViewSpec {
    pub id: Arc<str>,
    pub root_type_idx: usize,
    pub root_type: Arc<str>,
    pub stability_period_ms: u64,
    pub max_latency_ms: u64,
    pub instances: Vec<Arc<str>>,
    pub incarnation: Arc<str>,
}

#[derive(Clone, Copy)]
pub(super) struct PlannedOp {
    pub project_idx: usize,
    pub type_idx: usize,
    pub entity_idx: usize,
}

pub(super) struct CompiledPhase {
    pub name: String,
    pub timing: Timing,
    pub drain: bool,
    pub rate_limit_per_sec: u64,
    pub operations: Vec<PlannedOp>,
}

pub(super) struct Plan {
    pub seed: u64,
    pub projects: Vec<Arc<str>>,
    pub entity_types: Vec<CompiledEntityType>,
    pub type_by_name: BTreeMap<String, usize>,
    pub total_source_slots: usize,
    pub views: Vec<CompiledViewSpec>,
    pub view_by_name: BTreeMap<String, usize>,
    pub total_view_slots: usize,
    pub view_slot_offsets: Vec<usize>,
    pub phases: Vec<CompiledPhase>,
}

impl Plan {
    pub fn source_slot(&self, project_idx: usize, type_idx: usize, entity_idx: usize) -> usize {
        self.entity_types[type_idx].slot_offset
            + project_idx * self.entity_types[type_idx].count
            + entity_idx
    }

    pub fn view_slot(
        &self,
        view_idx: usize,
        project_idx: usize,
        instance_idx: usize,
        root_entity_idx: usize,
    ) -> usize {
        let root_count = self.entity_types[self.views[view_idx].root_type_idx].count;
        let instances = self.views[view_idx].instances.len();
        self.view_slot_offsets[view_idx]
            + ((project_idx * instances + instance_idx) * root_count)
            + root_entity_idx
    }

    pub fn entity_id(type_name: &str, entity_idx: usize) -> String {
        format!("{type_name}-{entity_idx:06}")
    }

    pub fn parse_trailing_index(s: &str) -> Result<usize> {
        let tail = s
            .rsplit('-')
            .next()
            .ok_or_else(|| invalid(format!("missing numeric suffix in {s:?}")))?;
        tail.parse::<usize>()
            .map_err(|_| invalid(format!("invalid numeric suffix in {s:?}")))
    }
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
        if self.entities.is_empty() || self.views.is_empty() || self.phases.is_empty() {
            return Err(invalid("workload requires entities, views, and phases"));
        }

        let mut type_by_name = BTreeMap::new();
        for (idx, (name, spec)) in self.entities.iter().enumerate() {
            if name.is_empty() || spec.count == 0 || spec.fanout == 0 || spec.relationships == 0 {
                return Err(invalid(
                    "entity types require a name, nonzero count, nonzero fanout, and nonzero relationships",
                ));
            }
            if spec.parent.is_none() && spec.relationships != 1 {
                return Err(invalid(format!(
                    "root entity {name} cannot have relationships != 1"
                )));
            }
            type_by_name.insert(name.clone(), idx);
        }

        let mut parents = vec![None; self.entities.len()];
        for (name, spec) in &self.entities {
            let idx = type_by_name[name];
            if let Some(parent_name) = &spec.parent {
                let &p_idx = type_by_name.get(parent_name).ok_or_else(|| {
                    invalid(format!(
                        "entity {name} references unknown parent {parent_name}"
                    ))
                })?;
                if p_idx == idx {
                    return Err(invalid(format!("entity {name} cannot be its own parent")));
                }
                parents[idx] = Some(p_idx);
            }
        }

        // Cycle check
        for start in 0..parents.len() {
            let mut cur = parents[start];
            let mut steps = 0;
            while let Some(p) = cur {
                steps += 1;
                if steps > parents.len() || p == start {
                    return Err(invalid("entity parent graph contains a cycle"));
                }
                cur = parents[p];
            }
        }

        let projects: Vec<Arc<str>> = (0..self.projects.count)
            .map(|i| Arc::from(format!("proj-{i:04}")))
            .collect();

        let mut rng = StdRng::seed_from_u64(self.seed ^ 0x9e37_79b9_7f4a_7c15);
        let mut entity_types = Vec::with_capacity(self.entities.len());
        let mut slot_offset = 0usize;

        for (idx, (name, spec)) in self.entities.iter().enumerate() {
            let parent = parents[idx];
            let mut relationships = Vec::new();
            if let Some(p_idx) = parent {
                let parent_name = self.entities.keys().nth(p_idx).unwrap();
                let p_count = self.entities.values().nth(p_idx).unwrap().count;
                let fanout = spec.fanout.min(p_count);
                for rel_idx in 0..spec.relationships {
                    let id: Arc<str> = if spec.relationships == 1 {
                        Arc::from(format!("{parent_name}-{name}"))
                    } else {
                        Arc::from(format!("{parent_name}-{name}-r{rel_idx}"))
                    };
                    let mut parents_of = Vec::with_capacity(projects.len());
                    for _ in 0..projects.len() {
                        let mut proj_parents = Vec::with_capacity(spec.count);
                        for _ in 0..spec.count {
                            let mut picked = BTreeSet::new();
                            while picked.len() < fanout {
                                picked.insert(rng.gen_range(0..p_count));
                            }
                            proj_parents.push(picked.into_iter().collect());
                        }
                        parents_of.push(proj_parents);
                    }
                    relationships.push(CompiledRelationship { id, parents_of });
                }
            }

            let children_of = vec![vec![Vec::new(); spec.count]; projects.len()];
            entity_types.push(CompiledEntityType {
                name: Arc::from(name.as_str()),
                count: spec.count,
                parent,
                relationships,
                children_of,
                slot_offset,
            });
            slot_offset += projects.len() * spec.count;
        }

        // Populate reverse children_of edges across all relationships, deduplicated per parent.
        for child_idx in 0..entity_types.len() {
            let Some(parent_idx) = entity_types[child_idx].parent else {
                continue;
            };
            let all_parents: Vec<Vec<Vec<Vec<usize>>>> = entity_types[child_idx]
                .relationships
                .iter()
                .map(|r| r.parents_of.clone())
                .collect();
            for parents_of in all_parents {
                for (proj_idx, proj_lists) in parents_of.iter().enumerate() {
                    for (entity_idx, p_list) in proj_lists.iter().enumerate() {
                        for &p_entity_idx in p_list {
                            entity_types[parent_idx].children_of[proj_idx][p_entity_idx]
                                .push((child_idx, entity_idx));
                        }
                    }
                }
            }
        }
        for et in &mut entity_types {
            for proj_children in &mut et.children_of {
                for list in proj_children {
                    list.sort_unstable();
                    list.dedup();
                }
            }
        }

        let instances: Vec<Arc<str>> = (0..self.projects.instances_per_view)
            .map(|i| {
                if i == 0 {
                    Arc::from("main")
                } else {
                    Arc::from(format!("inst-{i}"))
                }
            })
            .collect();

        let mut views = Vec::with_capacity(self.views.len());
        let mut view_by_name = BTreeMap::new();
        let mut view_slot_offsets = Vec::with_capacity(self.views.len());
        let mut total_view_slots = 0usize;

        for (v_idx, (name, v_spec)) in self.views.iter().enumerate() {
            let &root_type_idx = type_by_name
                .get(&v_spec.root)
                .ok_or_else(|| invalid(format!("view {name} unknown root {:?}", v_spec.root)))?;
            let root_count = entity_types[root_type_idx].count;
            view_slot_offsets.push(total_view_slots);
            total_view_slots += projects.len() * instances.len() * root_count;
            view_by_name.insert(name.clone(), v_idx);
            views.push(CompiledViewSpec {
                id: Arc::from(name.as_str()),
                root_type_idx,
                root_type: entity_types[root_type_idx].name.clone(),
                stability_period_ms: v_spec.stability_period_ms,
                max_latency_ms: v_spec.max_latency_ms,
                instances: instances.clone(),
                incarnation: Arc::from("inc-1"),
            });
        }

        let mut phase_rng = StdRng::seed_from_u64(self.seed);
        let mut phases = Vec::with_capacity(self.phases.len());
        let mut distinct_used = vec![0usize; entity_types.len()];

        for phase in &self.phases {
            let mut ops = Vec::new();
            for op in &phase.operations {
                if op.count == 0 {
                    return Err(invalid("operation count must be positive"));
                }
                let target_types: Vec<usize> = match &op.entities {
                    Some(names) => {
                        if names.is_empty() {
                            return Err(invalid("operation entities list cannot be empty"));
                        }
                        names
                            .iter()
                            .map(|n| {
                                type_by_name
                                    .get(n)
                                    .copied()
                                    .ok_or_else(|| invalid(format!("unknown entity {n:?}")))
                            })
                            .collect::<Result<Vec<_>>>()?
                    }
                    None => (0..entity_types.len()).collect(),
                };

                match op.pattern {
                    Pattern::Distinct => {
                        for i in 0..op.count {
                            let type_idx = target_types[i % target_types.len()];
                            let total_pool = projects.len() * entity_types[type_idx].count;
                            let cursor = distinct_used[type_idx];
                            if cursor >= total_pool {
                                return Err(invalid("distinct operations exceed entity pool"));
                            }
                            distinct_used[type_idx] += 1;
                            ops.push(PlannedOp {
                                project_idx: cursor / entity_types[type_idx].count,
                                type_idx,
                                entity_idx: cursor % entity_types[type_idx].count,
                            });
                        }
                    }
                    Pattern::Uniform => {
                        for _ in 0..op.count {
                            let type_idx = target_types[phase_rng.gen_range(0..target_types.len())];
                            let project_idx = phase_rng.gen_range(0..projects.len());
                            let entity_idx = phase_rng.gen_range(0..entity_types[type_idx].count);
                            ops.push(PlannedOp {
                                project_idx,
                                type_idx,
                                entity_idx,
                            });
                        }
                    }
                    Pattern::HotSet => {
                        let hot_p = op.hot_projects.unwrap_or(1).min(projects.len()).max(1);
                        for _ in 0..op.count {
                            let type_idx = target_types[phase_rng.gen_range(0..target_types.len())];
                            let hot_e = op
                                .hot_entities
                                .unwrap_or(1)
                                .min(entity_types[type_idx].count)
                                .max(1);
                            let project_idx = phase_rng.gen_range(0..hot_p);
                            let entity_idx = phase_rng.gen_range(0..hot_e);
                            ops.push(PlannedOp {
                                project_idx,
                                type_idx,
                                entity_idx,
                            });
                        }
                    }
                }
            }
            ops.shuffle(&mut phase_rng);
            let drain = phase
                .drain
                .unwrap_or(matches!(phase.timing, Timing::Benchmark));
            phases.push(CompiledPhase {
                name: phase.name.clone(),
                timing: phase.timing,
                drain,
                rate_limit_per_sec: phase.rate_limit_per_sec,
                operations: ops,
            });
        }

        Ok(Plan {
            seed: self.seed,
            projects,
            entity_types,
            type_by_name,
            total_source_slots: slot_offset,
            views,
            view_by_name,
            total_view_slots,
            view_slot_offsets,
            phases,
        })
    }
}
