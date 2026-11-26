use super::{
    Result,
    backend::{ErrorRecordingProjectObserver, IngestionStores},
    invalid,
    setup::{dependency_id, entity_id, instance_id, project_id, relationship_id, view_id},
    workload::Plan,
};
use ripple_views::model::{Bounds, EntityRef, ImpactContinuation, ViewEntityRef};
use std::collections::BTreeMap;

pub(super) async fn verify_final_state(
    plan: &Plan,
    stores: &IngestionStores,
    project_errors: &ErrorRecordingProjectObserver,
) -> Result<()> {
    let errors = project_errors.take_errors();
    if !errors.is_empty() {
        return Err(invalid(format!(
            "unexpected project view errors during ingestion: {errors:?}"
        )));
    }

    let mut expected: BTreeMap<(usize, usize, usize), (u64, u64)> = BTreeMap::new();
    for phase in &plan.phases {
        for change in &phase.changes {
            expected
                .entry((change.project_idx, change.type_idx, change.entity_idx))
                .and_modify(|(min_t, max_t)| {
                    *min_t = (*min_t).min(change.changed_at);
                    *max_t = (*max_t).max(change.changed_at);
                })
                .or_insert((change.changed_at, change.changed_at));
        }
    }

    let mut source_checks: Vec<(EntityRef, String, ImpactContinuation, Bounds)> = Vec::new();
    let mut view_checks: Vec<(ViewEntityRef, Bounds)> = Vec::new();

    for ((proj_idx, type_idx, ent_idx), (min_t, max_t)) in expected {
        let bounds = Bounds {
            earliest: min_t,
            latest: max_t,
        };
        let proj = project_id(proj_idx);
        let ent = entity_id(ent_idx);
        let et = &plan.entity_types[type_idx];

        match et.parent {
            Some(parent_idx) => {
                let parent_name = &plan.entity_types[parent_idx].name;
                source_checks.push((
                    EntityRef {
                        project_id: proj.into(),
                        entity_type: et.name.as_str().into(),
                        entity_id: ent,
                    },
                    relationship_id(parent_name, &et.name),
                    ImpactContinuation {
                        view_id: view_id(parent_name).into(),
                        view_dependency_id: dependency_id(&et.name).into(),
                    },
                    bounds,
                ));
            }
            None => {
                let v_id = view_id(&et.name);
                for inst_idx in 0..plan.instances_per_view {
                    view_checks.push((
                        ViewEntityRef {
                            project_id: proj.clone().into(),
                            view_id: v_id.clone().into(),
                            instance_id: instance_id(inst_idx).into(),
                            incarnation: "inc-1".into(),
                            entity_id: ent.clone(),
                        },
                        bounds,
                    ));
                }
            }
        }
    }

    for chunk in source_checks.chunks(256) {
        let keys: Vec<EntityRef> = chunk.iter().map(|(k, ..)| k.clone()).collect();
        let records = stores.source.read_many(&keys).await?;
        let by_key: BTreeMap<_, _> = records.into_iter().collect();
        for (key, rel_id, cont, expected_bounds) in chunk {
            let Some(Some(versioned)) = by_key.get(key) else {
                return Err(invalid(format!("missing source state for {key:?}")));
            };
            let Some(impact) = versioned.state.impacts.get(rel_id.as_str()) else {
                return Err(invalid(format!(
                    "missing relationship {rel_id} on source {key:?}"
                )));
            };
            let Some(&actual_bounds) = impact.pending.get(cont) else {
                return Err(invalid(format!(
                    "missing continuation {cont:?} on source {key:?}"
                )));
            };
            if actual_bounds != *expected_bounds {
                return Err(invalid(format!(
                    "bounds mismatch on source {key:?}: expected {expected_bounds:?}, got {actual_bounds:?}"
                )));
            }
        }
    }

    for chunk in view_checks.chunks(256) {
        let keys: Vec<ViewEntityRef> = chunk.iter().map(|(k, _)| k.clone()).collect();
        let records = stores.view.read_many(&keys).await?;
        let by_key: BTreeMap<_, _> = records.into_iter().collect();
        for (key, expected_bounds) in chunk {
            let Some(Some(versioned)) = by_key.get(key) else {
                return Err(invalid(format!("missing view state for {key:?}")));
            };
            let Some(demand) = versioned.state.pending_demand() else {
                return Err(invalid(format!("expected pending demand for {key:?}")));
            };
            if demand.bounds != *expected_bounds {
                return Err(invalid(format!(
                    "bounds mismatch on view {key:?}: expected {expected_bounds:?}, got {:?}",
                    demand.bounds
                )));
            }
        }
    }

    Ok(())
}
