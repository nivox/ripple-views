use super::{
    Result, RunConfig, backend::PipelineStores, invalid, state::PipelineState, workload::Plan,
};
use ripple_views::model::{EntityRef, ViewEntityRef, ViewStatus};
use std::collections::HashMap;

pub(super) async fn verify_final_state(
    plan: &Plan,
    state: &PipelineState,
    stores: &PipelineStores,
    config: &RunConfig,
) -> Result<()> {
    if config.poisoned_projects == 0 {
        if !stores.source.scan_pending(None, 1).await?.is_empty() {
            return Err(invalid(
                "source_entities still has pending rows after drain",
            ));
        }
        if !stores.view.scan_pending(None, 1).await?.is_empty() {
            return Err(invalid("view_entities still has pending rows after drain"));
        }
    } else {
        let mut poisoned_source_keys: Vec<EntityRef> = Vec::new();
        let mut src_cursor = None;
        loop {
            let page = stores.source.scan_pending(src_cursor.as_ref(), 256).await?;
            if page.is_empty() {
                break;
            }
            for entry in &page {
                let p_idx = Plan::parse_trailing_index(&entry.key.project_id)?;
                if p_idx >= config.poisoned_projects {
                    return Err(invalid(format!(
                        "healthy project {} source {:?} still pending after drain",
                        entry.key.project_id, entry.key
                    )));
                }
                if poisoned_source_keys.len() < 64 {
                    poisoned_source_keys.push(entry.key.clone());
                }
            }
            src_cursor = page.last().cloned();
            if page.len() < 256 {
                break;
            }
        }

        let mut poisoned_view_keys: Vec<ViewEntityRef> = Vec::new();
        let mut view_cursor = None;
        loop {
            let page = stores.view.scan_pending(view_cursor.as_ref(), 256).await?;
            if page.is_empty() {
                break;
            }
            for entry in &page {
                let p_idx = Plan::parse_trailing_index(&entry.key.project_id)?;
                if p_idx >= config.poisoned_projects {
                    return Err(invalid(format!(
                        "healthy project {} view {:?} still pending after drain",
                        entry.key.project_id, entry.key
                    )));
                }
                if poisoned_view_keys.len() < 64 {
                    poisoned_view_keys.push(entry.key.clone());
                }
            }
            view_cursor = page.last().cloned();
            if page.len() < 256 {
                break;
            }
        }

        if !poisoned_source_keys.is_empty() || !poisoned_view_keys.is_empty() {
            let mut any_failed = false;
            if !poisoned_source_keys.is_empty() {
                let rows = stores.source.read_many(&poisoned_source_keys).await?;
                if rows
                    .into_iter()
                    .filter_map(|(_, v)| v)
                    .any(|v| v.state.has_failure())
                {
                    any_failed = true;
                }
            }
            if !any_failed && !poisoned_view_keys.is_empty() {
                let rows = stores.view.read_many(&poisoned_view_keys).await?;
                if rows
                    .into_iter()
                    .filter_map(|(_, v)| v)
                    .any(|v| v.state.has_failure())
                {
                    any_failed = true;
                }
            }
            if !any_failed {
                return Err(invalid(
                    "poisoned projects have pending rows but none recorded FailureState",
                ));
            }
        }
    }

    let mut to_check: Vec<(ViewEntityRef, u64, u64, u64)> = Vec::new();
    for (view_idx, view) in plan.views.iter().enumerate() {
        let root_count = plan.entity_types[view.root_type_idx].count;
        for (proj_idx, proj_id) in plan
            .projects
            .iter()
            .enumerate()
            .skip(config.poisoned_projects)
        {
            for root_entity_idx in 0..root_count {
                let (exp_root_ver, exp_checksum, max_ts) = state.compute_expected_view(
                    plan,
                    proj_idx,
                    view.root_type_idx,
                    root_entity_idx,
                );
                if max_ts == 0 {
                    continue;
                }
                for (inst_idx, inst_id) in view.instances.iter().enumerate() {
                    let v_slot = plan.view_slot(view_idx, proj_idx, inst_idx, root_entity_idx);
                    let actual = state.get_materialized_view(v_slot).ok_or_else(|| {
                        invalid(format!(
                            "missing materialized view for {}/{}/{}/{}",
                            proj_id, view.id, inst_id, root_entity_idx
                        ))
                    })?;
                    if actual.root_version != exp_root_ver
                        || actual.contributing_checksum != exp_checksum
                    {
                        let v_key = ViewEntityRef {
                            project_id: proj_id.clone(),
                            view_id: view.id.clone(),
                            instance_id: inst_id.clone(),
                            incarnation: view.incarnation.clone(),
                            entity_id: Plan::entity_id(&view.root_type, root_entity_idx),
                        };
                        let durable = stores.view.read(&v_key).await?;
                        return Err(invalid(format!(
                            "materialized view mismatch for {}/{}/{}/{}: expected (root={}, sum={}, max_ts={}), got (root={}, sum={}, cov={}), durable={:?}",
                            proj_id,
                            view.id,
                            inst_id,
                            root_entity_idx,
                            exp_root_ver,
                            exp_checksum,
                            max_ts,
                            actual.root_version,
                            actual.contributing_checksum,
                            actual.covered_through,
                            durable.map(|v| v.state.status)
                        )));
                    }
                    if actual.covered_through <= max_ts {
                        return Err(invalid(format!(
                            "materialized view covered_through {} <= max_ts {} for {}/{}/{}",
                            actual.covered_through, max_ts, proj_id, view.id, root_entity_idx
                        )));
                    }
                    to_check.push((
                        ViewEntityRef {
                            project_id: proj_id.clone(),
                            view_id: view.id.clone(),
                            instance_id: inst_id.clone(),
                            incarnation: view.incarnation.clone(),
                            entity_id: Plan::entity_id(&view.root_type, root_entity_idx),
                        },
                        max_ts,
                        exp_root_ver,
                        exp_checksum,
                    ));
                }
            }
        }
    }

    for chunk in to_check.chunks(256) {
        let keys: Vec<ViewEntityRef> = chunk.iter().map(|(k, _, _, _)| k.clone()).collect();
        let results = stores.view.read_many(&keys).await?;
        let by_key: HashMap<_, _> = results.into_iter().collect();
        for (key, max_ts, _, _) in chunk {
            let Some(versioned) = by_key.get(key).and_then(|v| v.as_ref()) else {
                if config.gc_interval_ms > 0 {
                    // Settled row may have been evicted by background GC.
                    continue;
                }
                return Err(invalid(format!("missing durable view state for {:?}", key)));
            };
            match &versioned.state.status {
                ViewStatus::Settled { coverage, .. } => {
                    if coverage.covered_through <= *max_ts {
                        return Err(invalid(format!(
                            "durable view {:?} covered_through {} <= max_ts {}",
                            key, coverage.covered_through, max_ts
                        )));
                    }
                }
                ViewStatus::Pending { .. } => {
                    return Err(invalid(format!(
                        "durable view {:?} is still Pending after drain",
                        key
                    )));
                }
            }
        }
    }

    Ok(())
}
