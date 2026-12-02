use super::{
    RunConfig,
    state::{MaterializedView, MicrosSourceClock, PipelineState, wait_past},
    workload::Plan,
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use ripple_views::{
    entities::ResolutionTargetPage,
    model::{EntityRef, SourceClock},
    tasks::{
        DemandTaskCoordinator, DemandTaskCoordinatorError, LeaseFailure, RefreshCapabilities,
        ResolutionCapabilities,
    },
};
use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinSet;

#[derive(Default)]
pub(super) struct WorkerMetrics {
    pub resolutions_completed: AtomicU64,
    pub resolution_batches: AtomicU64,
    pub target_pages_applied: AtomicU64,
    pub resolution_failures_injected: AtomicU64,
    pub refreshes_completed: AtomicU64,
    pub refresh_batches: AtomicU64,
    pub refresh_failures_injected: AtomicU64,
    pub e2e_latest_us: Mutex<Vec<f64>>,
    pub e2e_oldest_us: Mutex<Vec<f64>>,
    pub resolution_batch_us: Mutex<Vec<f64>>,
    pub refresh_batch_us: Mutex<Vec<f64>>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct WorkerSnapshot {
    pub resolutions_completed: u64,
    pub refreshes_completed: u64,
    pub failures_injected: u64,
}

impl WorkerMetrics {
    pub fn snapshot(&self) -> WorkerSnapshot {
        WorkerSnapshot {
            resolutions_completed: self.resolutions_completed.load(Ordering::Relaxed),
            refreshes_completed: self.refreshes_completed.load(Ordering::Relaxed),
            failures_injected: self.resolution_failures_injected.load(Ordering::Relaxed)
                + self.refresh_failures_injected.load(Ordering::Relaxed),
        }
    }

    pub fn take_samples(&self) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>) {
        (
            std::mem::take(&mut *self.e2e_latest_us.lock().expect("e2e_latest lock")),
            std::mem::take(&mut *self.e2e_oldest_us.lock().expect("e2e_oldest lock")),
            std::mem::take(&mut *self.resolution_batch_us.lock().expect("res_us lock")),
            std::mem::take(&mut *self.refresh_batch_us.lock().expect("ref_us lock")),
        )
    }

    pub fn clear_samples(&self) {
        self.e2e_latest_us.lock().expect("e2e_latest lock").clear();
        self.e2e_oldest_us.lock().expect("e2e_oldest lock").clear();
        self.resolution_batch_us
            .lock()
            .expect("res_us lock")
            .clear();
        self.refresh_batch_us.lock().expect("ref_us lock").clear();
    }
}

pub(super) fn spawn_workers(
    coordinator: Arc<dyn DemandTaskCoordinator>,
    plan: Arc<Plan>,
    state: Arc<PipelineState>,
    clock: Arc<MicrosSourceClock>,
    metrics: Arc<WorkerMetrics>,
    config: &RunConfig,
) -> JoinSet<super::Result<()>> {
    let mut set = JoinSet::new();

    let rel_ids: Vec<Arc<str>> = plan
        .entity_types
        .iter()
        .flat_map(|et| et.relationships.iter().map(|r| r.id.clone()))
        .collect();

    for worker_idx in 0..config.resolver_workers {
        let caps = ResolutionCapabilities {
            relationship_ids: if config.specialize_workers && !rel_ids.is_empty() {
                Some(HashSet::from([rel_ids[worker_idx % rel_ids.len()].clone()]))
            } else {
                None
            },
            project_ids: None,
            max_batch_size: config.resolver_batch_size,
        };
        let coordinator = coordinator.clone();
        let plan = plan.clone();
        let state = state.clone();
        let clock = clock.clone();
        let metrics = metrics.clone();
        let cfg = config.clone();
        set.spawn(async move {
            run_resolver_worker(
                worker_idx,
                caps,
                coordinator,
                plan,
                state,
                clock,
                metrics,
                cfg,
            )
            .await
        });
    }

    let view_ids: Vec<Arc<str>> = plan.views.iter().map(|v| v.id.clone()).collect();
    for worker_idx in 0..config.materializer_workers {
        let caps = RefreshCapabilities {
            view_ids: if config.specialize_workers && !view_ids.is_empty() {
                Some(HashSet::from([
                    view_ids[worker_idx % view_ids.len()].clone()
                ]))
            } else {
                None
            },
            project_ids: None,
            max_batch_size: config.materializer_batch_size,
        };
        let coordinator = coordinator.clone();
        let plan = plan.clone();
        let state = state.clone();
        let clock = clock.clone();
        let metrics = metrics.clone();
        let cfg = config.clone();
        set.spawn(async move {
            run_materializer_worker(
                worker_idx,
                caps,
                coordinator,
                plan,
                state,
                clock,
                metrics,
                cfg,
            )
            .await
        });
    }

    set
}

#[allow(clippy::too_many_arguments)]
async fn run_resolver_worker(
    worker_idx: usize,
    caps: ResolutionCapabilities,
    coordinator: Arc<dyn DemandTaskCoordinator>,
    plan: Arc<Plan>,
    state: Arc<PipelineState>,
    clock: Arc<MicrosSourceClock>,
    metrics: Arc<WorkerMetrics>,
    config: RunConfig,
) -> super::Result<()> {
    let mut rng = StdRng::seed_from_u64(plan.seed ^ (worker_idx as u64 + 1).wrapping_mul(0x517c));
    loop {
        let lease = match coordinator.acquire_resolution(caps.clone()).await {
            Ok(lease) => lease,
            Err(DemandTaskCoordinatorError::Shutdown) => return Ok(()),
            Err(err) => return Err(err.into()),
        };

        let started = std::time::Instant::now();
        simulate_latency(
            config.resolver_latency_ms,
            config.resolver_jitter_ms,
            &mut rng,
        )
        .await;

        let lease_proj_idx = Plan::parse_trailing_index(&lease.project_id)?;
        if lease_proj_idx < config.poisoned_projects {
            let fail_items: Vec<LeaseFailure<_>> = lease
                .items
                .iter()
                .map(|item| LeaseFailure {
                    entity: item.entity.clone(),
                    last_error: Some("poisoned project resolver failure".to_string()),
                })
                .collect();
            metrics
                .resolution_failures_injected
                .fetch_add(fail_items.len() as u64, Ordering::Relaxed);
            lease.fail(&fail_items).await?;
            continue;
        }

        let mut max_latest = 0u64;
        let mut fail_items = Vec::new();
        let mut pass_entities = Vec::new();

        for item in &lease.items {
            for bounds in item.continuations.values() {
                max_latest = max_latest.max(bounds.latest);
            }
            if config.resolver_failure_percent > 0
                && rng.gen_range(0..100) < config.resolver_failure_percent
            {
                fail_items.push(LeaseFailure {
                    entity: item.entity.clone(),
                    last_error: Some("simulated resolver failure".to_string()),
                });
            } else {
                pass_entities.push(item.entity.clone());
            }
        }

        if fail_items.len() == lease.items.len() {
            metrics
                .resolution_failures_injected
                .fetch_add(fail_items.len() as u64, Ordering::Relaxed);
            lease.fail(&fail_items).await?;
            continue;
        }

        let _read_ts = wait_past(&clock, &state, max_latest).await;
        let mut pages = Vec::new();
        let mut covered = Vec::with_capacity(lease.items.len());

        for item in &lease.items {
            let item_max_latest = item
                .continuations
                .values()
                .map(|b| b.latest)
                .max()
                .unwrap_or(0);
            let proj_idx = Plan::parse_trailing_index(&item.entity.project_id)?;
            let type_idx = plan.type_by_name[item.entity.entity_type.as_ref()];
            let entity_idx = Plan::parse_trailing_index(&item.entity.entity_id)?;
            let et = &plan.entity_types[type_idx];
            if let Some(p_idx) = et.parent {
                let parent_type_name = &plan.entity_types[p_idx].name;
                let rel = et
                    .relationships
                    .iter()
                    .find(|r| r.id == lease.relationship_id)
                    .ok_or_else(|| {
                        super::invalid(format!(
                            "unknown relationship {:?} for entity type {:?}",
                            lease.relationship_id, et.name
                        ))
                    })?;
                let parent_indices = &rel.parents_of[proj_idx][entity_idx];
                let target_ids: Vec<String> = parent_indices
                    .iter()
                    .map(|&pi| Plan::entity_id(parent_type_name, pi))
                    .collect();
                for chunk in target_ids.chunks(config.resolver_page_size.max(1)) {
                    pages.push(ResolutionTargetPage {
                        source: item.entity.clone(),
                        relationship_id: lease.relationship_id.clone(),
                        continuations: item.continuations.clone(),
                        target_entity_ids: chunk.to_vec(),
                    });
                }
            }
            covered.push((item.entity.clone(), item_max_latest.saturating_add(1)));
        }

        let page_count = pages.len() as u64;
        if !pages.is_empty() {
            lease.apply_targets(&pages).await?;
        }
        let item_count = lease.items.len() as u64;
        lease.complete(&covered).await?;

        let elapsed_us = started.elapsed().as_secs_f64() * 1_000.0;
        metrics
            .resolutions_completed
            .fetch_add(item_count, Ordering::Relaxed);
        metrics.resolution_batches.fetch_add(1, Ordering::Relaxed);
        metrics
            .target_pages_applied
            .fetch_add(page_count, Ordering::Relaxed);
        metrics
            .resolution_batch_us
            .lock()
            .expect("res_us lock")
            .push(elapsed_us);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_materializer_worker(
    worker_idx: usize,
    caps: RefreshCapabilities,
    coordinator: Arc<dyn DemandTaskCoordinator>,
    plan: Arc<Plan>,
    state: Arc<PipelineState>,
    clock: Arc<MicrosSourceClock>,
    metrics: Arc<WorkerMetrics>,
    config: RunConfig,
) -> super::Result<()> {
    let mut rng = StdRng::seed_from_u64(
        plan.seed
            ^ (worker_idx as u64 + 1)
                .wrapping_mul(0x9e37_79b9)
                .wrapping_add(17),
    );
    loop {
        let lease = match coordinator.acquire_refresh(caps.clone()).await {
            Ok(lease) => lease,
            Err(DemandTaskCoordinatorError::Shutdown) => return Ok(()),
            Err(err) => return Err(err.into()),
        };

        let started = std::time::Instant::now();
        simulate_latency(
            config.materializer_latency_ms,
            config.materializer_jitter_ms,
            &mut rng,
        )
        .await;

        let lease_proj_idx = Plan::parse_trailing_index(&lease.project_id)?;
        if lease_proj_idx < config.poisoned_projects {
            let fail_items: Vec<LeaseFailure<_>> = lease
                .items
                .iter()
                .map(|item| LeaseFailure {
                    entity: item.entity.clone(),
                    last_error: Some("poisoned project materializer failure".to_string()),
                })
                .collect();
            metrics
                .refresh_failures_injected
                .fetch_add(fail_items.len() as u64, Ordering::Relaxed);
            lease.fail(&fail_items).await?;
            continue;
        }

        let mut max_latest = 0u64;
        let mut fail_items = Vec::new();
        for item in &lease.items {
            max_latest = max_latest.max(item.demand.bounds.latest);
            if config.materializer_failure_percent > 0
                && rng.gen_range(0..100) < config.materializer_failure_percent
            {
                fail_items.push(LeaseFailure {
                    entity: item.entity.clone(),
                    last_error: Some("simulated materializer failure".to_string()),
                });
            }
        }

        if fail_items.len() == lease.items.len() {
            metrics
                .refresh_failures_injected
                .fetch_add(fail_items.len() as u64, Ordering::Relaxed);
            lease.fail(&fail_items).await?;
            continue;
        }

        let read_ts = wait_past(&clock, &state, max_latest).await;
        let view_idx = plan.view_by_name[lease.view_id.as_ref()];
        let root_type_idx = plan.views[view_idx].root_type_idx;
        let instance_idx = plan.views[view_idx]
            .instances
            .iter()
            .position(|id| id == &lease.instance_id)
            .expect("valid instance_id");

        let mut covered = Vec::with_capacity(lease.items.len());
        let mut latest_lags = Vec::with_capacity(lease.items.len());
        let mut oldest_lags = Vec::with_capacity(lease.items.len());

        for item in &lease.items {
            let proj_idx = Plan::parse_trailing_index(&item.entity.project_id)?;
            let root_entity_idx = Plan::parse_trailing_index(&item.entity.entity_id)?;
            let (root_version, contributing_checksum, _) =
                state.compute_expected_view(&plan, proj_idx, root_type_idx, root_entity_idx);
            let v_slot = plan.view_slot(view_idx, proj_idx, instance_idx, root_entity_idx);
            state.write_materialized_view(
                v_slot,
                MaterializedView {
                    covered_through: read_ts,
                    root_version,
                    contributing_checksum,
                },
            );
            covered.push((item.entity.clone(), read_ts));
            latest_lags.push(item.demand.bounds.latest);
            oldest_lags.push(item.demand.bounds.earliest);
        }

        let item_count = lease.items.len() as u64;
        lease.complete(&covered).await?;
        let settled_ts = clock.now();
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        metrics
            .refreshes_completed
            .fetch_add(item_count, Ordering::Relaxed);
        metrics.refresh_batches.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = metrics.e2e_latest_us.lock().expect("e2e_latest lock");
            for ts in latest_lags {
                guard.push(settled_ts.saturating_sub(ts) as f64 / 1_000.0);
            }
        }
        {
            let mut guard = metrics.e2e_oldest_us.lock().expect("e2e_oldest lock");
            for ts in oldest_lags {
                guard.push(settled_ts.saturating_sub(ts) as f64 / 1_000.0);
            }
        }
        metrics
            .refresh_batch_us
            .lock()
            .expect("ref_us lock")
            .push(elapsed_ms);
    }
}

async fn simulate_latency(base_ms: u64, jitter_ms: u64, rng: &mut StdRng) {
    let extra = if jitter_ms > 0 {
        rng.gen_range(0..=jitter_ms)
    } else {
        0
    };
    let total = base_ms.saturating_add(extra);
    if total > 0 {
        tokio::time::sleep(Duration::from_millis(total)).await;
    }
}

#[allow(dead_code)]
fn _unused(_: &EntityRef) {}
