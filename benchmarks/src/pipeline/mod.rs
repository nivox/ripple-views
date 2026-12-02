//! Full-cycle `ingestion -> resolution -> materialization` pipeline benchmarks
//! using in-process pull-first `Lease` workers and post-drain view verification.

mod backend;
mod config;
mod state;
#[cfg(test)]
mod tests;
mod verify;
mod workers;
mod workload;

pub use backend::{NativeCalls, RoleCalls};
pub use config::{ConfigOverrides, MatrixSpec, ResolvedRun, parse_bool_flag, resolve_runs};
pub use workload::Workload;

use crate::{
    ingestion::StoreMode,
    store::{Layout, Timing, WriteTraceReport},
    trace::TraceRecorder,
};
use backend::{PipelineStores, build_catalog_and_projects};
use ripple_views::{
    entities::{
        CoalescerConfig, DEFAULT_COALESCER_MAX_TRACKED_KEYS, DEFAULT_COALESCER_MAX_WAVE_KEYS,
        EntityManager, EntityManagerDeps, GcConfig, GcHandle,
    },
    model::{Change, ChangeMetadata, EntityRef},
    tasks::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, CircuitBreakerConfig,
        DemandTaskCoordinator, DemandTaskCoordinatorDeps, RetryPolicy,
    },
};
use serde::Serialize;
use state::{MicrosSourceClock, PipelineState};
use std::{
    collections::VecDeque,
    io,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use workers::{WorkerMetrics, spawn_workers};
use workload::{CompiledPhase, Plan, PlannedOp};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

#[derive(Clone, Debug, Serialize)]
pub struct RunConfig {
    pub layout: Layout,
    pub store_mode: StoreMode,
    pub callers: usize,
    pub call_batch_size: usize,
    pub read_concurrency: Option<usize>,
    pub max_cas_retries: usize,
    pub coalesce_demands: bool,
    pub coalescer_max_tracked_keys: usize,
    pub coalescer_max_wave_keys: usize,
    pub trace_writes: bool,
    pub db_dir: Option<PathBuf>,

    // Scheduler
    pub max_ready_sources: usize,
    pub source_low_watermark: usize,
    pub max_ready_views: usize,
    pub view_low_watermark: usize,
    pub refill_page_size: usize,
    pub observer_channel_capacity: usize,
    pub periodic_reconcile_ms: u64,

    // Workers
    pub resolver_workers: usize,
    pub materializer_workers: usize,
    pub resolver_batch_size: usize,
    pub materializer_batch_size: usize,
    pub resolver_latency_ms: u64,
    pub resolver_jitter_ms: u64,
    pub materializer_latency_ms: u64,
    pub materializer_jitter_ms: u64,
    pub resolver_page_size: usize,
    pub resolver_failure_percent: u8,
    pub materializer_failure_percent: u8,
    pub specialize_workers: bool,
    pub poisoned_projects: usize,
    pub retry_base_backoff_ms: u64,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_backoff_ms: u64,
    pub gc_interval_ms: u64,
    pub gc_retention_ms: u64,
    pub gc_batch_limit: usize,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            layout: Layout::SharedFile,
            store_mode: StoreMode::Batched {
                reads: true,
                writes: true,
                queue_capacity: 64,
                max_items: 256,
            },
            callers: 8,
            call_batch_size: 1,
            read_concurrency: None,
            max_cas_retries: 1024,
            coalesce_demands: true,
            coalescer_max_tracked_keys: DEFAULT_COALESCER_MAX_TRACKED_KEYS,
            coalescer_max_wave_keys: DEFAULT_COALESCER_MAX_WAVE_KEYS,
            trace_writes: false,
            db_dir: None,
            max_ready_sources: 4_096,
            source_low_watermark: 1_024,
            max_ready_views: 4_096,
            view_low_watermark: 1_024,
            refill_page_size: 512,
            observer_channel_capacity: 1_024,
            periodic_reconcile_ms: 0,
            resolver_workers: 4,
            materializer_workers: 4,
            resolver_batch_size: 32,
            materializer_batch_size: 32,
            resolver_latency_ms: 0,
            resolver_jitter_ms: 0,
            materializer_latency_ms: 0,
            materializer_jitter_ms: 0,
            resolver_page_size: 64,
            resolver_failure_percent: 0,
            materializer_failure_percent: 0,
            specialize_workers: false,
            poisoned_projects: 0,
            retry_base_backoff_ms: 1_000,
            circuit_breaker_threshold: 5,
            circuit_breaker_backoff_ms: 1_000,
            gc_interval_ms: 0,
            gc_retention_ms: 0,
            gc_batch_limit: 256,
        }
    }
}

impl RunConfig {
    pub fn validate(&self) -> Result<()> {
        if self.callers == 0
            || self.call_batch_size == 0
            || self.read_concurrency == Some(0)
            || self.max_cas_retries == 0
            || (self.coalesce_demands
                && (self.coalescer_max_tracked_keys == 0 || self.coalescer_max_wave_keys == 0))
            || self.max_ready_sources == 0
            || self.max_ready_views == 0
            || self.refill_page_size == 0
            || self.observer_channel_capacity == 0
            || self.resolver_workers == 0
            || self.materializer_workers == 0
            || self.resolver_batch_size == 0
            || self.materializer_batch_size == 0
            || self.resolver_page_size == 0
            || self.resolver_failure_percent >= 100
            || self.materializer_failure_percent >= 100
            || (self.gc_interval_ms > 0 && self.gc_batch_limit == 0)
        {
            return Err(invalid("invalid pipeline RunConfig parameter"));
        }
        if self.trace_writes && !matches!(self.store_mode, StoreMode::Batched { writes: true, .. })
        {
            return Err(invalid("write tracing requires an enabled write batcher"));
        }
        Ok(())
    }

    fn scheduler_config(&self) -> BoundedHorizonConfig {
        let base_backoff = Duration::from_millis(self.retry_base_backoff_ms);
        let cb_base = Duration::from_millis(self.circuit_breaker_backoff_ms);
        BoundedHorizonConfig {
            max_ready_sources: self.max_ready_sources,
            source_low_watermark: self.source_low_watermark.min(self.max_ready_sources),
            max_ready_views: self.max_ready_views,
            view_low_watermark: self.view_low_watermark.min(self.max_ready_views),
            refill_page_size: self.refill_page_size,
            observer_channel_capacity: self.observer_channel_capacity,
            periodic_reconcile_interval: (self.periodic_reconcile_ms > 0)
                .then(|| Duration::from_millis(self.periodic_reconcile_ms)),
            retry_policy: RetryPolicy {
                base_backoff,
                max_backoff: base_backoff.max(Duration::from_secs(300)),
            },
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: self.circuit_breaker_threshold,
                base_backoff: cb_base,
                max_backoff: cb_base.max(Duration::from_secs(60)),
            },
        }
    }
}

#[derive(Serialize)]
pub struct RunReport {
    pub seed: u64,
    pub config: RunConfig,
    pub initialization_ms: f64,
    pub phases: Vec<PhaseReport>,
    pub verification_ms: f64,
}

#[derive(Serialize)]
pub struct PhaseReport {
    pub name: String,
    pub timing: Timing,
    pub elapsed_ms: f64,
    pub changes_completed: usize,
    pub resolutions_completed: u64,
    pub refreshes_completed: u64,
    pub changes_per_second: f64,
    pub resolutions_per_second: f64,
    pub refreshes_per_second: f64,
    pub ingest_p50_ms: f64,
    pub ingest_p95_ms: f64,
    pub ingest_p99_ms: f64,
    pub e2e_latest_p50_ms: f64,
    pub e2e_latest_p95_ms: f64,
    pub e2e_latest_p99_ms: f64,
    pub e2e_oldest_p95_ms: f64,
    pub refreshes_per_change: f64,
    pub failures_injected: u64,
    pub native_calls: RoleCalls,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_trace: Option<WriteTraceReport>,
}

pub struct CompiledWorkload(Arc<Plan>);

impl Workload {
    pub fn compile_plan(&self) -> Result<CompiledWorkload> {
        Ok(CompiledWorkload(Arc::new(self.compile()?)))
    }
}

pub async fn run_compiled(compiled: &CompiledWorkload, config: RunConfig) -> Result<RunReport> {
    config.validate()?;
    let plan = compiled.0.clone();

    if config.poisoned_projects >= plan.projects.len() {
        return Err(invalid(format!(
            "poisoned_projects ({}) must be less than projects.count ({})",
            config.poisoned_projects,
            plan.projects.len()
        )));
    }
    if config.specialize_workers {
        let total_relationships: usize = plan
            .entity_types
            .iter()
            .map(|et| et.relationships.len())
            .sum();
        if total_relationships > 0 && config.resolver_workers < total_relationships {
            return Err(invalid(format!(
                "specialize_workers=true requires resolver_workers ({}) >= relationships ({})",
                config.resolver_workers, total_relationships
            )));
        }
        if config.materializer_workers < plan.views.len() {
            return Err(invalid(format!(
                "specialize_workers=true requires materializer_workers ({}) >= views ({})",
                config.materializer_workers,
                plan.views.len()
            )));
        }
    }

    let temp_dir = match &config.db_dir {
        Some(parent) => {
            std::fs::create_dir_all(parent)?;
            tempfile::tempdir_in(parent)?
        }
        None => tempfile::tempdir()?,
    };
    let recorder = config.trace_writes.then(TraceRecorder::default);

    let init_started = Instant::now();
    let stores = PipelineStores::open(&config, temp_dir.path(), recorder.as_ref()).await?;
    let (catalog, projects) = build_catalog_and_projects(&plan).await?;

    let sched_cfg = config.scheduler_config();
    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        stores.source.clone(),
        stores.view.clone(),
    );
    deps.max_cas_retries = config.max_cas_retries;
    deps.coalescing = CoalescerConfig {
        enabled: config.coalesce_demands,
        max_tracked_keys: config.coalescer_max_tracked_keys,
        max_wave_keys: config.coalescer_max_wave_keys,
    };
    let engine = Arc::new(EntityManager::new(deps));

    let clock = Arc::new(MicrosSourceClock::new());
    let state = Arc::new(PipelineState::new(&plan));
    let initialization_ms = init_started.elapsed().as_secs_f64() * 1_000.0;

    let mut phase_idx = 0usize;
    let mut reports = Vec::with_capacity(plan.phases.len());
    let worker_metrics = Arc::new(WorkerMetrics::default());

    // Leading Setup phases with drain=false populate SQLite BEFORE BoundedHorizonCoordinator::start
    // so startup scan_pending populates from the pre-existing backlog.
    while phase_idx < plan.phases.len()
        && matches!(plan.phases[phase_idx].timing, Timing::Setup)
        && !plan.phases[phase_idx].drain
    {
        let report = execute_phase(
            &plan.phases[phase_idx],
            &plan,
            &engine,
            &state,
            &clock,
            &stores,
            &worker_metrics,
            None,
            &config,
        )
        .await?;
        reports.push(report);
        phase_idx += 1;
    }

    let tdeps = DemandTaskCoordinatorDeps::new(
        engine.clone(),
        catalog.handle(),
        projects,
        stores.source.clone(),
        stores.view.clone(),
    )
    .with_source_clock(clock.clone());
    let coordinator = Arc::new(BoundedHorizonCoordinator::start(tdeps, sched_cfg).await?);
    let task_coord: Arc<dyn DemandTaskCoordinator> = coordinator.clone();
    let mut workers = spawn_workers(
        task_coord,
        plan.clone(),
        state.clone(),
        clock.clone(),
        worker_metrics.clone(),
        &config,
    );

    let mut gc_handle: Option<GcHandle> = None;

    while phase_idx < plan.phases.len() {
        if config.gc_interval_ms > 0
            && gc_handle.is_none()
            && matches!(plan.phases[phase_idx].timing, Timing::Benchmark)
        {
            if config.gc_retention_ms > 0 {
                tokio::time::sleep(Duration::from_millis(config.gc_retention_ms)).await;
            }
            gc_handle = Some(engine.start_gc(GcConfig {
                retention_ttl: Duration::from_millis(config.gc_retention_ms),
                interval: Duration::from_millis(config.gc_interval_ms),
                batch_limit: config.gc_batch_limit,
            }));
        }
        let report = execute_phase(
            &plan.phases[phase_idx],
            &plan,
            &engine,
            &state,
            &clock,
            &stores,
            &worker_metrics,
            Some(&coordinator),
            &config,
        )
        .await?;
        reports.push(report);
        phase_idx += 1;
    }

    // Ensure full drain before verification even if the last phase had drain=false.
    drain_pipeline(&coordinator, &stores, &plan, &state, &config).await?;

    workers.abort_all();
    while let Some(res) = workers.join_next().await {
        match res {
            Ok(inner) => inner?,
            Err(err) if err.is_cancelled() => {}
            Err(err) => return Err(err.into()),
        }
    }

    if let Some(handle) = gc_handle {
        handle.shutdown().await;
    }

    coordinator.shutdown().await?;

    let verify_started = Instant::now();
    verify::verify_final_state(&plan, &state, &stores, &config).await?;
    let verification_ms = verify_started.elapsed().as_secs_f64() * 1_000.0;

    stores.shutdown().await?;

    if let Some(recorder) = recorder {
        let mut slots: Vec<crate::store::WriteTraceSlot<'_>> = reports
            .iter_mut()
            .map(|p| {
                (
                    (
                        p.native_calls.source.write,
                        p.native_calls.source.write_many,
                        p.native_calls.source.write_items,
                    ),
                    (
                        p.native_calls.view.write,
                        p.native_calls.view.write_many,
                        p.native_calls.view.write_items,
                    ),
                    &mut p.write_trace,
                )
            })
            .collect();
        crate::store::attach_to_slots(&mut slots, recorder.drain())?;
    }

    Ok(RunReport {
        seed: plan.seed,
        config,
        initialization_ms,
        phases: reports,
        verification_ms,
    })
}

#[allow(clippy::too_many_arguments)]
async fn execute_phase(
    phase: &CompiledPhase,
    plan: &Arc<Plan>,
    engine: &Arc<EntityManager>,
    state: &Arc<PipelineState>,
    clock: &Arc<MicrosSourceClock>,
    stores: &PipelineStores,
    worker_metrics: &Arc<WorkerMetrics>,
    coordinator: Option<&Arc<BoundedHorizonCoordinator>>,
    config: &RunConfig,
) -> Result<PhaseReport> {
    worker_metrics.clear_samples();
    let before_calls = stores.calls();
    let before_workers = worker_metrics.snapshot();

    let total_ops = phase.operations.len();
    let chunk_size = config.call_batch_size;
    let mut chunks: Vec<Vec<PlannedOp>> = Vec::with_capacity(total_ops.div_ceil(chunk_size));
    for chunk in phase.operations.chunks(chunk_size) {
        chunks.push(chunk.to_vec());
    }
    let queue = Arc::new(tokio::sync::Mutex::new(VecDeque::from(chunks)));

    let started = Instant::now();
    let mut callers = JoinSet::new();
    let per_caller_interval = (phase.rate_limit_per_sec > 0).then(|| {
        let secs_per_op = config.callers as f64 / phase.rate_limit_per_sec as f64;
        Duration::from_secs_f64(secs_per_op * chunk_size as f64)
    });

    for _ in 0..config.callers {
        let queue = queue.clone();
        let plan = plan.clone();
        let engine = engine.clone();
        let state = state.clone();
        let clock = clock.clone();
        callers.spawn(async move {
            let mut latencies_ms = Vec::new();
            let mut next_tick = Instant::now();
            loop {
                let batch = {
                    let mut q = queue.lock().await;
                    q.pop_front()
                };
                let Some(batch) = batch else {
                    break;
                };
                if let Some(interval) = per_caller_interval {
                    let now = Instant::now();
                    if next_tick > now {
                        tokio::time::sleep_until(next_tick.into()).await;
                    }
                    next_tick += interval;
                }
                let call_started = Instant::now();
                let slots: Vec<usize> = batch
                    .iter()
                    .map(|op| plan.source_slot(op.project_idx, op.type_idx, op.entity_idx))
                    .collect();
                let ts = state.emit_upstream_batch(&clock, &slots);
                let mut changes = Vec::with_capacity(batch.len());
                for op in &batch {
                    let et = &plan.entity_types[op.type_idx];
                    changes.push(Change {
                        entity: EntityRef {
                            project_id: plan.projects[op.project_idx].clone(),
                            entity_type: et.name.clone(),
                            entity_id: Plan::entity_id(&et.name, op.entity_idx),
                        },
                        changed_at: ts,
                        metadata: ChangeMetadata::new(),
                    });
                }
                if changes.len() == 1 {
                    engine.ingest_change(&changes[0]).await?;
                } else {
                    engine.ingest_changes(&changes).await?;
                }
                latencies_ms.push(call_started.elapsed().as_secs_f64() * 1_000.0);
            }
            Ok::<Vec<f64>, Box<dyn std::error::Error + Send + Sync>>(latencies_ms)
        });
    }

    let mut ingest_latencies = Vec::new();
    while let Some(res) = callers.join_next().await {
        ingest_latencies.extend(res??);
    }

    if phase.drain
        && let Some(coord) = coordinator
    {
        drain_pipeline(coord, stores, plan, state, config).await?;
    }

    let elapsed = started.elapsed();
    let elapsed_secs = elapsed.as_secs_f64().max(1e-9);
    let elapsed_ms = elapsed.as_secs_f64() * 1_000.0;

    let after_calls = stores.calls().since(before_calls);
    let after_workers = worker_metrics.snapshot();
    let res_done = after_workers
        .resolutions_completed
        .saturating_sub(before_workers.resolutions_completed);
    let ref_done = after_workers
        .refreshes_completed
        .saturating_sub(before_workers.refreshes_completed);
    let failures_injected = after_workers
        .failures_injected
        .saturating_sub(before_workers.failures_injected);

    let (mut e2e_latest, mut e2e_oldest, _, _) = worker_metrics.take_samples();

    Ok(PhaseReport {
        name: phase.name.clone(),
        timing: phase.timing,
        elapsed_ms,
        changes_completed: total_ops,
        resolutions_completed: res_done,
        refreshes_completed: ref_done,
        changes_per_second: total_ops as f64 / elapsed_secs,
        resolutions_per_second: res_done as f64 / elapsed_secs,
        refreshes_per_second: ref_done as f64 / elapsed_secs,
        ingest_p50_ms: percentile(&mut ingest_latencies, 0.50),
        ingest_p95_ms: percentile(&mut ingest_latencies, 0.95),
        ingest_p99_ms: percentile(&mut ingest_latencies, 0.99),
        e2e_latest_p50_ms: percentile(&mut e2e_latest, 0.50),
        e2e_latest_p95_ms: percentile(&mut e2e_latest, 0.95),
        e2e_latest_p99_ms: percentile(&mut e2e_latest, 0.99),
        e2e_oldest_p95_ms: percentile(&mut e2e_oldest, 0.95),
        refreshes_per_change: if total_ops > 0 {
            ref_done as f64 / total_ops as f64
        } else {
            0.0
        },
        failures_injected,
        native_calls: after_calls,
        write_trace: None,
    })
}

async fn drain_pipeline(
    coordinator: &BoundedHorizonCoordinator,
    stores: &PipelineStores,
    plan: &Plan,
    state: &PipelineState,
    config: &RunConfig,
) -> Result<()> {
    if config.poisoned_projects == 0 {
        loop {
            let stats = coordinator.index_stats().await?;
            if stats.ready_sources == 0
                && stats.in_flight_sources == 0
                && !stats.source_has_overflow
                && stats.ready_views == 0
                && stats.in_flight_views == 0
                && !stats.view_has_overflow
                && stores.source.scan_pending(None, 1).await?.is_empty()
                && stores.view.scan_pending(None, 1).await?.is_empty()
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    loop {
        if state.all_healthy_views_caught_up(plan, config.poisoned_projects)
            && !has_healthy_pending(stores, config.poisoned_projects).await?
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn has_healthy_pending(stores: &PipelineStores, poisoned_projects: usize) -> Result<bool> {
    let mut src_cursor = None;
    loop {
        let page = stores.source.scan_pending(src_cursor.as_ref(), 256).await?;
        if page.is_empty() {
            break;
        }
        for entry in &page {
            if Plan::parse_trailing_index(&entry.key.project_id)? >= poisoned_projects {
                return Ok(true);
            }
        }
        src_cursor = page.last().cloned();
        if page.len() < 256 {
            break;
        }
    }

    let mut view_cursor = None;
    loop {
        let page = stores.view.scan_pending(view_cursor.as_ref(), 256).await?;
        if page.is_empty() {
            break;
        }
        for entry in &page {
            if Plan::parse_trailing_index(&entry.key.project_id)? >= poisoned_projects {
                return Ok(true);
            }
        }
        view_cursor = page.last().cloned();
        if page.len() < 256 {
            break;
        }
    }
    Ok(false)
}

fn percentile(samples: &mut [f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let idx = ((samples.len() - 1) as f64 * p).round() as usize;
    samples[idx.min(samples.len() - 1)]
}
