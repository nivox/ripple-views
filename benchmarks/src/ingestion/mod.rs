//! Workload-driven benchmarks for the raw change ingestion pipeline.

mod backend;
mod config;
mod setup;
#[cfg(test)]
mod tests;
mod verify;
mod workload;

pub use backend::{NativeCalls, RoleCalls};
pub use config::{
    ConfigOverrides, IngestorKind, MatrixSpec, ResolvedRun, StoreModeKind, resolve_runs,
};
pub use workload::Workload;

use crate::{
    store::{Layout, Timing, WriteTraceReport},
    trace::TraceRecorder,
};
use backend::IngestionStores;
use ripple_views::{
    entities::{DEFAULT_COALESCER_MAX_TRACKED_KEYS, DEFAULT_COALESCER_MAX_WAVE_KEYS},
    model::{Change, ChangeMetadata, EntityRef},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use workload::Plan;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StoreMode {
    Direct,
    Batched {
        reads: bool,
        writes: bool,
        queue_capacity: usize,
        max_items: usize,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct RunConfig {
    pub layout: Layout,
    pub store_mode: StoreMode,
    pub ingestor: IngestorKind,
    pub callers: usize,
    pub call_batch_size: usize,
    pub read_concurrency: Option<usize>,
    pub max_cas_retries: usize,
    pub coalesce_demands: bool,
    pub coalescer_max_tracked_keys: usize,
    pub coalescer_max_wave_keys: usize,
    pub trace_writes: bool,
    pub db_dir: Option<PathBuf>,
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
            ingestor: IngestorKind::Default,
            callers: 16,
            call_batch_size: 1,
            read_concurrency: None,
            max_cas_retries: 1024,
            coalesce_demands: true,
            coalescer_max_tracked_keys: DEFAULT_COALESCER_MAX_TRACKED_KEYS,
            coalescer_max_wave_keys: DEFAULT_COALESCER_MAX_WAVE_KEYS,
            trace_writes: false,
            db_dir: None,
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
            || matches!(
                self.store_mode,
                StoreMode::Batched {
                    queue_capacity: 0,
                    ..
                } | StoreMode::Batched { max_items: 0, .. }
            )
        {
            return Err(invalid(
                "callers, call_batch_size, queue_capacity, batch_items, and max_cas_retries must be positive",
            ));
        }
        if self.trace_writes && !matches!(self.store_mode, StoreMode::Batched { writes: true, .. })
        {
            return Err(invalid("write tracing requires an enabled write batcher"));
        }
        Ok(())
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
    pub calls_completed: usize,
    pub changes_per_second: f64,
    pub calls_per_second: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    pub native_calls: RoleCalls,
    pub observer_source_updates: u64,
    pub observer_view_updates: u64,
    pub project_store_calls: u64,
    pub entity_types: Vec<EntityTypeReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_trace: Option<WriteTraceReport>,
}

#[derive(Serialize)]
pub struct EntityTypeReport {
    pub entity_type: String,
    pub completed: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

pub struct CompiledWorkload(Plan);

impl Workload {
    pub fn compile_plan(&self) -> Result<CompiledWorkload> {
        Ok(CompiledWorkload(self.compile()?))
    }
}

pub async fn run(workload: Workload, config: RunConfig) -> Result<RunReport> {
    let compiled = workload.compile_plan()?;
    run_compiled(&compiled, config).await
}

pub async fn run_compiled(compiled: &CompiledWorkload, config: RunConfig) -> Result<RunReport> {
    config.validate()?;
    let plan = &compiled.0;
    let dir = match &config.db_dir {
        Some(parent) => tempfile::tempdir_in(parent)?,
        None => tempfile::tempdir()?,
    };
    let recorder = config.trace_writes.then(TraceRecorder::default);
    let init_started = Instant::now();
    let stores = Arc::new(IngestionStores::open(&config, dir.path(), recorder.as_ref()).await?);
    let harness = Arc::new(setup::build_harness(plan, &stores, &config).await?);
    let initialization_ms = millis(init_started.elapsed());

    let result = async {
        let mut reports = Vec::with_capacity(plan.phases.len());
        for phase in &plan.phases {
            let calls = materialize_calls(plan, &phase.changes, config.call_batch_size);
            let before_calls = stores.calls();
            let before_obs = harness.observer.snapshot();
            let before_proj = harness.projects.calls();

            let started = Instant::now();
            let observations = run_phase(&harness.engine, calls, config.callers).await?;
            let elapsed = started.elapsed();

            let native_calls = stores.calls().since(before_calls);
            let after_obs = harness.observer.snapshot();
            let after_proj = harness.projects.calls();

            let calls_completed = observations.len();
            let changes_completed = phase.changes.len();
            let mut latencies: Vec<Duration> = observations
                .iter()
                .map(|o| o.finished.duration_since(o.started))
                .collect();
            latencies.sort_unstable();

            let (p50_ms, p95_ms, p99_ms, max_ms) = if latencies.is_empty() {
                (0.0, 0.0, 0.0, 0.0)
            } else {
                (
                    percentile(&latencies, 50),
                    percentile(&latencies, 95),
                    percentile(&latencies, 99),
                    millis(*latencies.last().expect("non-empty")),
                )
            };

            let entity_types = summarize_entity_types(plan, &observations);

            reports.push(PhaseReport {
                name: phase.name.clone(),
                timing: phase.timing,
                elapsed_ms: millis(elapsed),
                changes_completed,
                calls_completed,
                changes_per_second: changes_completed as f64 / elapsed.as_secs_f64(),
                calls_per_second: calls_completed as f64 / elapsed.as_secs_f64(),
                p50_ms,
                p95_ms,
                p99_ms,
                max_ms,
                native_calls,
                observer_source_updates: after_obs.0 - before_obs.0,
                observer_view_updates: after_obs.1 - before_obs.1,
                project_store_calls: after_proj - before_proj,
                entity_types,
                write_trace: None,
            });
        }

        let verify_started = Instant::now();
        verify::verify_final_state(plan, &stores, &harness.project_errors).await?;
        let verification_ms = millis(verify_started.elapsed());
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((reports, verification_ms))
    }
    .await;

    let shutdown = stores.shutdown().await;
    let (mut phases, verification_ms) = result?;
    shutdown?;

    if let Some(recorder) = recorder {
        let mut slots: Vec<crate::store::WriteTraceSlot<'_>> = phases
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
        phases,
        verification_ms,
    })
}

struct PreparedCall {
    changes: Vec<Change>,
    type_indices: Vec<usize>,
}

struct CallObservation {
    started: Instant,
    finished: Instant,
    type_indices: Vec<usize>,
}

fn materialize_calls(
    plan: &Plan,
    planned: &[workload::PlannedChange],
    call_batch_size: usize,
) -> VecDeque<PreparedCall> {
    let mut calls = VecDeque::with_capacity(planned.len().div_ceil(call_batch_size));
    for chunk in planned.chunks(call_batch_size) {
        let mut changes = Vec::with_capacity(chunk.len());
        let mut type_indices = Vec::with_capacity(chunk.len());
        for item in chunk {
            let mut metadata = ChangeMetadata::new();
            for k in 0..plan.metadata_keys {
                metadata.insert(format!("k{k}"), item.changed_at.into());
            }
            changes.push(Change {
                entity: EntityRef {
                    project_id: setup::project_id(item.project_idx).into(),
                    entity_type: plan.entity_types[item.type_idx].name.as_str().into(),
                    entity_id: setup::entity_id(item.entity_idx),
                },
                changed_at: item.changed_at,
                metadata,
            });
            type_indices.push(item.type_idx);
        }
        calls.push_back(PreparedCall {
            changes,
            type_indices,
        });
    }
    calls
}

async fn run_phase(
    engine: &Arc<ripple_views::entities::EntityManager>,
    mut ready: VecDeque<PreparedCall>,
    callers: usize,
) -> Result<Vec<CallObservation>> {
    let mut running = JoinSet::new();
    let mut observations = Vec::with_capacity(ready.len());

    loop {
        while running.len() < callers {
            let Some(call) = ready.pop_front() else {
                break;
            };
            let engine = engine.clone();
            running.spawn(async move {
                let started = Instant::now();
                if call.changes.len() == 1 {
                    engine.ingest_change(&call.changes[0]).await?;
                } else {
                    engine.ingest_changes(&call.changes).await?;
                }
                let finished = Instant::now();
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(CallObservation {
                    started,
                    finished,
                    type_indices: call.type_indices,
                })
            });
        }

        let Some(result) = running.join_next().await else {
            break;
        };
        match result {
            Ok(Ok(obs)) => observations.push(obs),
            Ok(Err(err)) => {
                running.shutdown().await;
                return Err(err);
            }
            Err(err) => {
                running.shutdown().await;
                return Err(err.into());
            }
        }
    }

    Ok(observations)
}

fn summarize_entity_types(plan: &Plan, observations: &[CallObservation]) -> Vec<EntityTypeReport> {
    let mut grouped: BTreeMap<usize, Vec<Duration>> = BTreeMap::new();
    for obs in observations {
        let elapsed = obs.finished.duration_since(obs.started);
        for &type_idx in &obs.type_indices {
            grouped.entry(type_idx).or_default().push(elapsed);
        }
    }

    grouped
        .into_iter()
        .map(|(type_idx, mut latencies)| {
            latencies.sort_unstable();
            EntityTypeReport {
                entity_type: plan.entity_types[type_idx].name.clone(),
                completed: latencies.len(),
                p50_ms: percentile(&latencies, 50),
                p95_ms: percentile(&latencies, 95),
                p99_ms: percentile(&latencies, 99),
            }
        })
        .collect()
}

fn percentile(sorted: &[Duration], percent: usize) -> f64 {
    millis(sorted[(sorted.len() * percent).div_ceil(100) - 1])
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}
