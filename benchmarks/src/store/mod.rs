//! Workload-driven benchmarks for the public entity store interfaces.

mod backend;
mod config;
mod execute;
#[cfg(test)]
mod tests;
mod workload;
mod write_trace;

pub use backend::{NativeCalls, RoleCalls};
pub use config::{ConfigOverrides, MatrixSpec, ModeKind, ResolvedRun, resolve_runs};
pub use workload::{Timing, Workload};
pub use write_trace::{Durations, WriteLaneTrace, WriteTraceReport};
pub(crate) use write_trace::{WriteTraceSlot, attach_to_slots};

use crate::trace::TraceRecorder;
use backend::Stores;
use execute::{Batch, Fixtures, Observation};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io,
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};
use workload::{Key, KeySet, Kind, Operation, Phase, Plan, Role, Visibility};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    #[serde(alias = "shared-file")]
    SharedFile,
    #[serde(alias = "split-file")]
    SplitFile,
    Memory,
    #[serde(alias = "split-memory")]
    SplitMemory,
}

impl FromStr for Layout {
    type Err = Box<dyn std::error::Error + Send + Sync>;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "shared-file" => Ok(Self::SharedFile),
            "split-file" => Ok(Self::SplitFile),
            "memory" => Ok(Self::Memory),
            "split-memory" => Ok(Self::SplitMemory),
            _ => Err(invalid(format!("unknown layout {value}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Mode {
    Point,
    Bulk {
        size: usize,
    },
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
    pub mode: Mode,
    pub write_many_size: Option<usize>,
    pub read_many_size: Option<usize>,
    pub callers: usize,
    pub read_concurrency: Option<usize>,
    pub max_attempts: usize,
    pub force_conflicts: bool,
    pub trace_writes: bool,
    pub db_dir: Option<PathBuf>,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            layout: Layout::SharedFile,
            mode: Mode::Point,
            write_many_size: None,
            read_many_size: None,
            callers: 8,
            read_concurrency: None,
            max_attempts: 1024,
            force_conflicts: false,
            trace_writes: false,
            db_dir: None,
        }
    }
}

impl RunConfig {
    pub fn validate(&self) -> Result<()> {
        if self.callers == 0
            || self.read_concurrency == Some(0)
            || self.max_attempts == 0
            || matches!(self.mode, Mode::Bulk { size: 0 })
            || matches!(
                self.mode,
                Mode::Batched {
                    queue_capacity: 0,
                    ..
                } | Mode::Batched { max_items: 0, .. }
            )
            || self.write_many_size == Some(0)
            || self.read_many_size == Some(0)
        {
            return Err(invalid(
                "callers, batch size, queue_capacity, batch_items, and max_attempts must be positive",
            ));
        }
        if self.trace_writes && !matches!(self.mode, Mode::Batched { writes: true, .. }) {
            return Err(invalid("write tracing requires an enabled write batcher"));
        }
        Ok(())
    }

    fn request_size(&self, kind: Kind) -> Option<usize> {
        let override_size = match kind {
            Kind::Read => self.read_many_size,
            Kind::Create | Kind::Increment => self.write_many_size,
        };
        override_size.or(match self.mode {
            Mode::Bulk { size } => Some(size),
            Mode::Point | Mode::Batched { .. } => None,
        })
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
    pub operations_per_second: f64,
    pub forced_first_attempt_conflicts: usize,
    pub native_calls: RoleCalls,
    pub planned_write_requests: usize,
    pub planned_read_requests: usize,
    pub operations: Vec<OperationReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_trace: Option<WriteTraceReport>,
}

#[derive(Serialize)]
pub struct OperationReport {
    role: Role,
    kind: Kind,
    pub completed: usize,
    pub hits: usize,
    pub misses: usize,
    pub cas_attempts: usize,
    pub conflicts: usize,
    pub rereads: usize,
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

impl CompiledWorkload {
    pub fn validate_config(&self, config: &RunConfig) -> Result<()> {
        config.validate()?;
        if config.force_conflicts
            && (config.callers < 2
                || config.max_attempts < 2
                || config.request_size(Kind::Increment).is_some()
                || !self.0.phases.iter().any(is_single_key_increment_phase))
        {
            return Err(invalid(
                "forced conflicts need at least two callers and attempts, point or batched mode, and a phase containing only increments of one key",
            ));
        }
        Ok(())
    }
}

/// Run one workload against a fresh store and verify its final state.
pub async fn run(workload: Workload, config: RunConfig) -> Result<RunReport> {
    let compiled = workload.compile_plan()?;
    run_compiled(&compiled, config).await
}

/// Run one compiled workload against a fresh store and verify its final state.
pub async fn run_compiled(compiled: &CompiledWorkload, config: RunConfig) -> Result<RunReport> {
    compiled.validate_config(&config)?;
    let plan = &compiled.0;
    let fixtures = Arc::new(Fixtures::prepare(plan));
    let roles = plan
        .sets
        .iter()
        .map(|set| set.role)
        .collect::<BTreeSet<_>>();
    let dir = match &config.db_dir {
        Some(parent) => tempfile::tempdir_in(parent)?,
        None => tempfile::tempdir()?,
    };
    let recorder = config.trace_writes.then(TraceRecorder::default);
    let started = Instant::now();
    let stores = Arc::new(Stores::open(&config, &roles, dir.path(), recorder.as_ref()).await?);
    let initialization_ms = millis(started.elapsed());

    let result = async {
        let mut acknowledged = vec![Vec::new(); plan.sets.len()];
        let mut counters = BTreeMap::new();
        let mut reports = Vec::with_capacity(plan.phases.len());
        for phase in &plan.phases {
            let force = config.force_conflicts && is_single_key_increment_phase(phase);
            let mut next_counters = counters.clone();
            for op in &phase.operations {
                match op.kind {
                    Kind::Create => {
                        next_counters.insert(op.key, 0u64);
                    }
                    Kind::Increment => {
                        *next_counters
                            .get_mut(&op.key)
                            .expect("compiled increment key") += 1;
                    }
                    Kind::Read => {}
                }
            }
            let batches = make_batches(&phase.operations, &plan.sets, &config);
            let planned_write_requests = batches
                .iter()
                .filter(|batch| batch.kind() != Kind::Read)
                .count();
            let planned_read_requests = batches.len() - planned_write_requests;
            let before = stores.calls();
            let started = Instant::now();
            let result = run_phase(
                &stores,
                &fixtures,
                batches,
                &config,
                force,
                &mut acknowledged,
            )
            .await?;
            let elapsed = started.elapsed();
            let native_calls = stores.calls().since(before);

            verify_reads(&result.observations, &counters, &next_counters)?;
            reports.push(PhaseReport {
                name: phase.name.clone(),
                timing: phase.timing,
                elapsed_ms: millis(elapsed),
                operations_per_second: result.observations.len() as f64 / elapsed.as_secs_f64(),
                forced_first_attempt_conflicts: result.forced_conflicts,
                native_calls,
                planned_write_requests,
                planned_read_requests,
                operations: summarize(&result.observations, &plan.sets),
                write_trace: None,
            });
            counters = next_counters;
        }

        let started = Instant::now();
        if let Some(store) = &stores.source {
            execute::verify(store.as_ref(), &plan.sets, &fixtures.source, &counters).await?;
        }
        if let Some(store) = &stores.view {
            execute::verify(store.as_ref(), &plan.sets, &fixtures.view, &counters).await?;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((reports, millis(started.elapsed())))
    }
    .await;

    let shutdown = stores.shutdown().await;
    let (mut phases, verification_ms) = result?;
    shutdown?;
    if let Some(recorder) = recorder {
        write_trace::attach(&mut phases, recorder.drain())?;
    }
    Ok(RunReport {
        seed: plan.seed,
        config,
        initialization_ms,
        phases,
        verification_ms,
    })
}

fn is_single_key_increment_phase(phase: &Phase) -> bool {
    phase.operations.len() >= 2
        && phase.operations.iter().all(|operation| {
            operation.kind == Kind::Increment && operation.key == phase.operations[0].key
        })
}

fn make_batches(operations: &[Operation], sets: &[KeySet], config: &RunConfig) -> VecDeque<Batch> {
    let mut batches: VecDeque<Batch> = VecDeque::new();
    let mut keys = BTreeSet::new();
    for &op in operations {
        let limit = config.request_size(op.kind).unwrap_or(1);
        if let Some(batch) = batches.back_mut() {
            let first = batch.operations[0];
            if batch.operations.len() < limit
                && first.kind == op.kind
                && first.key.set == op.key.set
                && first.visibility == op.visibility
                && (op.kind == Kind::Read || keys.insert(op.key))
            {
                batch.operations.push(op);
                continue;
            }
        }

        keys.clear();
        if limit > 1 && op.kind != Kind::Read {
            keys.insert(op.key);
        }
        batches.push_back(Batch {
            operations: vec![op],
            role: sets[op.key.set].role,
        });
    }
    batches
}

struct PhaseResult {
    observations: Vec<Observation>,
    forced_conflicts: usize,
}

async fn run_phase(
    stores: &Arc<Stores>,
    fixtures: &Arc<Fixtures>,
    mut ready: VecDeque<Batch>,
    config: &RunConfig,
    force: bool,
    acknowledged: &mut [Vec<usize>],
) -> Result<PhaseResult> {
    let mut running = JoinSet::new();
    let mut deferred: BTreeMap<usize, VecDeque<Batch>> = BTreeMap::new();
    let mut observations = Vec::new();
    let forced_callers = if force {
        ready.len().min(config.callers)
    } else {
        0
    };
    let barrier = force.then(|| Arc::new(Barrier::new(forced_callers)));
    let mut launched = 0;
    let max_attempts = config.max_attempts;

    loop {
        while running.len() < config.callers {
            let Some(mut batch) = ready.pop_front() else {
                break;
            };
            let first = batch.operations[0];
            let bulk = config.request_size(first.kind).is_some();
            if first.visibility == Visibility::Acknowledged {
                let set = first.key.set;
                let available = &acknowledged[set];
                if available.is_empty() && batch.operations.iter().any(|op| !op.key.missing) {
                    deferred.entry(set).or_default().push_back(batch);
                    continue;
                }
                for op in &mut batch.operations {
                    if !op.key.missing {
                        op.key.index = available[op.key.index % available.len()];
                    }
                }
            }

            let stores = stores.clone();
            let fixtures = fixtures.clone();
            let barrier = barrier.clone().filter(|_| launched < forced_callers);
            launched += 1;
            running.spawn(async move {
                match batch.role {
                    Role::Source => {
                        execute::execute(
                            stores
                                .source
                                .as_ref()
                                .expect("selected source store")
                                .as_ref(),
                            &fixtures.source,
                            batch,
                            bulk,
                            max_attempts,
                            barrier.as_deref(),
                        )
                        .await
                    }
                    Role::View => {
                        execute::execute(
                            stores.view.as_ref().expect("selected view store").as_ref(),
                            &fixtures.view,
                            batch,
                            bulk,
                            max_attempts,
                            barrier.as_deref(),
                        )
                        .await
                    }
                }
            });
        }

        let Some(result) = running.join_next().await else {
            break;
        };
        let completed = match result {
            Ok(Ok(completed)) => completed,
            Ok(Err(error)) => {
                running.shutdown().await;
                return Err(error);
            }
            Err(error) => {
                running.shutdown().await;
                return Err(error.into());
            }
        };
        for item in &completed {
            if item.op.kind == Kind::Create {
                let key = item.op.key;
                acknowledged[key.set].push(key.index);
                if let Some(mut released) = deferred.remove(&key.set) {
                    while let Some(batch) = released.pop_back() {
                        ready.push_front(batch);
                    }
                }
            }
        }
        observations.extend(completed);
    }

    if !deferred.is_empty() {
        return Err(invalid(
            "phase ended with reads waiting for acknowledged creates",
        ));
    }
    let forced_conflicts = observations
        .iter()
        .filter(|item| item.forced_conflict)
        .count();
    if force && forced_conflicts != forced_callers - 1 {
        return Err(invalid(format!(
            "expected {} forced first-attempt conflicts, observed {forced_conflicts}",
            forced_callers - 1,
        )));
    }
    Ok(PhaseResult {
        observations,
        forced_conflicts,
    })
}

fn verify_reads(
    observations: &[Observation],
    before: &BTreeMap<Key, u64>,
    after: &BTreeMap<Key, u64>,
) -> Result<()> {
    let creates = observations
        .iter()
        .filter(|item| item.op.kind == Kind::Create && !before.contains_key(&item.op.key))
        .map(|item| (item.op.key, (item.started, item.finished)))
        .collect::<BTreeMap<_, _>>();
    for read in observations
        .iter()
        .filter(|item| item.op.kind == Kind::Read)
    {
        let key = read.op.key;
        let hit = read.counter.is_some();
        let valid = if key.missing {
            !hit
        } else if read.op.visibility == Visibility::Planned {
            let (started, finished) = creates[&key];
            if read.started >= finished {
                hit
            } else if read.finished < started {
                !hit
            } else {
                true
            }
        } else {
            hit
        };
        if !valid {
            return Err(invalid(format!("unexpected hit or miss for {key:?}")));
        }
        if let Some(counter) = read.counter
            && !(before.get(&key).copied().unwrap_or(0)..=after[&key]).contains(&counter)
        {
            return Err(invalid(format!("counter outside phase bounds for {key:?}")));
        }
    }
    Ok(())
}

fn summarize(observations: &[Observation], sets: &[KeySet]) -> Vec<OperationReport> {
    let mut grouped: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for item in observations {
        grouped
            .entry((sets[item.op.key.set].role, item.op.kind))
            .or_default()
            .push(item);
    }

    grouped
        .into_iter()
        .map(|((role, kind), items)| {
            let mut latency = Vec::with_capacity(items.len());
            let mut hits = 0;
            let mut misses = 0;
            let mut cas_attempts = 0;
            let mut conflicts = 0;
            for item in &items {
                latency.push(item.finished.duration_since(item.started));
                if kind == Kind::Read {
                    if item.counter.is_some() {
                        hits += 1;
                    } else {
                        misses += 1;
                    }
                }
                cas_attempts += item.attempts;
                conflicts += item.conflicts;
            }
            latency.sort_unstable();
            let percentile =
                |percent: usize| millis(latency[(latency.len() * percent).div_ceil(100) - 1]);
            OperationReport {
                role,
                kind,
                completed: items.len(),
                hits,
                misses,
                cas_attempts,
                conflicts,
                rereads: conflicts,
                p50_ms: percentile(50),
                p95_ms: percentile(95),
                p99_ms: percentile(99),
            }
        })
        .collect()
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}
