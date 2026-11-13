//! Backend-neutral scenarios with explicit source freshness and ordered outputs.
//!
//! Fixtures are deliberately strict: an omitted lookup or contributing source
//! is an error, rather than successful absence. Custom workers implement the
//! same resolver/materializer traits for real source and destination systems.
use crate::worker::{AssignedInput, InputAck, WorkRequest};
use crate::{
    journal::{FileJournal, MemoryJournal},
    storage::SqliteStore,
    *,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Mutex, task::JoinSet};

mod batch_driver;
mod concurrent_driver;
mod metrics;
pub use batch_driver::{
    BATCH_WORKERS, BatchCoordinatorMode, BatchRunOptions, BatchRunReport, BatchScenarioRunner,
};
pub use concurrent_driver::ConcurrentScenarioRunner;
use metrics::Timings;
pub use metrics::{LatencySummary, RunReport};

pub struct BackendHandles {
    pub store: Arc<dyn CoordinationStore>,
    pub journal: Arc<dyn Journal>,
    pub diagnostics: Option<Arc<dyn BackendDiagnostics>>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct BackendWriteMetrics {
    pub sqlite_applied_writes: u64,
    /// Known committed CAS transactions containing writes, not physical fsyncs.
    pub sqlite_write_commits: u64,
    pub sqlite_timings: Option<crate::storage::SqliteTimingSnapshot>,
    pub journal_append_syncs: u64,
    pub journal_append_calls: Option<u64>,
    pub journal_entries_appended: Option<u64>,
}

#[async_trait]
pub trait BackendDiagnostics: Send + Sync {
    fn enable_storage_timings(&self, _enabled: bool) {}
    async fn write_metrics(&self) -> Result<BackendWriteMetrics>;
}

struct SqliteDiagnostics {
    store: Arc<SqliteStore>,
    journal: Option<Arc<FileJournal>>,
}

#[async_trait]
impl BackendDiagnostics for SqliteDiagnostics {
    fn enable_storage_timings(&self, enabled: bool) {
        self.store.enable_timings(enabled);
    }
    async fn write_metrics(&self) -> Result<BackendWriteMetrics> {
        let sqlite = self.store.write_metrics();
        let journal = if let Some(journal) = &self.journal {
            Some(journal.write_metrics().await?)
        } else {
            None
        };
        Ok(BackendWriteMetrics {
            sqlite_applied_writes: sqlite.applied_writes,
            sqlite_write_commits: sqlite.durable_write_commits,
            sqlite_timings: self.store.timing_snapshot(),
            journal_append_syncs: journal.as_ref().map_or(0, |metrics| metrics.sync_calls),
            journal_append_calls: journal.as_ref().map(|metrics| metrics.append_calls),
            journal_entries_appended: journal.as_ref().map(|metrics| metrics.entries_appended),
        })
    }
}

#[async_trait]
pub trait BackendFactory: Send + Sync {
    fn name(&self) -> &str;
    async fn open(&self) -> Result<BackendHandles>;
}

pub struct SqliteFileBackend {
    directory: PathBuf,
}

impl SqliteFileBackend {
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self {
            directory: directory.as_ref().into(),
        }
    }
}

#[async_trait]
impl BackendFactory for SqliteFileBackend {
    fn name(&self) -> &str {
        "sqlite-file+journal-file"
    }
    async fn open(&self) -> Result<BackendHandles> {
        // Acquire the journal's process exclusion before opening coordination state.
        tokio::fs::create_dir_all(&self.directory).await?;
        let journal = Arc::new(FileJournal::open(self.directory.join("tasks.journal")).await?);
        let store = Arc::new(SqliteStore::open(self.directory.join("state.sqlite")).await?);
        let diagnostics = Some(Arc::new(SqliteDiagnostics {
            store: store.clone(),
            journal: Some(journal.clone()),
        }) as Arc<dyn BackendDiagnostics>);
        Ok(BackendHandles {
            store,
            journal,
            diagnostics,
        })
    }
}

/// Ephemeral comparison profile; it makes no process-restart durability promise.
pub struct SqliteMemoryBackend;

#[async_trait]
impl BackendFactory for SqliteMemoryBackend {
    fn name(&self) -> &str {
        "sqlite-memory+journal-memory"
    }
    async fn open(&self) -> Result<BackendHandles> {
        let store = Arc::new(SqliteStore::memory().await?);
        let diagnostics = Some(Arc::new(SqliteDiagnostics {
            store: store.clone(),
            journal: None,
        }) as Arc<dyn BackendDiagnostics>);
        Ok(BackendHandles {
            store,
            journal: Arc::new(MemoryJournal::default()),
            diagnostics,
        })
    }
}

#[derive(Clone, Debug)]
pub struct SourceDocument {
    pub value: Value,
    pub fresh_through: Timestamp,
}

#[derive(Clone)]
pub struct Scenario {
    pub configuration: Configuration,
    pub changes: Vec<Change>,
    pub relationships: BTreeMap<(String, EntityRef), Vec<Target>>,
    pub sources: BTreeMap<EntityRef, SourceDocument>,
    pub assemblies: BTreeMap<(String, EntityRef), Vec<EntityRef>>,
    pub page_size: usize,
}

impl Scenario {
    pub fn new(configuration: Configuration) -> Self {
        Self {
            configuration,
            changes: vec![],
            relationships: BTreeMap::new(),
            sources: BTreeMap::new(),
            assemblies: BTreeMap::new(),
            page_size: 64,
        }
    }
    pub fn change(mut self, change: Change) -> Self {
        self.changes.push(change);
        self
    }
    pub fn relationship(
        mut self,
        rule: impl Into<String>,
        entity: EntityRef,
        targets: Vec<Target>,
    ) -> Self {
        self.relationships.insert((rule.into(), entity), targets);
        self
    }
    pub fn source(mut self, entity: EntityRef, value: Value, fresh_through: Timestamp) -> Self {
        self.sources.insert(
            entity,
            SourceDocument {
                value,
                fresh_through,
            },
        );
        self
    }
    pub fn assembly(
        mut self,
        subscription: impl Into<String>,
        output: EntityRef,
        inputs: Vec<EntityRef>,
    ) -> Self {
        self.assemblies
            .insert((subscription.into(), output), inputs);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OutputKey {
    pub entity: EntityRef,
    pub subscription_id: String,
    pub view_id: String,
    pub definition_version: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PublishedDocument {
    pub covered_through: Timestamp,
    pub value: Value,
}

/// Test destination retains ordering evidence. Publication survives engine reopen
/// when this worker is retained; process-crash tests use a separate durable worker.
pub struct FixtureWorkers {
    fixture: Mutex<Scenario>,
    outputs: Mutex<BTreeMap<OutputKey, PublishedDocument>>,
}

impl FixtureWorkers {
    pub fn new(scenario: Scenario) -> Self {
        Self {
            fixture: Mutex::new(scenario),
            outputs: Mutex::new(BTreeMap::new()),
        }
    }
    pub async fn set_source(&self, entity: EntityRef, value: Value, fresh_through: Timestamp) {
        self.fixture.lock().await.sources.insert(
            entity,
            SourceDocument {
                value,
                fresh_through,
            },
        );
    }
    pub async fn outputs(&self) -> BTreeMap<OutputKey, PublishedDocument> {
        self.outputs.lock().await.clone()
    }
    pub async fn output(
        &self,
        entity: &EntityRef,
        subscription: &str,
    ) -> Option<PublishedDocument> {
        self.outputs
            .lock()
            .await
            .iter()
            .find(|(key, _)| &key.entity == entity && key.subscription_id == subscription)
            .map(|(_, value)| value.clone())
    }
}

#[async_trait]
impl ImpactResolver for FixtureWorkers {
    async fn resolve(&self, task: &Task, continuation: Option<&str>) -> Result<ResolutionPage> {
        let WorkKind::Resolve { rule, .. } = &task.kind else {
            return Err(Error::Invalid("resolver received refresh task".into()));
        };
        let fixture = self.fixture.lock().await;
        if fixture.page_size == 0 {
            return Err(Error::Invalid("page_size must be positive".into()));
        }
        let targets = fixture
            .relationships
            .get(&(rule.id.clone(), task.entity.clone()))
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "missing relationship fixture: {} {:?}",
                    rule.id, task.entity
                ))
            })?;
        let start = continuation
            .map(str::parse::<usize>)
            .transpose()
            .map_err(|_| Error::Invalid("invalid fixture continuation".into()))?
            .unwrap_or(0);
        if start > targets.len() {
            return Err(Error::Invalid("continuation beyond target list".into()));
        }
        let end = start.saturating_add(fixture.page_size).min(targets.len());
        Ok(ResolutionPage {
            targets: targets[start..end].to_vec(),
            continuation: (end < targets.len()).then(|| end.to_string()),
        })
    }
}

#[async_trait]
impl Materializer for FixtureWorkers {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        let WorkKind::Refresh { subscription } = &task.kind else {
            return Err(Error::Invalid("materializer received resolver task".into()));
        };
        let fixture = self.fixture.lock().await;
        let inputs = fixture
            .assemblies
            .get(&(subscription.id.clone(), task.entity.clone()))
            .ok_or_else(|| Error::Invalid("missing assembly fixture".into()))?;
        if inputs.is_empty() {
            return Err(Error::Invalid("assembly needs freshness evidence".into()));
        }
        let mut coverage = Timestamp::MAX;
        let mut values = Vec::with_capacity(inputs.len());
        for input in inputs {
            if input.project_id != task.entity.project_id
                || input.incarnation_id != task.entity.incarnation_id
            {
                return Err(Error::Invalid("cross-project assembly input".into()));
            }
            let source = fixture
                .sources
                .get(input)
                .ok_or_else(|| Error::Invalid("missing contributing source".into()))?;
            coverage = coverage.min(source.fresh_through);
            values.push(source.value.clone());
        }
        let key = OutputKey {
            entity: task.entity.clone(),
            subscription_id: subscription.id.clone(),
            view_id: subscription.view.id.clone(),
            definition_version: subscription.view.version,
        };
        let proposed = PublishedDocument {
            covered_through: coverage,
            value: Value::Array(values),
        };
        let mut outputs = self.outputs.lock().await;
        let output = outputs.entry(key).or_insert_with(|| proposed.clone());
        if proposed.covered_through > output.covered_through {
            *output = proposed;
        }
        Ok(output.covered_through)
    }
}

pub struct ScenarioRunner {
    pub engine: Engine,
    pub store: Arc<dyn CoordinationStore>,
    pub journal: Arc<dyn Journal>,
    pub workers: Arc<FixtureWorkers>,
    pub diagnostics: Option<Arc<dyn BackendDiagnostics>>,
}

#[derive(Clone, Debug)]
pub struct RunOptions {
    pub parallelism: usize,
    pub admission_batch: usize,
    /// Opportunistic only: drain up to this many already-finished invocations.
    pub result_batch: usize,
    pub max_admitted_tasks: usize,
    pub max_steps: usize,
    /// Optional source/API latency model, outside all fixture locks. Included
    /// in worker_execution, never in coordinator occupancy.
    pub worker_delay: Duration,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            parallelism: 1,
            admission_batch: 128,
            result_batch: 16,
            max_admitted_tasks: 128,
            max_steps: 100_000,
            worker_delay: Duration::ZERO,
        }
    }
}

#[derive(Default)]
struct WorkerStats {
    active: AtomicUsize,
    peak: AtomicUsize,
    ready: AtomicUsize,
    peak_ready: AtomicUsize,
}

struct ActiveWorker(Arc<WorkerStats>);

impl ActiveWorker {
    fn enter(stats: Arc<WorkerStats>) -> Self {
        let active = stats.active.fetch_add(1, Ordering::SeqCst) + 1;
        stats.peak.fetch_max(active, Ordering::SeqCst);
        Self(stats)
    }
}

impl Drop for ActiveWorker {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

enum WorkerValue {
    Resolution(ResolutionPage),
    Coverage(Timestamp),
}

struct WorkerCompletion {
    task_id: String,
    ready_at: Instant,
    started_at: Instant,
    finished_at: Instant,
    value: Result<WorkerValue>,
}

struct ReadyResult {
    input: crate::engine::TaskResult,
    finished_at: Instant,
    first_apply: Option<Instant>,
    submission: Option<String>,
}

impl ReadyResult {
    fn collect(
        completion: WorkerCompletion,
        timings: &mut Timings,
        stats: &WorkerStats,
    ) -> Result<Self> {
        stats.ready.fetch_sub(1, Ordering::SeqCst);
        let execution = completion.finished_at.duration_since(completion.started_at);
        timings
            .dispatch
            .record(completion.started_at.duration_since(completion.ready_at));
        timings.worker.record(execution);
        let input = match completion.value? {
            WorkerValue::Resolution(page) => {
                timings.resolver.record(execution);
                crate::engine::TaskResult::Resolution {
                    task_id: completion.task_id,
                    page,
                }
            }
            WorkerValue::Coverage(covered_through) => {
                timings.materializer.record(execution);
                crate::engine::TaskResult::Refresh {
                    task_id: completion.task_id,
                    covered_through,
                }
            }
        };
        Ok(Self {
            input,
            finished_at: completion.finished_at,
            first_apply: None,
            submission: None,
        })
    }
    fn task_id(&self) -> &str {
        match &self.input {
            crate::engine::TaskResult::Resolution { task_id, .. }
            | crate::engine::TaskResult::Refresh { task_id, .. } => task_id,
        }
    }
}

struct TaskTiming {
    admitted: Instant,
    ready: Instant,
}

impl RunOptions {
    fn validate(&self) -> Result<()> {
        if self.parallelism == 0
            || self.admission_batch == 0
            || self.result_batch == 0
            || self.result_batch > MAX_CAS_BATCH_ITEMS
            || self.max_steps == 0
            || self.parallelism > self.max_admitted_tasks
            || self.max_admitted_tasks > crate::engine::MAX_ACTIVE_TASKS
        {
            return Err(Error::Invalid("positive parallelism/admission/step budgets required; parallelism <= max_admitted_tasks <= 1024".into()));
        }
        Ok(())
    }
}

impl ScenarioRunner {
    pub async fn open(backend: &dyn BackendFactory, scenario: Scenario) -> Result<Self> {
        Self::open_with_policy(backend, scenario, crate::SchedulingPolicy::default()).await
    }
    pub async fn open_with_policy(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        policy: crate::SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_with_execution_mode(backend, scenario, policy, ExecutionMode::Ephemeral).await
    }
    pub async fn open_checkpointed(
        backend: &dyn BackendFactory,
        scenario: Scenario,
    ) -> Result<Self> {
        Self::open_with_execution_mode(
            backend,
            scenario,
            crate::SchedulingPolicy::default(),
            ExecutionMode::Checkpointed,
        )
        .await
    }
    pub async fn open_with_execution_mode(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        policy: crate::SchedulingPolicy,
        execution_mode: ExecutionMode,
    ) -> Result<Self> {
        let handles = backend.open().await?;
        let engine = match execution_mode {
            ExecutionMode::Ephemeral => {
                Engine::open_ephemeral_with_policy(
                    handles.store.clone(),
                    scenario.configuration.clone(),
                    policy,
                )
                .await?
            }
            ExecutionMode::Checkpointed => {
                Engine::open_checkpointed_with_policy(
                    handles.store.clone(),
                    handles.journal.clone(),
                    scenario.configuration.clone(),
                    policy,
                )
                .await?
            }
        };
        Ok(Self {
            engine,
            store: handles.store,
            journal: handles.journal,
            workers: Arc::new(FixtureWorkers::new(scenario)),
            diagnostics: handles.diagnostics,
        })
    }
    pub async fn ingest(&mut self, changes: impl IntoIterator<Item = Change>) -> Result<()> {
        for change in changes {
            self.engine.ingest(change).await?;
        }
        Ok(())
    }
    /// Compatibility entry point: one worker and a budget of 128 coordinator
    /// steps per former batch round. Prefer run_with_options for load scenarios.
    pub async fn run_until_idle(&mut self, now: Timestamp, max_rounds: usize) -> Result<RunReport> {
        self.run_with_options(
            now,
            RunOptions {
                max_steps: max_rounds.saturating_mul(128),
                ..RunOptions::default()
            },
        )
        .await
    }

    pub async fn run_with_options(
        &mut self,
        now: Timestamp,
        options: RunOptions,
    ) -> Result<RunReport> {
        self.run_with_workers(now, options, self.workers.clone(), self.workers.clone())
            .await
    }

    /// Workers execute independently; only this owner applies results and admits
    /// work. There is at most one outstanding invocation per task, including
    /// paginated resolver work. Joins include completed-but-unaccepted results,
    /// bounding the result buffer by parallelism as well as bounding execution.
    pub async fn run_with_workers(
        &mut self,
        now: Timestamp,
        options: RunOptions,
        resolver: Arc<dyn ImpactResolver>,
        materializer: Arc<dyn Materializer>,
    ) -> Result<RunReport> {
        options.validate()?;
        let mut workers = JoinSet::new();
        let result = self
            .drive(now, &options, resolver, materializer, &mut workers)
            .await;
        // A failed operation cannot leave sibling async workers running behind
        // an explicit retry. Cancellation does not undo external publication.
        if result.is_err() {
            workers.shutdown().await;
            self.engine.abandon_worker_session();
        }
        result
    }

    async fn drive(
        &mut self,
        now: Timestamp,
        options: &RunOptions,
        resolver: Arc<dyn ImpactResolver>,
        materializer: Arc<dyn Materializer>,
        workers: &mut JoinSet<WorkerCompletion>,
    ) -> Result<RunReport> {
        let started = Instant::now();
        let mut report = RunReport {
            coordinator_mode: "sequential".into(),
            parallelism: options.parallelism,
            result_batch_limit: options.result_batch,
            ..RunReport::default()
        };
        let mut timings = Timings::default();
        let stats = Arc::new(WorkerStats::default());
        let mut in_flight = BTreeSet::new();
        let mut assigned = BTreeMap::<String, AssignedInput>::new();
        let mut task_times = BTreeMap::<String, TaskTiming>::new();
        let mut deferred = VecDeque::<ReadyResult>::new();
        let mut last_deferred_reason: Option<String> = None;
        for round in 0..options.max_steps {
            report.rounds = round + 1;
            let control_started = Instant::now();
            let capacity = options.max_admitted_tasks.saturating_sub(assigned.len());
            if capacity > 0 {
                let admission_started = Instant::now();
                let tasks = self
                    .engine
                    .request_work(WorkRequest::Tasks {
                        now,
                        limit: capacity.min(options.admission_batch),
                        max_live_inputs: options.max_admitted_tasks,
                    })
                    .await?;
                timings.admission.record(admission_started.elapsed());
                report.tasks_created += tasks.admitted_inputs;
                report.peak_admitted_tasks = report.peak_admitted_tasks.max(tasks.live_inputs);
                let observed_at = Instant::now();
                for input in tasks.assignments.into_iter().flat_map(|a| a.inputs) {
                    let id = input.task.id.clone();
                    assigned.insert(id.clone(), input);
                    task_times.insert(
                        id,
                        TaskTiming {
                            admitted: observed_at,
                            ready: observed_at,
                        },
                    );
                }
            }
            let mut tasks: Vec<_> = assigned.values().cloned().collect();
            // Stable dispatch order makes concurrency sweeps reproducible despite
            // randomly generated execution identities.
            tasks.sort_by(|left, right| {
                left.task
                    .entity
                    .cmp(&right.task.entity)
                    .then_with(|| work_order(&left.task).cmp(&work_order(&right.task)))
            });
            for assignment in tasks {
                let task = assignment.task;
                if in_flight.len() >= options.parallelism {
                    break;
                }
                if in_flight.contains(&task.id) {
                    continue;
                }
                let observed_at = Instant::now();
                let ready_at = task_times
                    .entry(task.id.clone())
                    .or_insert(TaskTiming {
                        admitted: observed_at,
                        ready: observed_at,
                    })
                    .ready;
                let cursor = assignment.continuation;
                in_flight.insert(task.id.clone());
                let resolver = resolver.clone();
                let materializer = materializer.clone();
                let stats = stats.clone();
                let delay = options.worker_delay;
                workers.spawn(async move {
                    let started_at = Instant::now();
                    let active = ActiveWorker::enter(stats.clone());
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let value = match task.kind {
                        WorkKind::Resolve { .. } => resolver
                            .resolve(&task, cursor.as_deref())
                            .await
                            .map(WorkerValue::Resolution),
                        WorkKind::Refresh { .. } => materializer
                            .materialize(&task)
                            .await
                            .map(WorkerValue::Coverage),
                    };
                    let finished_at = Instant::now();
                    drop(active);
                    let ready = stats.ready.fetch_add(1, Ordering::SeqCst) + 1;
                    stats.peak_ready.fetch_max(ready, Ordering::SeqCst);
                    WorkerCompletion {
                        task_id: task.id,
                        ready_at,
                        started_at,
                        finished_at,
                        value,
                    }
                });
            }
            report.coordination_busy_seconds += control_started.elapsed().as_secs_f64();
            if workers.is_empty() && deferred.is_empty() {
                let idle_started = Instant::now();
                let idle = self.engine.is_idle().await?;
                let elapsed = idle_started.elapsed();
                timings.idle.record(elapsed);
                report.coordination_busy_seconds += elapsed.as_secs_f64();
                if idle {
                    report.elapsed_seconds = started.elapsed().as_secs_f64();
                    report.peak_worker_concurrency = stats.peak.load(Ordering::SeqCst);
                    report.peak_result_backlog = stats.peak_ready.load(Ordering::SeqCst);
                    timings.finish(&mut report);
                    return Ok(report);
                }
                tokio::task::yield_now().await;
                continue;
            }
            // New completions share a FIFO with deferred attempts. Otherwise a
            // hot key can monopolize a one-result batch and starve healthy peers.
            if deferred.is_empty() {
                let completion = workers.join_next().await.expect("nonempty worker set")?;
                deferred.push_back(ReadyResult::collect(completion, &mut timings, &stats)?);
            }
            let collection_started = Instant::now();
            while let Some(completion) = workers.try_join_next() {
                deferred.push_back(ReadyResult::collect(completion?, &mut timings, &stats)?);
            }
            stats.peak_ready.fetch_max(deferred.len(), Ordering::SeqCst);
            let mut batch = Vec::new();
            let mut result_bytes = 0_usize;
            let retry_submission = deferred.front().and_then(|r| r.submission.clone());
            if let Some(id) = &retry_submission {
                let mut kept = VecDeque::new();
                while let Some(item) = deferred.pop_front() {
                    if item.submission.as_ref() == Some(id) {
                        batch.push(item);
                    } else {
                        kept.push_back(item);
                    }
                }
                deferred = kept;
            }
            while retry_submission.is_none() && batch.len() < options.result_batch {
                let Some(front) = deferred.front() else {
                    break;
                };
                if front.submission.is_some() {
                    break;
                }
                let bytes = front.input.estimated_bytes()?;
                if !batch.is_empty() && result_bytes.saturating_add(bytes) > MAX_CAS_BATCH_BYTES {
                    break;
                }
                result_bytes = result_bytes.saturating_add(bytes);
                batch.push(deferred.pop_front().expect("front exists"));
            }
            let mut settled = Vec::new();
            let mut ready = Vec::new();
            for mut item in batch {
                if item.first_apply.is_none() {
                    timings.result_wait.record(item.finished_at.elapsed());
                    item.first_apply = Some(Instant::now());
                }
                ready.push(item);
            }
            report.coordination_busy_seconds += collection_started.elapsed().as_secs_f64();
            if !ready.is_empty() {
                report.application_batches += 1;
                report.result_application_attempts += ready.len();
                report.max_result_batch = report.max_result_batch.max(ready.len());
                let inputs: Vec<_> = ready.iter().map(|item| item.input.clone()).collect();
                let apply_started = Instant::now();
                let submission =
                    retry_submission.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                let status = if ready[0].submission.is_some() {
                    self.engine.retry_worker_submission(&submission).await?
                } else {
                    self.engine
                        .submit_worker_results(&submission, &inputs)
                        .await?
                };
                let elapsed = apply_started.elapsed();
                timings.batch_apply.record(elapsed);
                report.coordination_busy_seconds += elapsed.as_secs_f64();
                let acknowledgements: BTreeMap<_, _> = status
                    .inputs
                    .iter()
                    .map(|a| (a.input_id.as_str(), a.state.clone()))
                    .collect();
                for mut item in ready {
                    let acknowledgement = acknowledgements
                        .get(item.task_id())
                        .ok_or_else(|| Error::Invalid("missing worker acknowledgement".into()))?;
                    match acknowledgement {
                        InputAck::Complete | InputAck::Continue { .. } => {
                            settled.push((item, acknowledgement.clone()))
                        }
                        InputAck::Pending => {
                            last_deferred_reason =
                                Some("coordinator retained pending submission".into());
                            report.deferred_result_attempts += 1;
                            item.submission = Some(submission.clone());
                            deferred.push_back(item);
                        }
                    }
                }
                if status.is_complete() {
                    self.engine.acknowledge_submission(&submission)?;
                }
            }
            for (item, acknowledgement) in settled {
                timings.apply.record(
                    item.first_apply
                        .expect("accepted result was attempted")
                        .elapsed(),
                );
                match &item.input {
                    crate::engine::TaskResult::Resolution { .. } => report.resolver_pages += 1,
                    crate::engine::TaskResult::Refresh { .. } => report.materializations += 1,
                }
                let task_id = item.task_id();
                in_flight.remove(task_id);
                if acknowledgement == InputAck::Complete {
                    assigned.remove(task_id);
                    report.tasks_completed += 1;
                    if let Some(timing) = task_times.remove(task_id) {
                        timings.lifetime.record(timing.admitted.elapsed());
                    }
                } else if let Some(timing) = task_times.get_mut(task_id) {
                    if let InputAck::Continue { continuation } = acknowledgement {
                        assigned
                            .get_mut(task_id)
                            .expect("assigned input")
                            .continuation = Some(continuation);
                    }
                    timing.ready = Instant::now();
                }
            }
        }
        Err(Error::Invalid(format!(
            "scenario did not converge in {} coordinator steps at time {now}; last deferred result: {}",
            options.max_steps,
            last_deferred_reason.as_deref().unwrap_or("none")
        )))
    }
}

fn work_order(task: &Task) -> (bool, &str) {
    match &task.kind {
        WorkKind::Resolve { rule, .. } => (false, &rule.id),
        WorkKind::Refresh { subscription } => (true, &subscription.id),
    }
}

pub fn commerce_configuration() -> Configuration {
    Configuration {
        rules: vec![
            Rule {
                id: "price-variant".into(),
                contract: "sku/v1".into(),
                source_type: "Price".into(),
                target_type: "Variant".into(),
            },
            Rule {
                id: "variant-product".into(),
                contract: "parent/v1".into(),
                source_type: "Variant".into(),
                target_type: "Product".into(),
            },
        ],
        projects: vec![Project {
            id: "shop-a".into(),
            incarnation_id: "i1".into(),
            subscriptions: vec![
                Subscription {
                    id: "s-price".into(),
                    view: ViewDefinition {
                        id: "prices".into(),
                        version: 1,
                        contract: "price/v1".into(),
                        entity_type: "Price".into(),
                        stability_period: 2,
                        max_latency: 30,
                    },
                },
                Subscription {
                    id: "s-product".into(),
                    view: ViewDefinition {
                        id: "products".into(),
                        version: 1,
                        contract: "product/v1".into(),
                        entity_type: "Product".into(),
                        stability_period: 2,
                        max_latency: 30,
                    },
                },
            ],
        }],
    }
}

pub fn commerce_entity(entity_type: &str, id: impl Into<String>) -> EntityRef {
    EntityRef {
        project_id: "shop-a".into(),
        incarnation_id: "i1".into(),
        source_system: "catalog".into(),
        entity_type: entity_type.into(),
        entity_id: id.into(),
    }
}

/// One price and variant per product; all products independently enumerate their
/// contributing source records, so view assembly does not use propagated outputs.
pub fn commerce_scenario(products: usize) -> Scenario {
    let mut scenario = Scenario::new(commerce_configuration());
    for index in 0..products {
        let price = commerce_entity("Price", format!("price-{index:08}"));
        let variant = commerce_entity("Variant", format!("variant-{index:08}"));
        let product = commerce_entity("Product", format!("product-{index:08}"));
        scenario.changes.push(Change {
            entity: price.clone(),
            changed_at: 10,
            metadata: Metadata::new(),
        });
        scenario = scenario
            .relationship(
                "price-variant",
                price.clone(),
                vec![Target {
                    entity: variant.clone(),
                    metadata: Metadata::new(),
                }],
            )
            .relationship(
                "variant-product",
                variant.clone(),
                vec![Target {
                    entity: product.clone(),
                    metadata: Metadata::new(),
                }],
            )
            .source(
                price.clone(),
                serde_json::json!({"centAmount": index + 100}),
                100,
            )
            .source(
                variant.clone(),
                serde_json::json!({"sku": format!("sku-{index}")}),
                101,
            )
            .source(
                product.clone(),
                serde_json::json!({"name": format!("Product {index}")}),
                102,
            )
            .assembly("s-price", price.clone(), vec![price.clone()])
            .assembly("s-product", product.clone(), vec![product, variant, price]);
    }
    scenario
}
