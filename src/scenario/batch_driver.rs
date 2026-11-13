//! Four worker task slots; each batch executes entity callbacks sequentially.
use super::*;
use crate::{
    batching::{BatchedJournal, BatchedStore},
    concurrent::{ConcurrentCoordinator, ConcurrentOptions, CoordinatorHandle},
    engine::TaskResult,
    ready::{ReadyQueueOptions, ReadyQueueSnapshot},
    worker::{Assignment, InputAck, SubmissionStatus, WorkOffer, WorkRequest, WorkerResults},
};
use std::sync::atomic::AtomicU64;

pub const BATCH_WORKERS: usize = 4;
#[derive(Clone, Debug)]
pub enum BatchCoordinatorMode {
    Sequential,
    Concurrent { operations: usize },
}
#[derive(Clone, Debug)]
pub struct BatchRunOptions {
    pub max_inputs_per_task: usize,
    pub max_task_bytes: usize,
    pub max_steps: usize,
    /// Concurrent ephemeral runs prefill by default. Batch caps above apply to
    /// queue preparation too; None retains the direct-admission control.
    pub ready_queue: Option<ReadyQueueOptions>,
}
impl Default for BatchRunOptions {
    fn default() -> Self {
        Self {
            max_inputs_per_task: 32,
            max_task_bytes: 1024 * 1024,
            max_steps: 100_000,
            ready_queue: Some(ReadyQueueOptions::default()),
        }
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct BatchRunReport {
    pub completed_inputs: usize,
    pub admitted_inputs: usize,
    pub admitted_batches: usize,
    pub completed_batches: usize,
    pub batch_input_histogram: BTreeMap<usize, usize>,
    pub max_batch_inputs: usize,
    pub worker_peak: usize,
    pub entity_execution_peak: usize,
    pub worker_callback_seconds: f64,
    pub result_application_calls: u64,
    pub result_application_seconds: f64,
    pub admission_seconds: f64,
    pub creation_calls: usize,
    pub elapsed_seconds: f64,
    pub ingestion_seconds: f64,
    pub ingestion_queue_seconds: f64,
    pub ingested_changes: usize,
    pub ready_queue: Option<ReadyQueueSnapshot>,
    pub dispatch_seconds: f64,
    pub cancelled_inputs: usize,
    pub cancelled_batches: usize,
}
#[derive(Default)]
struct BatchStats {
    callbacks: AtomicU64,
    apply: AtomicU64,
    apply_calls: AtomicU64,
    ingestion: AtomicU64,
    ingestion_queue: AtomicU64,
    ingested: AtomicUsize,
    entities: WorkerStats,
    workers: WorkerStats,
}
fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}
#[derive(Clone)]
enum Control {
    Sequential(Arc<Mutex<Engine>>),
    Concurrent(CoordinatorHandle),
}
struct LocalResults(Arc<Mutex<Engine>>);
#[async_trait]
impl WorkerResults for LocalResults {
    async fn submit_results(&self, id: &str, inputs: Vec<TaskResult>) -> Result<SubmissionStatus> {
        self.0.lock().await.submit_worker_results(id, &inputs).await
    }
    async fn retry_submission(&self, id: &str) -> Result<SubmissionStatus> {
        self.0.lock().await.retry_worker_submission(id).await
    }
    async fn acknowledge_submission(&self, id: &str) -> Result<()> {
        self.0.lock().await.acknowledge_submission(id)
    }
}
impl Control {
    async fn ingest(&self, change: Change, stats: &BatchStats) -> Result<()> {
        let start = Instant::now();
        match self {
            Self::Sequential(engine) => {
                let mut engine = engine.lock().await;
                stats
                    .ingestion_queue
                    .fetch_add(nanos(start.elapsed()), Ordering::Relaxed);
                engine.ingest(change).await?;
            }
            Self::Concurrent(handle) => handle.ingest(change).await?,
        }
        stats
            .ingestion
            .fetch_add(nanos(start.elapsed()), Ordering::Relaxed);
        stats.ingested.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    async fn schedule(&self, options: &BatchRunOptions, slots: usize) -> Result<WorkOffer> {
        let request = WorkRequest::Batches {
            now: 100,
            limit: slots,
            max_inputs: options.max_inputs_per_task,
            max_bytes: options.max_task_bytes,
        };
        match self {
            Self::Sequential(engine) => engine.lock().await.request_work(request).await,
            Self::Concurrent(handle) => handle.worker().request_work(request).await,
        }
    }
    fn results(&self) -> Arc<dyn WorkerResults> {
        match self {
            Self::Sequential(engine) => Arc::new(LocalResults(engine.clone())),
            Self::Concurrent(handle) => Arc::new(handle.worker()),
        }
    }
    async fn idle(&self) -> Result<bool> {
        match self {
            Self::Sequential(engine) => engine.lock().await.is_idle().await,
            Self::Concurrent(handle) => {
                handle.reconcile().await?;
                handle.is_idle().await
            }
        }
    }
}

pub struct BatchScenarioRunner {
    control: Control,
    owner: Option<ConcurrentCoordinator>,
    store_writer: Option<BatchedStore>,
    journal_writer: Option<BatchedJournal>,
    pub store: Arc<dyn CoordinationStore>,
    pub journal: Arc<dyn Journal>,
    pub workers: Arc<FixtureWorkers>,
    pub diagnostics: Option<Arc<dyn BackendDiagnostics>>,
    execution_mode: ExecutionMode,
}
impl BatchScenarioRunner {
    pub async fn open(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        mode: BatchCoordinatorMode,
    ) -> Result<Self> {
        Self::open_with_policy(backend, scenario, mode, crate::SchedulingPolicy::default()).await
    }
    pub async fn open_with_policy(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        mode: BatchCoordinatorMode,
        policy: crate::SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_with_execution_mode(backend, scenario, mode, policy, ExecutionMode::Ephemeral)
            .await
    }
    pub async fn open_checkpointed(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        mode: BatchCoordinatorMode,
    ) -> Result<Self> {
        Self::open_with_execution_mode(
            backend,
            scenario,
            mode,
            crate::SchedulingPolicy::default(),
            ExecutionMode::Checkpointed,
        )
        .await
    }
    pub async fn open_with_execution_mode(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        mode: BatchCoordinatorMode,
        policy: crate::SchedulingPolicy,
        execution_mode: ExecutionMode,
    ) -> Result<Self> {
        let handles = backend.open().await?;
        let (control, owner, store_writer, journal_writer) = match mode {
            BatchCoordinatorMode::Sequential => (
                Control::Sequential(Arc::new(Mutex::new(match execution_mode {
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
                }))),
                None,
                None,
                None,
            ),
            BatchCoordinatorMode::Concurrent { operations } => {
                let store = BatchedStore::new(handles.store.clone(), 64)?;
                let journal = BatchedJournal::new(handles.journal.clone(), 64)?;
                let options = ConcurrentOptions {
                    max_operations: operations,
                    ..Default::default()
                };
                let owner = match execution_mode {
                    ExecutionMode::Ephemeral => {
                        ConcurrentCoordinator::open_ephemeral_with_policy(
                            Arc::new(store.clone()),
                            scenario.configuration.clone(),
                            options,
                            policy,
                        )
                        .await?
                    }
                    ExecutionMode::Checkpointed => {
                        ConcurrentCoordinator::open_checkpointed_with_policy(
                            Arc::new(store.clone()),
                            Arc::new(journal.clone()),
                            scenario.configuration.clone(),
                            options,
                            policy,
                        )
                        .await?
                    }
                };
                (
                    Control::Concurrent(owner.handle()),
                    Some(owner),
                    Some(store),
                    Some(journal),
                )
            }
        };
        Ok(Self {
            control,
            owner,
            store_writer,
            journal_writer,
            store: handles.store,
            journal: handles.journal,
            workers: Arc::new(FixtureWorkers::new(scenario)),
            diagnostics: handles.diagnostics,
            execution_mode,
        })
    }
    pub async fn ingest(
        &self,
        changes: impl IntoIterator<Item = Change>,
        parallelism: usize,
    ) -> Result<()> {
        feed(
            self.control.clone(),
            changes.into_iter().collect(),
            0,
            parallelism,
            Arc::new(BatchStats::default()),
        )
        .await
    }
    pub async fn run_with_options(&mut self, options: BatchRunOptions) -> Result<BatchRunReport> {
        self.run(options, None).await
    }
    pub async fn run_with_arrivals(
        &mut self,
        changes: Vec<Change>,
        offered_rate: u64,
        ingestion_parallelism: usize,
        options: BatchRunOptions,
    ) -> Result<BatchRunReport> {
        self.run(
            options,
            Some((changes, offered_rate, ingestion_parallelism)),
        )
        .await
    }
    async fn run(
        &mut self,
        options: BatchRunOptions,
        arrivals: Option<(Vec<Change>, u64, usize)>,
    ) -> Result<BatchRunReport> {
        if options.max_inputs_per_task == 0
            || options.max_inputs_per_task > 256
            || options.max_task_bytes == 0
            || options.max_steps == 0
        {
            return Err(Error::Invalid("invalid batch driver limits".into()));
        }
        let started = Instant::now();
        let stats = Arc::new(BatchStats::default());
        let queue_handle = if self.execution_mode == ExecutionMode::Ephemeral {
            if let (Control::Concurrent(handle), Some(settings)) =
                (&self.control, &options.ready_queue)
            {
                let mut settings = settings.clone();
                settings.max_inputs_per_task = options.max_inputs_per_task;
                settings.max_task_bytes = options.max_task_bytes;
                handle.configure_ready_queue(100, settings).await?;
                Some(handle.clone())
            } else {
                None
            }
        } else {
            None
        };
        let mut feeder = arrivals.map(|(changes, rate, parallelism)| {
            tokio::spawn(feed(
                self.control.clone(),
                changes,
                rate,
                parallelism,
                stats.clone(),
            ))
        });
        let mut jobs = JoinSet::new();
        let result = if let Some(handle) = queue_handle {
            self.drive_ready(handle, &options, &stats, &mut jobs, &mut feeder)
                .await
        } else {
            self.drive(&options, &stats, &mut jobs, &mut feeder).await
        };
        if result.is_err() {
            jobs.shutdown().await;
        }
        // Dropped replies cannot cancel accepted owner operations. Drain producers too.
        let feeder_result = if let Some(feeder) = feeder {
            feeder.await?
        } else {
            Ok(())
        };
        feeder_result?;
        let mut report = result?;
        report.elapsed_seconds = started.elapsed().as_secs_f64();
        report.worker_callback_seconds = stats.callbacks.load(Ordering::Relaxed) as f64 / 1e9;
        report.result_application_seconds = stats.apply.load(Ordering::Relaxed) as f64 / 1e9;
        report.result_application_calls = stats.apply_calls.load(Ordering::Relaxed);
        report.ingestion_seconds = stats.ingestion.load(Ordering::Relaxed) as f64 / 1e9;
        report.ingestion_queue_seconds = stats.ingestion_queue.load(Ordering::Relaxed) as f64 / 1e9;
        report.ingested_changes = stats.ingested.load(Ordering::Relaxed);
        report.worker_peak = stats.workers.peak.load(Ordering::SeqCst);
        report.entity_execution_peak = stats.entities.peak.load(Ordering::SeqCst);
        Ok(report)
    }
    async fn drive_ready(
        &self,
        handle: CoordinatorHandle,
        options: &BatchRunOptions,
        stats: &Arc<BatchStats>,
        jobs: &mut JoinSet<Result<(String, usize)>>,
        feeder: &mut Option<tokio::task::JoinHandle<Result<()>>>,
    ) -> Result<BatchRunReport> {
        let mut report = BatchRunReport::default();
        let mut notifications = handle.ready_notifications();
        for _ in 0..options.max_steps {
            notifications.borrow_and_update();
            while jobs.len() < BATCH_WORKERS {
                let started = Instant::now();
                let batch = handle.worker().take_ready().await?;
                report.dispatch_seconds += started.elapsed().as_secs_f64();
                let Some(batch) = batch else {
                    break;
                };
                let control = self.control.results();
                let workers = self.workers.clone();
                let stats = stats.clone();
                let steps = options.max_steps;
                jobs.spawn(async move {
                    let id = batch.id.clone();
                    execute(batch, control, workers, stats, steps)
                        .await
                        .map(|count| (id, count))
                });
            }
            if jobs.is_empty()
                && feeder.as_ref().is_none_or(|job| job.is_finished())
                && self.control.idle().await?
            {
                let queue = handle
                    .snapshot()
                    .await?
                    .ready_queue
                    .expect("configured queue");
                report.admitted_batches = queue.prepared_tasks as usize;
                report.admitted_inputs = queue.prepared_inputs as usize;
                report.cancelled_inputs = queue.invalidated_inputs as usize;
                report.cancelled_batches = queue.invalidated_tasks as usize;
                report.creation_calls = queue.refill_calls as usize;
                report.admission_seconds = queue.refill_seconds;
                report.max_batch_inputs = queue
                    .batch_input_histogram
                    .keys()
                    .copied()
                    .max()
                    .unwrap_or(0);
                report.batch_input_histogram = queue.batch_input_histogram.clone();
                report.ready_queue = Some(queue);
                return Ok(report);
            }
            if jobs.is_empty() {
                tokio::select! {
                    changed = notifications.changed() => { changed.map_err(|_| Error::Backend("ready queue closed".into()))?; }
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
                continue;
            }
            let result = tokio::select! {
                result = jobs.join_next() => result,
                changed = notifications.changed(), if jobs.len() < BATCH_WORKERS => {
                    changed.map_err(|_| Error::Backend("ready queue closed".into()))?;
                    continue;
                }
            };
            let (_, count) = result.expect("worker present")??;
            report.completed_inputs += count;
            report.completed_batches += 1;
            while let Some(result) = jobs.try_join_next() {
                let (_, count) = result??;
                report.completed_inputs += count;
                report.completed_batches += 1;
            }
        }
        Err(Error::Invalid(
            "batch scenario step budget exhausted".into(),
        ))
    }
    async fn drive(
        &self,
        options: &BatchRunOptions,
        stats: &Arc<BatchStats>,
        jobs: &mut JoinSet<Result<(String, usize)>>,
        feeder: &mut Option<tokio::task::JoinHandle<Result<()>>>,
    ) -> Result<BatchRunReport> {
        let mut report = BatchRunReport::default();
        let mut assigned = BTreeSet::new();
        for _ in 0..options.max_steps {
            if jobs.len() < BATCH_WORKERS {
                let start = Instant::now();
                let created = self
                    .control
                    .schedule(options, BATCH_WORKERS - jobs.len())
                    .await?;
                report.admission_seconds += start.elapsed().as_secs_f64();
                report.creation_calls += 1;
                report.admitted_batches += created.admitted_tasks;
                report.admitted_inputs += created.admitted_inputs;
                for batch in &created.assignments {
                    report.max_batch_inputs = report.max_batch_inputs.max(batch.inputs.len());
                    *report
                        .batch_input_histogram
                        .entry(batch.inputs.len())
                        .or_default() += 1;
                }
                for batch in created.assignments {
                    if jobs.len() >= BATCH_WORKERS {
                        break;
                    }
                    if assigned.insert(batch.id.clone()) {
                        let control = self.control.results();
                        let workers = self.workers.clone();
                        let stats = stats.clone();
                        let steps = options.max_steps;
                        jobs.spawn(async move {
                            let id = batch.id.clone();
                            execute(batch, control, workers, stats, steps)
                                .await
                                .map(|count| (id, count))
                        });
                    }
                }
            }
            if jobs.is_empty() {
                if feeder.as_ref().is_none_or(|job| job.is_finished())
                    && self.control.idle().await?
                {
                    return Ok(report);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            }
            let (id, count) = jobs.join_next().await.expect("worker present")??;
            assigned.remove(&id);
            report.completed_inputs += count;
            report.completed_batches += 1;
            while let Some(result) = jobs.try_join_next() {
                let (id, count) = result??;
                assigned.remove(&id);
                report.completed_inputs += count;
                report.completed_batches += 1;
            }
        }
        Err(Error::Invalid(
            "batch scenario step budget exhausted".into(),
        ))
    }
    pub async fn close(self) -> Result<BackendHandles> {
        let outcome = if let Some(owner) = self.owner {
            owner.shutdown().await.map(|_| ())
        } else {
            Ok(())
        };
        let store = if let Some(writer) = self.store_writer {
            writer.shutdown().await
        } else {
            Ok(())
        };
        let journal = if let Some(writer) = self.journal_writer {
            writer.shutdown().await
        } else {
            Ok(())
        };
        outcome?;
        store?;
        journal?;
        Ok(BackendHandles {
            store: self.store,
            journal: self.journal,
            diagnostics: self.diagnostics,
        })
    }
}
async fn feed(
    control: Control,
    changes: Vec<Change>,
    rate: u64,
    parallelism: usize,
    stats: Arc<BatchStats>,
) -> Result<()> {
    if parallelism == 0 || parallelism > 1024 {
        return Err(Error::Invalid(
            "ingestion parallelism must be 1..=1024".into(),
        ));
    }
    let start = tokio::time::Instant::now();
    let mut jobs = JoinSet::new();
    let mut failure = None;
    for (index, change) in changes.into_iter().enumerate() {
        if rate > 0 {
            tokio::time::sleep_until(start + Duration::from_secs_f64(index as f64 / rate as f64))
                .await;
        }
        if jobs.len() >= parallelism
            && let Err(error) = jobs.join_next().await.expect("ingress present")?
        {
            failure = Some(error);
            break;
        }
        let control = control.clone();
        let stats = stats.clone();
        jobs.spawn(async move { control.ingest(change, &stats).await });
    }
    while let Some(result) = jobs.join_next().await {
        if let Err(error) = result? {
            failure.get_or_insert(error);
        }
    }
    if let Some(error) = failure {
        Err(error)
    } else {
        Ok(())
    }
}

async fn execute(
    batch: Assignment,
    control: Arc<dyn WorkerResults>,
    workers: Arc<FixtureWorkers>,
    stats: Arc<BatchStats>,
    max_steps: usize,
) -> Result<usize> {
    let active = stats.workers.active.fetch_add(1, Ordering::SeqCst) + 1;
    stats.workers.peak.fetch_max(active, Ordering::SeqCst);
    struct Slot(Arc<BatchStats>);
    impl Drop for Slot {
        fn drop(&mut self) {
            self.0.workers.active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let _slot = Slot(stats.clone());
    let order: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| input.task.id.clone())
        .collect();
    let mut remaining: BTreeMap<_, _> = batch
        .inputs
        .into_iter()
        .map(|input| (input.task.id.clone(), input))
        .collect();
    let mut pending = VecDeque::<(String, BTreeSet<String>)>::new();
    let mut completed = 0;
    for _ in 0..max_steps {
        let waiting: BTreeSet<_> = pending
            .iter()
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect();
        let mut results = Vec::new();
        for id in &order {
            let Some(assigned) = remaining.get(id) else {
                continue;
            };
            if waiting.contains(id) {
                continue;
            }
            let input = &assigned.task;
            let count = stats.entities.active.fetch_add(1, Ordering::SeqCst) + 1;
            stats.entities.peak.fetch_max(count, Ordering::SeqCst);
            let start = Instant::now();
            let result = match input.kind {
                WorkKind::Resolve { .. } => workers
                    .resolve(input, assigned.continuation.as_deref())
                    .await
                    .map(|page| TaskResult::Resolution {
                        task_id: id.clone(),
                        page,
                    }),
                WorkKind::Refresh { .. } => {
                    workers
                        .materialize(input)
                        .await
                        .map(|covered_through| TaskResult::Refresh {
                            task_id: id.clone(),
                            covered_through,
                        })
                }
            };
            stats
                .callbacks
                .fetch_add(nanos(start.elapsed()), Ordering::Relaxed);
            stats.entities.active.fetch_sub(1, Ordering::SeqCst);
            results.push(result?);
        }
        if !results.is_empty() {
            let id = uuid::Uuid::new_v4().to_string();
            let mut waiting = results.iter().map(|r| r.id().to_string()).collect();
            let start = Instant::now();
            stats.apply_calls.fetch_add(1, Ordering::Relaxed);
            let status = control.submit_results(&id, results).await?;
            stats
                .apply
                .fetch_add(nanos(start.elapsed()), Ordering::Relaxed);
            completed += accept_acknowledgements(&status, &mut waiting, &mut remaining)?;
            if status.is_complete() {
                control.acknowledge_submission(&id).await?;
            } else {
                pending.push_back((id, waiting));
            }
        }
        let retries = pending.len();
        for _ in 0..retries {
            let (id, mut waiting) = pending.pop_front().expect("pending receipt");
            let start = Instant::now();
            stats.apply_calls.fetch_add(1, Ordering::Relaxed);
            let status = control.retry_submission(&id).await?;
            stats
                .apply
                .fetch_add(nanos(start.elapsed()), Ordering::Relaxed);
            completed += accept_acknowledgements(&status, &mut waiting, &mut remaining)?;
            if status.is_complete() {
                control.acknowledge_submission(&id).await?;
            } else {
                pending.push_back((id, waiting));
            }
        }
        if remaining.is_empty() {
            return Ok(completed);
        }
        tokio::task::yield_now().await;
    }
    Err(Error::Backend("batch result retry budget exhausted".into()))
}

fn accept_acknowledgements(
    status: &SubmissionStatus,
    waiting: &mut BTreeSet<String>,
    remaining: &mut BTreeMap<String, crate::worker::AssignedInput>,
) -> Result<usize> {
    let mut completed = 0;
    for acknowledgement in &status.inputs {
        if acknowledgement.state == InputAck::Pending || !waiting.remove(&acknowledgement.input_id)
        {
            continue;
        }
        match &acknowledgement.state {
            InputAck::Complete => {
                remaining.remove(&acknowledgement.input_id).ok_or_else(|| {
                    Error::Invalid("completion for unassigned worker input".into())
                })?;
                completed += 1;
            }
            InputAck::Continue { continuation } => {
                let input = remaining
                    .get_mut(&acknowledgement.input_id)
                    .ok_or_else(|| {
                        Error::Invalid("continuation for unassigned worker input".into())
                    })?;
                input.continuation = Some(continuation.clone());
            }
            InputAck::Pending => unreachable!(),
        }
    }
    Ok(completed)
}
