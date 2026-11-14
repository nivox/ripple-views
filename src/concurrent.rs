//! One owner for volatile reservations, bounded concurrent durable operations.
use crate::observations::{self, Context};
use crate::worker::{Assignment, InputAck, SubmissionStatus, WorkOffer, WorkRequest};
use crate::{
    engine::{ApplyResult, MAX_ACTIVE_TASKS, TaskResult},
    ready::{ReadyQueue, ReadyQueueOptions, ReadyQueueSnapshot},
    source_tracking::SourceTracker,
    *,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
};

#[derive(Clone, Debug)]
pub struct ConcurrentOptions {
    pub max_operations: usize,
    pub mailbox_capacity: usize,
}
impl Default for ConcurrentOptions {
    fn default() -> Self {
        Self {
            max_operations: 8,
            mailbox_capacity: 64,
        }
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct CoordinatorMetrics {
    pub owner_busy_seconds: f64,
    pub operation_seconds: f64,
    pub peak_operations: usize,
    pub operations_completed: u64,
    pub queue_wait_seconds: f64,
}
#[derive(Clone, Debug)]
pub struct TaskSnapshot {
    pub task: Task,
    pub continuation: Option<String>,
}
#[derive(Clone, Debug)]
pub struct CoordinatorSnapshot {
    pub tasks: Vec<TaskSnapshot>,
    pub batches: Vec<TaskBatch>,
    pub active_batch_ids: BTreeSet<String>,
    pub active_batch_count: usize,
    pub reserved_batch_count: usize,
    pub active_task_ids: BTreeSet<String>,
    pub completed_task_ids: BTreeSet<String>,
    pub active_task_count: usize,
    pub reserved_task_count: usize,
    pub poisoned: bool,
    pub metrics: CoordinatorMetrics,
    pub ready_queue: Option<ReadyQueueSnapshot>,
}
#[derive(Clone)]
pub struct CoordinatorHandle {
    sender: mpsc::Sender<Envelope>,
    control_sender: mpsc::Sender<Envelope>,
    ready_notifications: watch::Receiver<u64>,
}
/// Worker-facing connection. It exposes assignments and result receipts, with
/// no access to snapshots, scheduling registries or reconciliation internals.
#[derive(Clone)]
pub struct WorkerHandle {
    handle: CoordinatorHandle,
}
impl WorkerHandle {
    pub async fn request_work(&self, request: WorkRequest) -> Result<WorkOffer> {
        request.validate()?;
        let (tx, rx) = oneshot::channel();
        self.handle.send(Command::AssignWork(request, tx)).await?;
        receive(rx).await
    }
    pub async fn take_ready(&self) -> Result<Option<Assignment>> {
        Ok(self.handle.take_ready().await?.map(Assignment::fresh))
    }
    pub async fn submit_results(
        &self,
        id: &str,
        results: Vec<TaskResult>,
    ) -> Result<SubmissionStatus> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(Command::WorkerResult(id.into(), Some(results), tx))
            .await?;
        receive(rx).await
    }
    pub async fn retry_submission(&self, id: &str) -> Result<SubmissionStatus> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(Command::WorkerResult(id.into(), None, tx))
            .await?;
        receive(rx).await
    }
    pub async fn acknowledge_submission(&self, id: &str) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(Command::AcknowledgeSubmission(id.into(), tx))
            .await?;
        receive(rx).await
    }
}
pub struct ConcurrentCoordinator {
    handle: CoordinatorHandle,
    owner: JoinHandle<Result<CoordinatorMetrics>>,
}
struct Envelope {
    sent: Instant,
    command: Command,
}
enum Command {
    AssignWork(WorkRequest, oneshot::Sender<Result<WorkOffer>>),
    WorkerResult(
        String,
        Option<Vec<TaskResult>>,
        oneshot::Sender<Result<SubmissionStatus>>,
    ),
    AcknowledgeSubmission(String, oneshot::Sender<Result<()>>),
    Ingest(Change, oneshot::Sender<Result<()>>),
    Schedule(Timestamp, usize, oneshot::Sender<Result<Vec<Task>>>),
    ScheduleBatches(
        Timestamp,
        usize,
        usize,
        usize,
        oneshot::Sender<Result<Vec<TaskBatch>>>,
    ),
    Apply(Vec<TaskResult>, oneshot::Sender<Result<Vec<ApplyResult>>>),
    Reconcile(oneshot::Sender<Result<()>>),
    Idle(oneshot::Sender<Result<bool>>),
    Snapshot(oneshot::Sender<Result<CoordinatorSnapshot>>),
    ResetMetrics(oneshot::Sender<Result<()>>),
    ConfigureReady(Timestamp, ReadyQueueOptions, oneshot::Sender<Result<()>>),
    ReadyTime(Timestamp, oneshot::Sender<Result<()>>),
    TakeReady(oneshot::Sender<Result<Option<TaskBatch>>>),
    Shutdown,
}
impl CoordinatorHandle {
    pub fn worker(&self) -> WorkerHandle {
        WorkerHandle {
            handle: self.clone(),
        }
    }
    /// Opt into background ephemeral preparation. Configure only with no live
    /// tasks; direct schedule calls are disabled until this owner is closed.
    pub async fn configure_ready_queue(
        &self,
        now: Timestamp,
        options: ReadyQueueOptions,
    ) -> Result<()> {
        options.validate()?;
        let (tx, rx) = oneshot::channel();
        self.send_control(Command::ConfigureReady(now, options, tx))
            .await?;
        receive(rx).await
    }
    /// Atomic, nonblocking assignment. A cancelled reply is put back if delivery
    /// fails. Once delivery succeeds the caller owns the assignment, even if its
    /// future is subsequently cancelled; snapshots retain assigned work.
    pub async fn take_ready(&self) -> Result<Option<TaskBatch>> {
        let (tx, rx) = oneshot::channel();
        self.send_control(Command::TakeReady(tx)).await?;
        receive(rx).await
    }
    /// Caller-controlled logical eligibility time, independent of the retry timer.
    pub async fn set_ready_time(&self, now: Timestamp) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.send_control(Command::ReadyTime(now, tx)).await?;
        receive(rx).await
    }
    /// Register once, mark observed before attempting pulls, then select changes
    /// alongside worker completion to refill idle worker slots promptly.
    pub fn ready_notifications(&self) -> watch::Receiver<u64> {
        self.ready_notifications.clone()
    }
    async fn send_control(&self, command: Command) -> Result<()> {
        self.control_sender
            .send(Envelope {
                sent: Instant::now(),
                command,
            })
            .await
            .map_err(|_| Error::Backend("coordinator is closed".into()))
    }
    /// Begin a measurement interval only when prior accepted I/O has settled.
    pub async fn reset_metrics(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::ResetMetrics(tx)).await?;
        receive(rx).await
    }
    async fn send(&self, command: Command) -> Result<()> {
        self.sender
            .send(Envelope {
                sent: Instant::now(),
                command,
            })
            .await
            .map_err(|_| Error::Backend("coordinator is closed".into()))
    }
    pub async fn ingest(&self, change: Change) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Ingest(change, tx)).await?;
        receive(rx).await
    }
    pub async fn schedule(&self, now: Timestamp, limit: usize) -> Result<Vec<Task>> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Schedule(now, limit, tx)).await?;
        receive(rx).await
    }
    pub async fn schedule_batches(
        &self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
    ) -> Result<Vec<TaskBatch>> {
        crate::engine::validate_batch_limits(max_batches, max_inputs, max_bytes)?;
        let (tx, rx) = oneshot::channel();
        self.send(Command::ScheduleBatches(
            now,
            max_batches,
            max_inputs,
            max_bytes,
            tx,
        ))
        .await?;
        receive(rx).await
    }
    pub async fn apply_results(&self, results: Vec<TaskResult>) -> Result<Vec<ApplyResult>> {
        if results.len() > MAX_CAS_BATCH_ITEMS {
            return Err(Error::Invalid("result batch exceeds 256 inputs".into()));
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Apply(results, tx)).await?;
        receive(rx).await
    }
    pub async fn reconcile(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Reconcile(tx)).await?;
        receive(rx).await
    }
    /// A quiescence observation, not a barrier against future ingress. Returns
    /// false while any other accepted operation is still in progress.
    pub async fn is_idle(&self) -> Result<bool> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Idle(tx)).await?;
        receive(rx).await
    }
    pub async fn snapshot(&self) -> Result<CoordinatorSnapshot> {
        let (tx, rx) = oneshot::channel();
        self.send_control(Command::Snapshot(tx)).await?;
        receive(rx).await
    }
}
async fn receive<T>(rx: oneshot::Receiver<Result<T>>) -> Result<T> {
    rx.await.map_err(|_| {
        Error::Backend("coordinator stopped before replying; reopen required".into())
    })?
}
impl ConcurrentCoordinator {
    /// Ephemeral execution; the compatibility journal argument is unused.
    pub async fn open(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_ephemeral_with_policy(store, configuration, options, SchedulingPolicy::default())
            .await
    }
    pub async fn open_with_policy(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_ephemeral_with_policy(store, configuration, options, policy).await
    }
    pub async fn open_ephemeral(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_ephemeral_with_policy(store, configuration, options, SchedulingPolicy::default())
            .await
    }
    pub async fn open_ephemeral_with_policy(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
        options: ConcurrentOptions,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::validate_options(&options)?;
        let engine = Engine::open_ephemeral_with_policy(store, configuration, policy).await?;
        Ok(Self::start(engine, options))
    }
    pub async fn open_checkpointed(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_checkpointed_with_policy(
            store,
            journal,
            configuration,
            options,
            SchedulingPolicy::default(),
        )
        .await
    }
    pub async fn open_checkpointed_with_policy(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::validate_options(&options)?;
        let engine =
            Engine::open_checkpointed_with_policy(store, journal, configuration, policy).await?;
        Ok(Self::start(engine, options))
    }
    fn validate_options(options: &ConcurrentOptions) -> Result<()> {
        if options.max_operations == 0
            || options.max_operations > 1024
            || options.mailbox_capacity == 0
            || options.mailbox_capacity > 4096
        {
            return Err(Error::Invalid(
                "coordinator operations must be 1..=1024 and mailbox 1..=4096".into(),
            ));
        }
        Ok(())
    }
    fn start(engine: Engine, options: ConcurrentOptions) -> Self {
        let (sender, receiver) = mpsc::channel(options.mailbox_capacity);
        let (control_sender, control_receiver) = mpsc::channel(options.mailbox_capacity);
        let (ready_sender, ready_notifications) = watch::channel(0);
        let owner = tokio::spawn(run(
            engine,
            receiver,
            control_receiver,
            ready_sender,
            options,
        ));
        Self {
            handle: CoordinatorHandle {
                sender,
                control_sender,
                ready_notifications,
            },
            owner,
        }
    }
    pub fn handle(&self) -> CoordinatorHandle {
        self.handle.clone()
    }
    /// Close acceptance, finish every accepted request, then join the owner.
    pub async fn shutdown(self) -> Result<CoordinatorMetrics> {
        let _ = self.handle.send_control(Command::Shutdown).await;
        self.owner.await?
    }
}

enum Job {
    AssignWork(
        oneshot::Sender<Result<WorkOffer>>,
        Result<WorkOffer>,
        BTreeSet<String>,
    ),
    WorkerResult(
        oneshot::Sender<Result<SubmissionStatus>>,
        Result<SubmissionStatus>,
        String,
        BTreeSet<String>,
    ),
    ReadyRefill(Result<Vec<TaskBatch>>, u64, u64, u64),
    Ingest(oneshot::Sender<Result<()>>, Result<()>),
    Schedule(
        oneshot::Sender<Result<Vec<Task>>>,
        Result<Vec<Task>>,
        BTreeSet<String>,
    ),
    ScheduleBatches(
        oneshot::Sender<Result<Vec<TaskBatch>>>,
        Result<Vec<TaskBatch>>,
        BTreeSet<String>,
    ),
    Apply(
        oneshot::Sender<Result<Vec<ApplyResult>>>,
        Result<Vec<ApplyResult>>,
        BTreeSet<String>,
    ),
    Reconcile(oneshot::Sender<Result<()>>, Result<()>, BTreeSet<String>),
    Idle(oneshot::Sender<Result<bool>>, Result<bool>, u64),
}
struct Finished {
    fragment: Engine,
    job: Job,
    seconds: f64,
}
enum OwnerEvent {
    CachePopulation,
    Finished(Box<std::result::Result<Finished, tokio::task::JoinError>>),
    Command(Option<Envelope>),
    Tick,
    Sources,
}

async fn run(
    mut engine: Engine,
    mut receiver: mpsc::Receiver<Envelope>,
    mut control_receiver: mpsc::Receiver<Envelope>,
    ready_sender: watch::Sender<u64>,
    options: ConcurrentOptions,
) -> Result<CoordinatorMetrics> {
    let mut jobs = JoinSet::<Finished>::new();
    let mut busy = BTreeSet::<String>::new();
    let mut busy_submissions = BTreeSet::<String>::new();
    let mut admission_reserved = 0;
    let mut admission_batches_reserved = 0;
    let mut admitting = false;
    let mut metrics = CoordinatorMetrics::default();
    let mut stopping = false;
    let mut generation = 0_u64;
    let mut ready_queue: Option<ReadyQueue> = None;
    let source_tracker = Arc::new(SourceTracker::default());
    loop {
        if stopping && receiver.is_empty() && control_receiver.is_empty() && jobs.is_empty() {
            break;
        }
        let refill_due = ready_queue
            .as_ref()
            .filter(|queue| {
                !stopping
                    && queue.requested
                    && queue.stats.last_error.is_none()
                    && !admitting
                    && jobs.len() < options.max_operations
                    && engine.active_task_count() < MAX_ACTIVE_TASKS
                    && queue.refill_limit() > 0
            })
            .map(|queue| queue.next_refill);
        let cache_notifications = engine.discovery_cache_notifications();
        let event = tokio::select! {
            finished=jobs.join_next(), if !jobs.is_empty() => OwnerEvent::Finished(Box::new(finished.expect("nonempty jobs"))),
            envelope=receiver.recv(), if jobs.len()<options.max_operations && (!stopping || !receiver.is_empty()) => OwnerEvent::Command(envelope),
            envelope=control_receiver.recv(), if !stopping || !control_receiver.is_empty() => OwnerEvent::Command(envelope),
            _=async { tokio::time::sleep_until(refill_due.expect("guarded deadline")).await }, if refill_due.is_some() => OwnerEvent::Tick,
            _=source_tracker.changed.notified(), if ready_queue.is_some() => OwnerEvent::Sources,
            _=async { cache_notifications.as_ref().expect("guarded cache").notified().await }, if cache_notifications.is_some() => OwnerEvent::CachePopulation,
        };
        let owner_started = Instant::now();
        match event {
            OwnerEvent::CachePopulation => {
                if let Some(queue) = &mut ready_queue {
                    queue.wake("wake_cache_population");
                }
            }
            OwnerEvent::Tick => {}
            OwnerEvent::Sources => {
                ready_sender.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
            }
            OwnerEvent::Finished(finished) => {
                match *finished {
                    Err(_) => {
                        engine.fence.store(true, Ordering::SeqCst);
                        ready_sender.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
                    }
                    Ok(Finished {
                        mut fragment,
                        job,
                        seconds,
                    }) => {
                        metrics.operation_seconds += seconds;
                        metrics.operations_completed += 1;
                        if fragment.poisoned {
                            engine.fence.store(true, Ordering::SeqCst);
                        }
                        match job {
                            Job::AssignWork(tx, result, previous_ids) => {
                                for (id, execution) in fragment.executions {
                                    if !previous_ids.contains(&id) {
                                        engine.executions.insert(id, execution);
                                    }
                                }
                                engine.discovery_cursor = fragment.discovery_cursor;
                                engine.scheduler = fragment.scheduler;
                                admitting = false;
                                admission_reserved = 0;
                                admission_batches_reserved = 0;
                                match result.and_then(|offer| engine.ready().map(|()| offer)) {
                                    Ok(offer) => {
                                        let ids: Vec<_> = offer
                                            .assignments
                                            .iter()
                                            .flat_map(|a| {
                                                a.inputs.iter().map(|i| i.task.id.clone())
                                            })
                                            .collect();
                                        if tx.send(Ok(offer)).is_ok() {
                                            engine.worker_claims.extend(ids);
                                        }
                                    }
                                    Err(error) => {
                                        let _ = tx.send(Err(error));
                                    }
                                }
                            }
                            Job::WorkerResult(tx, result, id, ids) => {
                                merge(&mut engine, &mut fragment, &ids);
                                busy.retain(|id| !ids.contains(id));
                                busy_submissions.remove(&id);
                                if let Some(submission) = fragment.worker_submissions.remove(&id) {
                                    engine.worker_submissions.insert(id, submission);
                                }
                                if let Some(queue) = &mut ready_queue {
                                    queue.wake("wake_result_settlement");
                                }
                                let _ = tx.send(result.and_then(|r| engine.ready().map(|()| r)));
                            }
                            Job::ReadyRefill(result, observed_wake, refill_id, started_ns) => {
                                engine.discovery_cursor = fragment.discovery_cursor;
                                engine.scheduler = fragment.scheduler;
                                admitting = false;
                                admission_reserved = 0;
                                admission_batches_reserved = 0;
                                let queue = ready_queue.as_mut().expect("configured refill");
                                let prepared_before = queue.stats.prepared_inputs;
                                let tasks_before = queue.stats.prepared_tasks;
                                let stale_before = queue.stats.discarded_preparation_inputs;
                                queue.stats.refill_seconds += seconds;
                                let mut progress = false;
                                match result {
                                    Ok(batches) => {
                                        for mut batch in batches {
                                            let sources = source_tracker.lock();
                                            let before = batch.inputs.len();
                                            batch.inputs.retain(|input| {
                                                !fragment.source_watches[&input.entity]
                                                    .stale(&sources)
                                            });
                                            queue.stats.discarded_preparation_inputs +=
                                                (before - batch.inputs.len()) as u64;
                                            // A concurrent update already supplied fresh demand;
                                            // don't lose its wake behind the sparse retry delay.
                                            progress |= before != batch.inputs.len();
                                            if batch.inputs.is_empty() {
                                                continue;
                                            }
                                            let watches = batch
                                                .inputs
                                                .iter()
                                                .map(|input| {
                                                    (
                                                        input.entity.clone(),
                                                        fragment.source_watches[&input.entity]
                                                            .clone(),
                                                    )
                                                })
                                                .collect();
                                            drop(sources);
                                            let ids: Vec<_> = batch
                                                .inputs
                                                .iter()
                                                .map(|input| input.id.clone())
                                                .collect();
                                            if let Err(error) = queue.push(batch, watches) {
                                                queue.stats.last_error = Some(error.to_string());
                                                break;
                                            }
                                            for id in ids {
                                                if let Some(execution) =
                                                    fragment.executions.remove(&id)
                                                {
                                                    engine.executions.insert(id, execution);
                                                }
                                            }
                                            progress = true;
                                        }
                                    }
                                    Err(error) => queue.stats.last_error = Some(error.to_string()),
                                }
                                queue.requested = queue.batches.len() < queue.options.target;
                                queue.next_refill = tokio::time::Instant::now()
                                    + if progress || observed_wake != queue.wake_generation {
                                        std::time::Duration::ZERO
                                    } else {
                                        queue.options.retry_interval
                                    };
                                if let Some(o) = observations::active() {
                                    let installed = queue.stats.prepared_inputs - prepared_before;
                                    let report = fragment.admission_observation.as_ref();
                                    let rows: u64 = report.map_or(0, |r| {
                                        r.scans.iter().filter_map(|s| s["rows"].as_u64()).sum()
                                    });
                                    o.count("refills_completed", 1);
                                    let elapsed_ns = o.now() - started_ns;
                                    let work_ns = (seconds * 1e9) as u64;
                                    let outcome = if installed > 0 {
                                        "productive"
                                    } else if rows == 0 {
                                        "empty"
                                    } else {
                                        "filtered"
                                    };
                                    o.count("refill_elapsed_ns", elapsed_ns);
                                    o.count("refill_work_ns", work_ns);
                                    o.count(
                                        match outcome {
                                            "productive" => "productive_refill_elapsed_ns",
                                            "empty" => "empty_refill_elapsed_ns",
                                            _ => "filtered_refill_elapsed_ns",
                                        },
                                        elapsed_ns,
                                    );
                                    o.count(
                                        match outcome {
                                            "productive" => "productive_refill_work_ns",
                                            "empty" => "empty_refill_work_ns",
                                            _ => "filtered_refill_work_ns",
                                        },
                                        work_ns,
                                    );
                                    let scan_ns: u64 = report.map_or(0, |r| {
                                        r.scans
                                            .iter()
                                            .map(|s| {
                                                s["end_ns"].as_u64().unwrap()
                                                    - s["start_ns"].as_u64().unwrap()
                                            })
                                            .sum()
                                    });
                                    o.count(
                                        match outcome {
                                            "productive" => "productive_refill_scan_ns",
                                            "empty" => "empty_refill_scan_ns",
                                            _ => "filtered_refill_scan_ns",
                                        },
                                        scan_ns,
                                    );
                                    if let Some(report) = report {
                                        for scan in &report.scans {
                                            o.count(
                                                if scan["rows"].as_u64().unwrap_or(0) == 0 {
                                                    "admission_scans_empty"
                                                } else if installed > 0 {
                                                    "admission_scans_productive"
                                                } else {
                                                    "admission_scans_filtered"
                                                },
                                                1,
                                            );
                                        }
                                    }
                                    o.count(
                                        if installed > 0 {
                                            "refills_productive"
                                        } else if rows == 0 {
                                            "refills_empty"
                                        } else {
                                            "refills_filtered"
                                        },
                                        1,
                                    );
                                    o.count("installed_inputs", installed);
                                    o.count(
                                        "installed_tasks",
                                        queue.stats.prepared_tasks - tasks_before,
                                    );
                                    o.count(
                                        "stale_install_discards",
                                        queue.stats.discarded_preparation_inputs - stale_before,
                                    );
                                    o.span("refill_ns", o.now() - started_ns);
                                    if progress {
                                        o.count("productive_continuations", 1);
                                        queue.wake_reasons.insert("productive_continuation");
                                    }
                                    if installed == 0 && progress {
                                        o.count("refills_stale_progress", 1);
                                    }
                                    if observed_wake != queue.wake_generation {
                                        o.count("wake_during_refill", 1);
                                    }
                                    if !progress && observed_wake == queue.wake_generation {
                                        queue.wake_reasons.insert("sparse_retry");
                                    }
                                    queue.requested_ns = o.now();
                                    o.event("refill_complete",o.sampled(refill_id)||o.now()-started_ns>=200_000_000,||serde_json::json!({
                                        "refill":refill_id,"start_ns":started_ns,"end_ns":o.now(),"wake_start":observed_wake,
                                        "wake_end":queue.wake_generation,"installed_inputs":installed,"installed_tasks":queue.stats.prepared_tasks-tasks_before,
                                        "stale_discards":queue.stats.discarded_preparation_inputs-stale_before,"report":report,
                                        "ready_tasks":queue.batches.len(),"ready_bytes":queue.bytes,"active_inputs":engine.active_task_count(),
                                        "requested_again":queue.requested,"failed":queue.stats.last_error}));
                                }
                                ready_sender.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
                            }
                            Job::Ingest(tx, result) => {
                                if let Some(queue) = &mut ready_queue {
                                    queue.wake("wake_ingestion_completion");
                                }
                                let _ = tx.send(result.and_then(|()| engine.ready()));
                            }
                            Job::Schedule(tx, result, previous_ids) => {
                                // Discovery was exclusive; old slots were only a
                                // read-only exclusion snapshot. Never reinstall them.
                                if let Ok(tasks) = &result {
                                    for task in tasks {
                                        if let Some(execution) =
                                            fragment.executions.remove(&task.id)
                                        {
                                            engine.executions.insert(task.id.clone(), execution);
                                        }
                                    }
                                } else if fragment.poisoned {
                                    // Successful earlier journal chunks must remain
                                    // reserved even when a later chunk failed.
                                    for (id, execution) in fragment.executions {
                                        if !previous_ids.contains(&id) {
                                            engine.executions.insert(id, execution);
                                        }
                                    }
                                }
                                engine.discovery_cursor = fragment.discovery_cursor;
                                engine.scheduler = fragment.scheduler;
                                admission_reserved = 0;
                                admission_batches_reserved = 0;
                                admitting = false;
                                let _ = tx
                                    .send(result.and_then(|tasks| engine.ready().map(|()| tasks)));
                            }
                            Job::ScheduleBatches(tx, result, previous_ids) => {
                                if let Ok(batches) = &result {
                                    for task in batches.iter().flat_map(|batch| &batch.inputs) {
                                        if let Some(execution) =
                                            fragment.executions.remove(&task.id)
                                        {
                                            engine.executions.insert(task.id.clone(), execution);
                                        }
                                    }
                                } else if fragment.poisoned {
                                    for (id, execution) in fragment.executions {
                                        if !previous_ids.contains(&id) {
                                            engine.executions.insert(id, execution);
                                        }
                                    }
                                }
                                engine.discovery_cursor = fragment.discovery_cursor;
                                engine.scheduler = fragment.scheduler;
                                admission_reserved = 0;
                                admission_batches_reserved = 0;
                                admitting = false;
                                let _ = tx.send(
                                    result.and_then(|batches| engine.ready().map(|()| batches)),
                                );
                            }
                            Job::Apply(tx, result, ids) => {
                                merge(&mut engine, &mut fragment, &ids);
                                busy.retain(|id| !ids.contains(id));
                                if !ids.is_empty()
                                    && let Some(queue) = &mut ready_queue
                                {
                                    queue.wake("wake_result_settlement");
                                }
                                let _ = tx
                                    .send(result.and_then(|value| engine.ready().map(|()| value)));
                            }
                            Job::Reconcile(tx, result, ids) => {
                                merge(&mut engine, &mut fragment, &ids);
                                busy.retain(|id| !ids.contains(id));
                                if !ids.is_empty()
                                    && let Some(queue) = &mut ready_queue
                                {
                                    queue.wake("wake_reconciliation");
                                }
                                let _ = tx.send(result.and_then(|()| engine.ready()));
                            }
                            Job::Idle(tx, result, observed_generation) => {
                                let quiet = observed_generation == generation
                                    && jobs.is_empty()
                                    && receiver.is_empty()
                                    && control_receiver.is_empty()
                                    && engine.executions.is_empty()
                                    && !admitting;
                                let _ = tx.send(
                                    result.and_then(|idle| engine.ready().map(|()| idle && quiet)),
                                );
                            }
                        }
                    }
                }
            }
            OwnerEvent::Command(envelope) => {
                let Some(Envelope { sent, command }) = envelope else {
                    stopping = true;
                    receiver.close();
                    control_receiver.close();
                    continue;
                };
                metrics.queue_wait_seconds += sent.elapsed().as_secs_f64();
                match command {
                    Command::AssignWork(request, tx) => {
                        let validation =
                            engine
                                .ready()
                                .and_then(|()| request.validate())
                                .and_then(|()| {
                                    if ready_queue.is_some() {
                                        Err(Error::Invalid(
                                            "use worker take_ready while ready queue is configured"
                                                .into(),
                                        ))
                                    } else {
                                        Ok(())
                                    }
                                });
                        if let Err(error) = validation {
                            let _ = tx.send(Err(error));
                        } else if admitting || request.limit() == 0 {
                            let _ = tx.send(Ok(WorkOffer::default()));
                        } else {
                            admitting = true;
                            admission_reserved = request
                                .reservation()
                                .min(MAX_ACTIVE_TASKS - engine.active_task_count());
                            admission_batches_reserved = request.limit();
                            generation = generation.wrapping_add(1);
                            let previous_ids = engine.executions.keys().cloned().collect();
                            let mut fragment = engine.fragment(engine.executions.clone());
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment.dispatch_work(request).await;
                                Finished {
                                    fragment,
                                    job: Job::AssignWork(tx, result, previous_ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::AcknowledgeSubmission(id, tx) => {
                        let result = if busy_submissions.contains(&id) {
                            Err(Error::WorkerBusy)
                        } else {
                            engine.acknowledge_submission(&id)
                        };
                        let _ = tx.send(result);
                    }
                    Command::WorkerResult(id, results, tx) => {
                        let validation = engine.ready().and_then(|()| {
                            if busy_submissions.contains(&id) {
                                return Err(Error::WorkerBusy);
                            }
                            if let Some(results) = &results {
                                if results.iter().any(|r| busy.contains(r.id())) {
                                    return Err(Error::WorkerBusy);
                                }
                                engine.register_submission(&id, results)?;
                            }
                            let submission =
                                engine.worker_submissions.get(&id).ok_or_else(|| {
                                    Error::Invalid("unknown worker submission".into())
                                })?;
                            if submission.results.iter().zip(&submission.states).any(
                                |(r, state)| *state == InputAck::Pending && busy.contains(r.id()),
                            ) {
                                return Err(Error::WorkerBusy);
                            }
                            Ok(())
                        });
                        if let Err(error) = validation {
                            let _ = tx.send(Err(error));
                        } else {
                            let submission = engine.worker_submissions[&id].clone();
                            let ids: BTreeSet<_> = submission
                                .results
                                .iter()
                                .zip(&submission.states)
                                .filter(|(_, s)| **s == InputAck::Pending)
                                .filter(|(r, _)| engine.executions.contains_key(r.id()))
                                .map(|(r, _)| r.id().to_string())
                                .collect();
                            busy.extend(ids.iter().cloned());
                            busy_submissions.insert(id.clone());
                            generation = generation.wrapping_add(1);
                            let mut fragment = engine.fragment(
                                ids.iter()
                                    .map(|id| (id.clone(), engine.executions[id].clone()))
                                    .collect(),
                            );
                            fragment.worker_submissions.insert(id.clone(), submission);
                            let scope = engine.source_tracker.as_ref().map(|tracker| {
                                tracker.begin(
                                    engine.worker_submissions[&id].results.iter().flat_map(|r| {
                                        match r {
                                            TaskResult::Resolution { page, .. } => page
                                                .targets
                                                .iter()
                                                .map(|t| t.entity.clone())
                                                .collect::<Vec<_>>(),
                                            TaskResult::Refresh { .. } => Vec::new(),
                                        }
                                    }),
                                )
                            });
                            jobs.spawn(async move {
                                let _scope = scope;
                                let start = Instant::now();
                                let operation = observations::next_id();
                                let sampled=observations::active().is_some_and(|o|fragment.executions.values().any(|e|o.entity_sampled(&e.task.entity)));
                                let paths:Vec<_>=if sampled {fragment.executions.values().map(|e|e.task.clone()).collect()}else{Vec::new()};
                                let started_ns=observations::active().map_or(0,|o|o.now());
                                let result = observations::scope(
                                    Context {
                                        operation,
                                        ..Default::default()
                                    },
                                    fragment.retry_worker_submission(&id),
                                )
                                .await;
                                if let Some(o)=observations::active(){o.event("result_application",sampled,||serde_json::json!({
                                    "operation":operation,"submission":id,"inputs":paths,"start_ns":started_ns,"end_ns":o.now(),"failed":result.is_err()}));}
                                Finished {
                                    fragment,
                                    job: Job::WorkerResult(tx, result, id, ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::ConfigureReady(now, queue_options, tx) => {
                        let validation = engine.ready().and_then(|()| queue_options.validate()).and_then(|()| {
                            if engine.execution_mode() != ExecutionMode::Ephemeral || admitting || !engine.executions.is_empty() || !jobs.is_empty() {
                                Err(Error::Invalid("configure ready queue requires ephemeral mode with no live tasks/admission/I/O".into()))
                            } else { Ok(()) }
                        }).and_then(|()| engine.configure_discovery_cache(queue_options.discovery_cache.clone()));
                        if validation.is_ok() {
                            engine.source_tracker = Some(source_tracker.clone());
                            ready_queue = Some(ReadyQueue::new(queue_options, now));
                            generation = generation.wrapping_add(1);
                        }
                        let _ = tx.send(validation);
                    }
                    Command::ReadyTime(now, tx) => {
                        let result = engine.ready().and_then(|()| {
                            let queue = ready_queue.as_mut().ok_or_else(|| {
                                Error::Invalid("ready queue is not configured".into())
                            })?;
                            if now < queue.now {
                                return Err(Error::Invalid(
                                    "ready queue logical time cannot move backward".into(),
                                ));
                            }
                            queue.now = now;
                            queue.wake("wake_logical_time");
                            Ok(())
                        });
                        let _ = tx.send(result);
                    }
                    Command::TakeReady(tx) => {
                        if tx.is_closed() {
                            continue;
                        }
                        if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else if let Some(queue) = &mut ready_queue {
                            let sources = source_tracker.lock();
                            let (removed, retired) = queue.invalidate(&sources);
                            for id in removed {
                                engine.executions.remove(&id);
                            }
                            let mut claimed = None;
                            if let Some(error) = &queue.stats.last_error {
                                let _ = tx.send(Err(Error::Backend(format!(
                                    "ready refill failed: {error}"
                                ))));
                            } else if let Some(mut entry) = queue.pop(&sources) {
                                let count = entry.batch.inputs.len();
                                let batch = std::mem::replace(
                                    &mut entry.batch,
                                    TaskBatch {
                                        id: String::new(),
                                        inputs: Vec::new(),
                                    },
                                );
                                if let Some(o) = observations::active() {
                                    for input in &batch.inputs {
                                        o.task("claim", input);
                                    }
                                }
                                let assigned_ids: Vec<_> =
                                    batch.inputs.iter().map(|i| i.id.clone()).collect();
                                match tx.send(Ok(Some(batch))) {
                                    Ok(()) => {
                                        engine.worker_claims.extend(assigned_ids);
                                        queue.stats.claimed_tasks += 1;
                                        queue.stats.claimed_inputs += count as u64;
                                        if queue.batches.len() == queue.options.low_watermark()
                                            && let Some(o) = observations::active()
                                        {
                                            o.count("watermark_crossings", 1);
                                            queue.wake_reasons.insert("watermark_crossing");
                                        }
                                        generation = generation.wrapping_add(1);
                                        queue.wake("wake_pull");
                                        claimed = Some(entry);
                                    }
                                    Err(Ok(Some(batch))) => {
                                        entry.batch = batch;
                                        queue.restore_position(entry);
                                    }
                                    _ => unreachable!("sent a prepared batch"),
                                }
                            } else {
                                queue.stats.empty_pulls += 1;
                                let _ = tx.send(Ok(None));
                            }
                            drop(sources);
                            drop(retired);
                            drop(claimed);
                        } else {
                            let _ = tx
                                .send(Err(Error::Invalid("ready queue is not configured".into())));
                        }
                    }
                    Command::ResetMetrics(tx) => {
                        if jobs.is_empty() {
                            metrics = CoordinatorMetrics::default();
                            let _ = tx.send(Ok(()));
                        } else {
                            let _ = tx.send(Err(Error::Invalid(
                                "cannot reset metrics while operations are active".into(),
                            )));
                        }
                    }
                    Command::Shutdown => {
                        stopping = true;
                        receiver.close();
                        control_receiver.close();
                        ready_sender.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
                    }
                    Command::Snapshot(tx) => {
                        let poisoned = engine.ready().is_err();
                        let tasks = if poisoned {
                            Vec::new()
                        } else {
                            engine
                                .executions
                                .iter()
                                .filter(|(id, e)| {
                                    e.outcome.is_none()
                                        && !busy.contains(*id)
                                        && ready_queue
                                            .as_ref()
                                            .is_none_or(|queue| !queue.contains_input(id))
                                })
                                .map(|(_, e)| TaskSnapshot {
                                    task: e.task.clone(),
                                    continuation: e.continuation.clone(),
                                })
                                .collect()
                        };
                        let mut busy_batches: BTreeSet<_> = busy
                            .iter()
                            .filter_map(|id| {
                                engine
                                    .executions
                                    .get(id)
                                    .map(|execution| execution.batch_id.clone())
                            })
                            .collect();
                        if let Some(queue) = &ready_queue {
                            busy_batches.extend(queue.batch_ids.iter().cloned());
                        }
                        let batches = engine.batches_excluding(&busy_batches);
                        let _ = tx.send(Ok(CoordinatorSnapshot {
                            tasks,
                            batches,
                            active_batch_ids: engine.active_batch_ids(),
                            active_batch_count: engine.active_batch_count(),
                            reserved_batch_count: admission_batches_reserved,
                            active_task_ids: engine.executions.keys().cloned().collect(),
                            completed_task_ids: engine
                                .executions
                                .iter()
                                .filter(|(_, e)| e.outcome.is_some())
                                .map(|(id, _)| id.clone())
                                .collect(),
                            active_task_count: engine.executions.len(),
                            reserved_task_count: admission_reserved,
                            poisoned,
                            metrics: metrics.clone(),
                            ready_queue: ready_queue.as_ref().map(|queue| {
                                let mut snapshot = queue.snapshot(admitting);
                                snapshot.discovery_cache = engine.discovery_cache_snapshot();
                                snapshot
                            }),
                        }));
                    }
                    Command::Ingest(change, tx) => {
                        if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else {
                            generation = generation.wrapping_add(1);
                            let mut fragment = engine.fragment(BTreeMap::new());
                            let scope = engine
                                .source_tracker
                                .as_ref()
                                .map(|tracker| tracker.begin([change.entity.clone()]));
                            jobs.spawn(async move {
                                let _scope = scope;
                                let start = Instant::now();
                                let operation = observations::next_id();
                                let entity = change.entity.clone();
                                let stamp = change.changed_at;
                                let started_ns = observations::active().map_or(0,|o|o.now());
                                let result = observations::scope(Context{operation,..Default::default()},fragment.ingest(change)).await;
                                if let Some(o) = observations::active() { o.event("ingestion",o.entity_sampled(&entity),||serde_json::json!({
                                    "operation":operation,"entity":entity,"logical_time":stamp,"start_ns":started_ns,"end_ns":o.now(),"failed":result.is_err()})); }
                                Finished {
                                    fragment,
                                    job: Job::Ingest(tx, result),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::Schedule(now, limit, tx) => {
                        if ready_queue.is_some() {
                            let _ = tx.send(Err(Error::Invalid(
                                "use take_ready while ready queue is configured".into(),
                            )));
                        } else if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else if admitting || limit == 0 {
                            let _ = tx.send(Ok(Vec::new()));
                        } else {
                            let limit =
                                limit.min(MAX_ACTIVE_TASKS.saturating_sub(engine.executions.len()));
                            admitting = true;
                            admission_reserved = limit;
                            admission_batches_reserved = limit;
                            generation = generation.wrapping_add(1);
                            let previous_ids = engine.executions.keys().cloned().collect();
                            let mut fragment = engine.fragment(engine.executions.clone());
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment.discover_and_admit(now, limit).await;
                                Finished {
                                    fragment,
                                    job: Job::Schedule(tx, result, previous_ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::ScheduleBatches(now, max_batches, max_inputs, max_bytes, tx) => {
                        let validation = engine.ready().and_then(|()| {
                            crate::engine::validate_batch_limits(max_batches, max_inputs, max_bytes)
                        });
                        if ready_queue.is_some() {
                            let _ = tx.send(Err(Error::Invalid(
                                "use take_ready while ready queue is configured".into(),
                            )));
                        } else if let Err(error) = validation {
                            let _ = tx.send(Err(error));
                        } else if admitting || max_batches == 0 {
                            let _ = tx.send(Ok(Vec::new()));
                        } else {
                            admission_reserved = max_batches
                                .saturating_mul(max_inputs)
                                .min(MAX_ACTIVE_TASKS.saturating_sub(engine.executions.len()));
                            admission_batches_reserved = max_batches;
                            admitting = true;
                            generation = generation.wrapping_add(1);
                            let previous_ids = engine.executions.keys().cloned().collect();
                            let mut fragment = engine.fragment(engine.executions.clone());
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment
                                    .discover_and_admit_batches(
                                        now,
                                        max_batches,
                                        max_inputs,
                                        max_bytes,
                                    )
                                    .await;
                                Finished {
                                    fragment,
                                    job: Job::ScheduleBatches(tx, result, previous_ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::Apply(results, tx) => {
                        let ids: BTreeSet<_> = results.iter().map(|r| r.id().to_owned()).collect();
                        let validation = engine.ready().and_then(|()| {
                            if ids.len() != results.len()
                                || ids.iter().any(|id| {
                                    busy.contains(id)
                                        || !engine.executions.contains_key(id)
                                        || ready_queue
                                            .as_ref()
                                            .is_some_and(|queue| queue.contains_input(id))
                                })
                            {
                                Err(Error::Invalid(
                                    "duplicate, busy, unknown or settled task result".into(),
                                ))
                            } else {
                                Ok(())
                            }
                        });
                        if let Err(error) = validation {
                            let _ = tx.send(Err(error));
                        } else {
                            busy.extend(ids.iter().cloned());
                            generation = generation.wrapping_add(1);
                            let mut fragment = engine.fragment(
                                ids.iter()
                                    .map(|id| (id.clone(), engine.executions[id].clone()))
                                    .collect(),
                            );
                            let scope = engine.source_tracker.as_ref().map(|tracker| {
                                tracker.begin(results.iter().flat_map(|result| {
                                    match result {
                                        TaskResult::Resolution { page, .. } => page
                                            .targets
                                            .iter()
                                            .map(|target| target.entity.clone())
                                            .collect::<Vec<_>>(),
                                        TaskResult::Refresh { .. } => Vec::new(),
                                    }
                                }))
                            });
                            jobs.spawn(async move {
                                let _scope = scope;
                                let start = Instant::now();
                                let operation = observations::next_id();
                                let sampled = observations::active().is_some_and(|o|fragment.executions.values().any(|e|o.entity_sampled(&e.task.entity)));
                                let paths: Vec<_> = if sampled { fragment.executions.values().map(|e|e.task.clone()).collect() } else {Vec::new()};
                                let started_ns=observations::active().map_or(0,|o|o.now());
                                let result = observations::scope(Context{operation,..Default::default()},fragment.apply_results(&results)).await;
                                if let Some(o) = observations::active() { o.event("result_application",sampled,||serde_json::json!({
                                    "operation":operation,"inputs":paths,"start_ns":started_ns,"end_ns":o.now(),"failed":result.is_err()})); }
                                Finished {
                                    fragment,
                                    job: Job::Apply(tx, result, ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::Reconcile(tx) => {
                        if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else {
                            let ids: BTreeSet<_> = engine
                                .executions
                                .iter()
                                .filter(|(id, e)| e.outcome.is_some() && !busy.contains(*id))
                                .map(|(id, _)| id.clone())
                                .collect();
                            busy.extend(ids.iter().cloned());
                            generation = generation.wrapping_add(1);
                            let mut fragment = engine.fragment(
                                ids.iter()
                                    .map(|id| (id.clone(), engine.executions[id].clone()))
                                    .collect(),
                            );
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment.reconcile().await;
                                Finished {
                                    fragment,
                                    job: Job::Reconcile(tx, result, ids),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::Idle(tx) => {
                        if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else if !jobs.is_empty() || !engine.executions.is_empty() {
                            let _ = tx.send(Ok(false));
                        } else {
                            let fragment = engine.fragment(BTreeMap::new());
                            let observed_generation = generation;
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result =
                                    fragment.pending_exists().await.map(|pending| !pending);
                                Finished {
                                    fragment,
                                    job: Job::Idle(tx, result, observed_generation),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                }
                metrics.peak_operations = metrics.peak_operations.max(jobs.len());
            }
        }
        if let Some(queue) = &mut ready_queue {
            let sources = source_tracker.lock();
            let (removed, retired) = queue.invalidate(&sources);
            drop(sources);
            if !removed.is_empty() {
                for id in removed {
                    engine.executions.remove(&id);
                }
                generation = generation.wrapping_add(1);
                ready_sender.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
            }
            drop(retired);
        }
        if let Some(queue) = &mut ready_queue
            && !stopping
            && queue.requested
            && queue.stats.last_error.is_none()
            && !admitting
            && jobs.len() < options.max_operations
            && engine.active_task_count() < MAX_ACTIVE_TASKS
            && queue.refill_limit() > 0
            && queue.next_refill <= tokio::time::Instant::now()
        {
            let max_batches = queue.refill_limit();
            let max_inputs = queue.options.max_inputs_per_task;
            let max_bytes = queue.options.max_task_bytes;
            let total_bytes = queue.options.max_ready_bytes - queue.bytes;
            let now = queue.now;
            let observed_wake = queue.wake_generation;
            let refill_id = observations::next_id();
            let started_ns = observations::active().map_or(0, |o| o.now());
            if let Some(o) = observations::active() {
                o.count("refills_started", 1);
                if queue.wake_reasons.contains("sparse_retry") {
                    o.count("refills_with_sparse_retry", 1);
                }
                if queue.wake_reasons.contains("productive_continuation") {
                    o.count("refills_with_continuation", 1);
                }
                o.event("refill_start",o.sampled(refill_id),||serde_json::json!({"refill":refill_id,
                    "requested_ns":queue.requested_ns,"start_ns":started_ns,"wake_generation":observed_wake,
                    "reasons":queue.wake_reasons,"ready_tasks":queue.batches.len(),"ready_bytes":queue.bytes,
                    "active_inputs":engine.active_task_count(),"operation_slots_used":jobs.len(),"operation_limit":options.max_operations,
                    "max_batches":max_batches,"input_cap":max_inputs,"task_bytes":max_bytes,"remaining_ready_bytes":total_bytes}));
                queue.wake_reasons.clear();
            }
            admitting = true;
            admission_batches_reserved = max_batches;
            admission_reserved = max_batches
                .saturating_mul(max_inputs)
                .min(MAX_ACTIVE_TASKS - engine.active_task_count());
            queue.stats.refill_calls += 1;
            generation = generation.wrapping_add(1);
            let mut fragment = engine.fragment(engine.executions.clone());
            jobs.spawn(async move {
                let start = Instant::now();
                let result = observations::scope(
                    Context {
                        refill: refill_id,
                        ..Default::default()
                    },
                    fragment.discover_and_admit_batches_budget(
                        now,
                        max_batches,
                        max_inputs,
                        max_bytes,
                        total_bytes,
                    ),
                )
                .await;
                Finished {
                    fragment,
                    job: Job::ReadyRefill(result, observed_wake, refill_id, started_ns),
                    seconds: start.elapsed().as_secs_f64(),
                }
            });
        }
        metrics.peak_operations = metrics.peak_operations.max(jobs.len());
        metrics.owner_busy_seconds += owner_started.elapsed().as_secs_f64();
    }
    engine.ready()?;
    Ok(metrics)
}
fn merge(engine: &mut Engine, fragment: &mut Engine, ids: &BTreeSet<String>) {
    for id in ids {
        engine.executions.remove(id);
        if let Some(execution) = fragment.executions.remove(id) {
            engine.executions.insert(id.clone(), execution);
        }
    }
    engine.prune_worker_claims();
}

#[cfg(test)]
mod ready_tests {
    use super::*;
    use crate::{
        ready::ReadyQueueOptions,
        scenario::{commerce_configuration, commerce_entity},
        storage::SqliteStore,
    };

    #[tokio::test]
    async fn cancelled_pull_reply_does_not_remove_a_prepared_assignment() {
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let owner = ConcurrentCoordinator::open_ephemeral(
            store,
            commerce_configuration(),
            ConcurrentOptions::default(),
        )
        .await
        .unwrap();
        let handle = owner.handle();
        handle
            .ingest(Change {
                entity: commerce_entity("Product", "one"),
                changed_at: 10,
                metadata: Metadata::new(),
            })
            .await
            .unwrap();
        handle
            .configure_ready_queue(100, ReadyQueueOptions::default())
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if handle
                    .snapshot()
                    .await
                    .unwrap()
                    .ready_queue
                    .unwrap()
                    .ready_tasks
                    == 1
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Enqueue a cancelled pull deterministically, rather than racing an abort
        // against reply delivery. The owner still accepts the control request.
        let (tx, rx) = oneshot::channel();
        drop(rx);
        handle.send_control(Command::TakeReady(tx)).await.unwrap();
        assert_eq!(
            handle
                .snapshot()
                .await
                .unwrap()
                .ready_queue
                .unwrap()
                .ready_tasks,
            1
        );
        assert!(handle.take_ready().await.unwrap().is_some());
        assert!(handle.take_ready().await.unwrap().is_none());
        owner.shutdown().await.unwrap();
    }
}
