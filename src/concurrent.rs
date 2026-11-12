//! One owner for volatile reservations, bounded concurrent durable operations.
use crate::{
    engine::{ApplyResult, MAX_ACTIVE_TASKS, TaskResult},
    *,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use tokio::{
    sync::{mpsc, oneshot},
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
}
#[derive(Clone)]
pub struct CoordinatorHandle {
    sender: mpsc::Sender<Envelope>,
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
    Shutdown,
}
impl CoordinatorHandle {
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
        self.send(Command::Snapshot(tx)).await?;
        receive(rx).await
    }
}
async fn receive<T>(rx: oneshot::Receiver<Result<T>>) -> Result<T> {
    rx.await.map_err(|_| {
        Error::Backend("coordinator stopped before replying; reopen required".into())
    })?
}
impl ConcurrentCoordinator {
    pub async fn open(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_with_policy(
            store,
            journal,
            configuration,
            options,
            SchedulingPolicy::default(),
        )
        .await
    }
    pub async fn open_with_policy(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        options: ConcurrentOptions,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        if options.max_operations == 0
            || options.max_operations > 1024
            || options.mailbox_capacity == 0
            || options.mailbox_capacity > 4096
        {
            return Err(Error::Invalid(
                "coordinator operations must be 1..=1024 and mailbox 1..=4096".into(),
            ));
        }
        let engine = Engine::open_with_policy(store, journal, configuration, policy).await?;
        let (sender, receiver) = mpsc::channel(options.mailbox_capacity);
        let owner = tokio::spawn(run(engine, receiver, options));
        Ok(Self {
            handle: CoordinatorHandle { sender },
            owner,
        })
    }
    pub fn handle(&self) -> CoordinatorHandle {
        self.handle.clone()
    }
    /// Close acceptance, finish every accepted request, then join the owner.
    pub async fn shutdown(self) -> Result<CoordinatorMetrics> {
        let _ = self.handle.send(Command::Shutdown).await;
        self.owner.await?
    }
}

enum Job {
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
    Finished(Box<std::result::Result<Finished, tokio::task::JoinError>>),
    Command(Option<Envelope>),
}

async fn run(
    mut engine: Engine,
    mut receiver: mpsc::Receiver<Envelope>,
    options: ConcurrentOptions,
) -> Result<CoordinatorMetrics> {
    let mut jobs = JoinSet::<Finished>::new();
    let mut busy = BTreeSet::<String>::new();
    let mut admission_reserved = 0;
    let mut admission_batches_reserved = 0;
    let mut admitting = false;
    let mut metrics = CoordinatorMetrics::default();
    let mut stopping = false;
    let mut generation = 0_u64;
    loop {
        if stopping && receiver.is_empty() && jobs.is_empty() {
            break;
        }
        let event = tokio::select! {
            finished=jobs.join_next(), if !jobs.is_empty() => OwnerEvent::Finished(Box::new(finished.expect("nonempty jobs"))),
            envelope=receiver.recv(), if jobs.len()<options.max_operations && (!stopping || !receiver.is_empty()) => OwnerEvent::Command(envelope),
        };
        let owner_started = Instant::now();
        match event {
            OwnerEvent::Finished(finished) => {
                match *finished {
                    Err(_) => {
                        engine.fence.store(true, Ordering::SeqCst);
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
                            Job::Ingest(tx, result) => {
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
                                let _ = tx
                                    .send(result.and_then(|value| engine.ready().map(|()| value)));
                            }
                            Job::Reconcile(tx, result, ids) => {
                                merge(&mut engine, &mut fragment, &ids);
                                busy.retain(|id| !ids.contains(id));
                                let _ = tx.send(result.and_then(|()| engine.ready()));
                            }
                            Job::Idle(tx, result, observed_generation) => {
                                let quiet = observed_generation == generation
                                    && jobs.is_empty()
                                    && receiver.is_empty()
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
                    continue;
                };
                metrics.queue_wait_seconds += sent.elapsed().as_secs_f64();
                match command {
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
                    }
                    Command::Snapshot(tx) => {
                        let poisoned = engine.ready().is_err();
                        let tasks = if poisoned {
                            Vec::new()
                        } else {
                            engine
                                .executions
                                .iter()
                                .filter(|(id, e)| e.outcome.is_none() && !busy.contains(*id))
                                .map(|(_, e)| TaskSnapshot {
                                    task: e.task.clone(),
                                    continuation: e.continuation.clone(),
                                })
                                .collect()
                        };
                        let busy_batches: BTreeSet<_> = busy
                            .iter()
                            .filter_map(|id| {
                                engine
                                    .executions
                                    .get(id)
                                    .map(|execution| execution.batch_id.clone())
                            })
                            .collect();
                        let batches = engine
                            .batches()
                            .into_iter()
                            .filter(|batch| !busy_batches.contains(&batch.id))
                            .collect();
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
                        }));
                    }
                    Command::Ingest(change, tx) => {
                        if let Err(error) = engine.ready() {
                            let _ = tx.send(Err(error));
                        } else {
                            generation = generation.wrapping_add(1);
                            let mut fragment = engine.fragment(BTreeMap::new());
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment.ingest(change).await;
                                Finished {
                                    fragment,
                                    job: Job::Ingest(tx, result),
                                    seconds: start.elapsed().as_secs_f64(),
                                }
                            });
                        }
                    }
                    Command::Schedule(now, limit, tx) => {
                        if let Err(error) = engine.ready() {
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
                        if let Err(error) = validation {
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
                                    busy.contains(id) || !engine.executions.contains_key(id)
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
                            jobs.spawn(async move {
                                let start = Instant::now();
                                let result = fragment.apply_results(&results).await;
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
}
