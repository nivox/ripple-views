use super::*;
use crate::{
    batching::{BatchedJournal, BatchedStore},
    concurrent::{ConcurrentCoordinator, ConcurrentOptions, CoordinatorHandle},
    engine::TaskResult,
    worker::{AssignedInput, InputAck, SubmissionStatus, WorkRequest},
};
use tokio::sync::{mpsc, oneshot};

/// Concurrent scenario profile. Read handles remain raw for diagnostics; every
/// engine write passes through the shared combiners.
pub struct ConcurrentScenarioRunner {
    coordinator: ConcurrentCoordinator,
    pub store: Arc<dyn CoordinationStore>,
    pub journal: Arc<dyn Journal>,
    pub workers: Arc<FixtureWorkers>,
    pub diagnostics: Option<Arc<dyn BackendDiagnostics>>,
    store_writer: BatchedStore,
    journal_writer: BatchedJournal,
    operation_limit: usize,
}
impl ConcurrentScenarioRunner {
    pub async fn open(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_with_policy(
            backend,
            scenario,
            options,
            crate::SchedulingPolicy::default(),
        )
        .await
    }
    pub async fn open_with_policy(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        options: ConcurrentOptions,
        policy: crate::SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_with_execution_mode(backend, scenario, options, policy, ExecutionMode::Ephemeral)
            .await
    }
    pub async fn open_checkpointed(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        options: ConcurrentOptions,
    ) -> Result<Self> {
        Self::open_with_execution_mode(
            backend,
            scenario,
            options,
            crate::SchedulingPolicy::default(),
            ExecutionMode::Checkpointed,
        )
        .await
    }
    pub async fn open_with_execution_mode(
        backend: &dyn BackendFactory,
        scenario: Scenario,
        options: ConcurrentOptions,
        policy: crate::SchedulingPolicy,
        execution_mode: ExecutionMode,
    ) -> Result<Self> {
        let handles = backend.open().await?;
        let store_writer = BatchedStore::new(handles.store.clone(), options.mailbox_capacity)?;
        let journal_writer =
            BatchedJournal::new(handles.journal.clone(), options.mailbox_capacity)?;
        let coordinator = match execution_mode {
            ExecutionMode::Ephemeral => {
                ConcurrentCoordinator::open_ephemeral_with_policy(
                    Arc::new(store_writer.clone()),
                    scenario.configuration.clone(),
                    options.clone(),
                    policy,
                )
                .await
            }
            ExecutionMode::Checkpointed => {
                ConcurrentCoordinator::open_checkpointed_with_policy(
                    Arc::new(store_writer.clone()),
                    Arc::new(journal_writer.clone()),
                    scenario.configuration.clone(),
                    options.clone(),
                    policy,
                )
                .await
            }
        };
        let coordinator = match coordinator {
            Ok(coordinator) => coordinator,
            Err(error) => {
                let _ = store_writer.shutdown().await;
                let _ = journal_writer.shutdown().await;
                return Err(error);
            }
        };
        Ok(Self {
            coordinator,
            store: handles.store,
            journal: handles.journal,
            workers: Arc::new(FixtureWorkers::new(scenario)),
            diagnostics: handles.diagnostics,
            store_writer,
            journal_writer,
            operation_limit: options.max_operations,
        })
    }
    pub fn handle(&self) -> CoordinatorHandle {
        self.coordinator.handle()
    }
    /// Bounded ingress concurrency uses the same operation budget as result work.
    pub async fn ingest(&self, changes: impl IntoIterator<Item = Change>) -> Result<()> {
        let mut jobs = JoinSet::new();
        for change in changes {
            if jobs.len() >= self.operation_limit {
                jobs.join_next().await.expect("nonempty ingress")??;
            }
            let handle = self.handle();
            jobs.spawn(async move { handle.ingest(change).await });
        }
        while let Some(result) = jobs.join_next().await {
            result??;
        }
        Ok(())
    }
    /// Finish accepted operations and writer queues before releasing file locks.
    pub async fn close(self) -> Result<BackendHandles> {
        let outcome = self.coordinator.shutdown().await;
        let store_result = self.store_writer.shutdown().await;
        let journal_result = self.journal_writer.shutdown().await;
        outcome?;
        store_result?;
        journal_result?;
        Ok(BackendHandles {
            store: self.store,
            journal: self.journal,
            diagnostics: self.diagnostics,
        })
    }
    pub async fn run_with_options(
        &mut self,
        now: Timestamp,
        options: RunOptions,
    ) -> Result<RunReport> {
        self.run_with_workers(now, options, self.workers.clone(), self.workers.clone())
            .await
    }
    pub async fn run_with_workers(
        &mut self,
        now: Timestamp,
        options: RunOptions,
        resolver: Arc<dyn ImpactResolver>,
        materializer: Arc<dyn Materializer>,
    ) -> Result<RunReport> {
        options.validate()?;
        let handle = self.handle();
        handle.reset_metrics().await?;
        let initial = crate::concurrent::CoordinatorMetrics::default();
        let (sender, receiver) = mpsc::channel(options.parallelism);
        let pump = tokio::spawn(apply_pump(
            handle.clone(),
            receiver,
            self.operation_limit,
            options.result_batch,
            options.max_steps,
        ));
        let mut workers = JoinSet::new();
        let result = self
            .drive(now, &options, resolver, materializer, &sender, &mut workers)
            .await;
        if result.is_err() {
            workers.shutdown().await;
        }
        drop(sender);
        let pump_result = pump.await?;
        let (mut report, mut timings) = match result {
            Ok(value) => value,
            Err(error) => {
                pump_result?;
                return Err(error);
            }
        };
        let stats = pump_result?;
        report.application_batches = stats.calls;
        report.result_application_attempts = stats.attempts;
        report.max_result_batch = stats.max_batch;
        report.deferred_result_attempts = stats.deferred;
        timings.batch_apply = stats.batch_apply;
        let final_metrics = handle.snapshot().await?.metrics;
        report.coordination_busy_seconds =
            (final_metrics.owner_busy_seconds - initial.owner_busy_seconds).max(0.0);
        report.coordination_operation_seconds =
            (final_metrics.operation_seconds - initial.operation_seconds).max(0.0);
        report.coordination_queue_wait_seconds =
            (final_metrics.queue_wait_seconds - initial.queue_wait_seconds).max(0.0);
        report.peak_coordination_operations = final_metrics.peak_operations;
        timings.finish(&mut report);
        Ok(report)
    }
    async fn drive(
        &self,
        now: Timestamp,
        options: &RunOptions,
        resolver: Arc<dyn ImpactResolver>,
        materializer: Arc<dyn Materializer>,
        sender: &mpsc::Sender<PendingResult>,
        workers: &mut JoinSet<Result<SettledWorker>>,
    ) -> Result<(RunReport, Timings)> {
        let handle = self.handle();
        let started = Instant::now();
        let mut report = RunReport {
            coordinator_mode: "concurrent".into(),
            parallelism: options.parallelism,
            result_batch_limit: options.result_batch,
            ..RunReport::default()
        };
        let mut timings = Timings::default();
        let stats = Arc::new(WorkerStats::default());
        let mut in_flight = BTreeSet::new();
        let mut assigned = BTreeMap::<String, AssignedInput>::new();
        let mut task_times = BTreeMap::<String, TaskTiming>::new();
        for round in 0..options.max_steps {
            report.rounds = round + 1;
            let capacity = options.max_admitted_tasks.saturating_sub(assigned.len());
            if capacity > 0 {
                let admission_started = Instant::now();
                let tasks = handle
                    .worker()
                    .request_work(WorkRequest::Tasks {
                        now,
                        limit: capacity.min(options.admission_batch),
                        max_live_inputs: options.max_admitted_tasks,
                    })
                    .await?;
                timings.admission.record(admission_started.elapsed());
                report.tasks_created += tasks.admitted_inputs;
                report.peak_admitted_tasks = report.peak_admitted_tasks.max(tasks.live_inputs);
                let observed = Instant::now();
                for input in tasks.assignments.into_iter().flat_map(|a| a.inputs) {
                    let id = input.task.id.clone();
                    assigned.insert(id.clone(), input);
                    task_times.insert(
                        id,
                        TaskTiming {
                            admitted: observed,
                            ready: observed,
                        },
                    );
                }
            }
            let mut tasks: Vec<_> = assigned.values().cloned().collect();
            tasks.sort_by(|a, b| {
                a.task
                    .entity
                    .cmp(&b.task.entity)
                    .then_with(|| work_order(&a.task).cmp(&work_order(&b.task)))
            });
            for invocation in tasks {
                if in_flight.len() >= options.parallelism {
                    break;
                }
                let task = invocation.task;
                if !in_flight.insert(task.id.clone()) {
                    continue;
                }
                let observed = Instant::now();
                let ready_at = task_times
                    .entry(task.id.clone())
                    .or_insert(TaskTiming {
                        admitted: observed,
                        ready: observed,
                    })
                    .ready;
                let resolver = resolver.clone();
                let materializer = materializer.clone();
                let stats = stats.clone();
                let delay = options.worker_delay;
                let sender = sender.clone();
                workers.spawn(async move {
                    let started_at = Instant::now();
                    let active = ActiveWorker::enter(stats.clone());
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let input = match task.kind {
                        WorkKind::Resolve { .. } => TaskResult::Resolution {
                            task_id: task.id.clone(),
                            page: resolver
                                .resolve(&task, invocation.continuation.as_deref())
                                .await?,
                        },
                        WorkKind::Refresh { .. } => TaskResult::Refresh {
                            task_id: task.id.clone(),
                            covered_through: materializer.materialize(&task).await?,
                        },
                    };
                    let finished_at = Instant::now();
                    drop(active);
                    let ready = stats.ready.fetch_add(1, Ordering::SeqCst) + 1;
                    stats.peak_ready.fetch_max(ready, Ordering::SeqCst);
                    let (reply, receiver) = oneshot::channel();
                    let resolution = matches!(input, TaskResult::Resolution { .. });
                    sender
                        .send(PendingResult {
                            input,
                            first_apply: None,
                            submission: None,
                            reply,
                        })
                        .await
                        .map_err(|_| Error::Backend("result processor stopped".into()))?;
                    let accepted = receiver.await.map_err(|_| {
                        Error::Backend(
                            "result processor failed; reopen if journal uncertain".into(),
                        )
                    })?;
                    stats.ready.fetch_sub(1, Ordering::SeqCst);
                    Ok(SettledWorker {
                        task_id: task.id,
                        ready_at,
                        started_at,
                        finished_at,
                        resolution,
                        accepted,
                    })
                });
            }
            if workers.is_empty() {
                let idle_started = Instant::now();
                handle.reconcile().await?;
                let idle = handle.is_idle().await?;
                timings.idle.record(idle_started.elapsed());
                if idle {
                    report.elapsed_seconds = started.elapsed().as_secs_f64();
                    report.peak_worker_concurrency = stats.peak.load(Ordering::SeqCst);
                    report.peak_result_backlog = stats.peak_ready.load(Ordering::SeqCst);
                    return Ok((report, timings));
                }
                tokio::task::yield_now().await;
                continue;
            }
            let settled = workers.join_next().await.expect("nonempty workers")??;
            settle(
                settled,
                &mut in_flight,
                &mut task_times,
                &mut assigned,
                &mut report,
                &mut timings,
            );
            while let Some(settled) = workers.try_join_next() {
                settle(
                    settled??,
                    &mut in_flight,
                    &mut task_times,
                    &mut assigned,
                    &mut report,
                    &mut timings,
                );
            }
        }
        Err(Error::Invalid(format!(
            "concurrent scenario exceeded {} steps",
            options.max_steps
        )))
    }
}
struct Accepted {
    acknowledgement: InputAck,
    first_apply: Instant,
    settled_at: Instant,
}
struct PendingResult {
    input: TaskResult,
    first_apply: Option<Instant>,
    submission: Option<String>,
    reply: oneshot::Sender<Accepted>,
}
struct SettledWorker {
    task_id: String,
    ready_at: Instant,
    started_at: Instant,
    finished_at: Instant,
    resolution: bool,
    accepted: Accepted,
}
fn settle(
    item: SettledWorker,
    in_flight: &mut BTreeSet<String>,
    task_times: &mut BTreeMap<String, TaskTiming>,
    assigned: &mut BTreeMap<String, AssignedInput>,
    report: &mut RunReport,
    timings: &mut Timings,
) {
    let execution = item.finished_at.duration_since(item.started_at);
    timings.worker.record(execution);
    timings
        .dispatch
        .record(item.started_at.duration_since(item.ready_at));
    timings
        .result_wait
        .record(item.accepted.first_apply.duration_since(item.finished_at));
    timings.apply.record(
        item.accepted
            .settled_at
            .duration_since(item.accepted.first_apply),
    );
    if item.resolution {
        report.resolver_pages += 1;
        timings.resolver.record(execution);
    } else {
        report.materializations += 1;
        timings.materializer.record(execution);
    }
    in_flight.remove(&item.task_id);
    if item.accepted.acknowledgement == InputAck::Complete {
        assigned.remove(&item.task_id);
        report.tasks_completed += 1;
        if let Some(timing) = task_times.remove(&item.task_id) {
            timings
                .lifetime
                .record(item.accepted.settled_at.duration_since(timing.admitted));
        }
    } else if let Some(timing) = task_times.get_mut(&item.task_id) {
        if let InputAck::Continue { continuation } = item.accepted.acknowledgement {
            assigned
                .get_mut(&item.task_id)
                .expect("assigned input")
                .continuation = Some(continuation);
        }
        timing.ready = item.accepted.settled_at;
    }
}
#[derive(Default)]
struct PumpStats {
    calls: usize,
    attempts: usize,
    max_batch: usize,
    deferred: usize,
    batch_apply: metrics::Histogram,
}
struct Applied {
    batch: Vec<PendingResult>,
    outcomes: Result<SubmissionStatus>,
    submission: String,
    elapsed: Duration,
}
async fn apply_pump(
    handle: CoordinatorHandle,
    mut receiver: mpsc::Receiver<PendingResult>,
    parallelism: usize,
    batch_limit: usize,
    max_steps: usize,
) -> Result<PumpStats> {
    let mut pending = VecDeque::<PendingResult>::new();
    let mut jobs = JoinSet::<Applied>::new();
    let mut closed = false;
    let mut stats = PumpStats::default();
    loop {
        while let Ok(item) = receiver.try_recv() {
            pending.push_back(item);
        }
        while !pending.is_empty() && jobs.len() < parallelism {
            if stats.calls >= max_steps {
                return Err(Error::Backend("result retry budget exhausted".into()));
            }
            let mut batch = Vec::new();
            let mut bytes = 0_usize;
            let retry_submission = pending.front().and_then(|r| r.submission.clone());
            if let Some(id) = &retry_submission {
                let mut kept = VecDeque::new();
                while let Some(item) = pending.pop_front() {
                    if item.submission.as_ref() == Some(id) {
                        batch.push(item);
                    } else {
                        kept.push_back(item);
                    }
                }
                pending = kept;
            }
            while retry_submission.is_none() && batch.len() < batch_limit {
                let Some(front) = pending.front() else {
                    break;
                };
                if front.submission.is_some() {
                    break;
                }
                let size = front.input.estimated_bytes()?;
                if !batch.is_empty() && bytes.saturating_add(size) > MAX_CAS_BATCH_BYTES {
                    break;
                }
                bytes = bytes.saturating_add(size);
                let mut item = pending.pop_front().expect("front exists");
                item.first_apply.get_or_insert_with(Instant::now);
                batch.push(item);
            }
            stats.calls += 1;
            stats.attempts += batch.len();
            stats.max_batch = stats.max_batch.max(batch.len());
            let handle = handle.clone();
            let submission = retry_submission.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            jobs.spawn(async move {
                let inputs = batch.iter().map(|item| item.input.clone()).collect();
                let start = Instant::now();
                let outcomes = if batch[0].submission.is_some() {
                    handle.worker().retry_submission(&submission).await
                } else {
                    handle.worker().submit_results(&submission, inputs).await
                };
                Applied {
                    batch,
                    outcomes,
                    submission,
                    elapsed: start.elapsed(),
                }
            });
        }
        if closed && pending.is_empty() && jobs.is_empty() {
            return Ok(stats);
        }
        tokio::select! {
            input=receiver.recv(),if !closed=>{match input{Some(input)=>pending.push_back(input),None=>closed=true}},
            applied=jobs.join_next(),if !jobs.is_empty()=>{
                let Applied {batch,outcomes,elapsed,submission}=applied.expect("nonempty jobs")?;stats.batch_apply.record(elapsed);
                let status=outcomes?;
                for mut item in batch {
                    let ack=status.inputs.iter().find(|a|a.input_id==item.input.id()).ok_or_else(||Error::Invalid("missing worker acknowledgement".into()))?;
                    match &ack.state {
                        InputAck::Complete|InputAck::Continue{..}=>{let _=item.reply.send(Accepted {acknowledgement:ack.state.clone(),first_apply:item.first_apply.expect("attempted"),settled_at:Instant::now()});}
                        InputAck::Pending=>{stats.deferred+=1;item.submission=Some(submission.clone());pending.push_back(item);}
                    }
                }
                if status.is_complete(){handle.worker().acknowledge_submission(&submission).await?;}
            }
        }
    }
}
