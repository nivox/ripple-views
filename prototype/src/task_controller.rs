//! Admission, worker protocol, result effects, and settlement orchestration.
//! Task state owns persistence; ingestion owns source demand and coverage writes.
use crate::SchedulingPolicy;
use crate::ingestion::{
    IngestionController, Mutation, MutationGroup, validate_configuration, validate_metadata,
};
use crate::observations::{self, Admission};
use crate::scheduling::{
    AdmissionBudget, AdmissionContext, DiscoveryCache, PlannedBatch, Scheduler,
};
use crate::source_tracking::{SourceTracker, SourceWatch};
use crate::task_store::{Execution, TaskStore};
use crate::{
    CoordinationStore, Error, Journal, MAX_CAS_BATCH_BYTES, MAX_CAS_BATCH_ITEMS,
    MAX_JOURNAL_BATCH_BYTES, Result, model::*,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const MAX_ACTIVE_TASKS: usize = 1024;
pub const MAX_PAGE_TARGETS: usize = 1024;
pub const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;

/// Worker results remain reusable until this coordinator durably accepts them.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TaskResult {
    Resolution {
        task_id: String,
        page: ResolutionPage,
    },
    Refresh {
        task_id: String,
        covered_through: Timestamp,
    },
}

impl TaskResult {
    pub fn id(&self) -> &str {
        match self {
            Self::Resolution { task_id, .. } | Self::Refresh { task_id, .. } => task_id,
        }
    }

    pub fn estimated_bytes(&self) -> Result<usize> {
        let mut bytes = self.id().len().saturating_add(64);
        if let Self::Resolution { page, .. } = self {
            bytes = bytes.saturating_add(page.continuation.as_ref().map_or(0, String::len));
            for target in &page.targets {
                bytes = bytes
                    .saturating_add(target.entity.key().len())
                    .saturating_add(serde_json::to_vec(&target.metadata)?.len());
            }
        }
        Ok(bytes)
    }
}

#[derive(Debug)]
pub enum ApplyResult {
    Applied {
        finished: bool,
    },
    /// Keep this original worker result and resubmit it; do not repeat the worker.
    Deferred {
        reason: Error,
    },
}

struct PreparedResult {
    bounds: Bounds,
    subscriptions: Option<Arc<BTreeSet<String>>>,
    continuation: Option<String>,
    outcome: Option<Outcome>,
    already_completed: bool,
}

pub(crate) struct TaskController {
    store: Arc<dyn CoordinationStore>,
    configuration: Configuration,
    pub(crate) task_store: TaskStore,
    ingestion: IngestionController,
    profiled_store: Option<Arc<crate::cache::ProfiledStore>>,
    pub(crate) scheduler: Scheduler,
    pub(crate) source_tracker: Option<Arc<SourceTracker>>,
    pub(crate) source_watches: BTreeMap<EntityRef, SourceWatch>,
    pub(crate) admission_observation: Option<Admission>,
    pub(crate) workers: crate::worker::WorkerSession,
    pub(crate) ready_queue: Option<crate::ready::ReadyQueue>,
}

impl TaskController {
    /// Opt into advisory discovery before admitting live tasks. Disabling
    /// restores the original store and authoritative/key-ordered access path.
    pub fn configure_discovery_cache(
        &mut self,
        options: Option<crate::cache::CacheOptions>,
    ) -> Result<()> {
        // Configuration happens before any accepted I/O or live responsibility.
        // Reconfiguration reuses the wrapper, dropping the old registration.
        self.ready()?;
        if !self.task_store.is_empty() {
            return invalid("configure discovery cache requires no live tasks");
        }
        self.scheduler.cache = if let Some(options) = options {
            let store = self
                .profiled_store
                .clone()
                .unwrap_or_else(|| crate::cache::ProfiledStore::new(self.store.clone()));
            let profile = Arc::new(crate::pending_cache::UnassignedPending::new(
                self.configuration.clone(),
            ));
            let handle = store.register(profile.clone(), options)?;
            self.store = store.clone();
            self.profiled_store = Some(store.clone());
            Some(DiscoveryCache {
                store,
                handle,
                profile,
            })
        } else {
            if let Some(store) = self.profiled_store.take() {
                self.store = store.inner();
            }
            None
        };
        self.ingestion.set_store(self.store.clone());
        self.scheduler.reset_discovery();
        Ok(())
    }

    pub(crate) fn discovery_cache_snapshot(&self) -> Option<crate::cache::CacheSnapshot> {
        self.scheduler
            .cache
            .as_ref()
            .map(|cache| cache.handle.snapshot())
    }
    pub(crate) fn discovery_cache_notifications(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.scheduler
            .cache
            .as_ref()
            .map(|cache| cache.handle.notifications())
    }

    pub(crate) fn operation_snapshot(&self, task_store: TaskStore) -> Self {
        Self {
            store: self.store.clone(),
            configuration: self.configuration.clone(),
            task_store,
            ingestion: self.ingestion.clone(),
            profiled_store: self.profiled_store.clone(),
            scheduler: self.scheduler.clone(),
            source_tracker: self.source_tracker.clone(),
            source_watches: BTreeMap::new(),
            admission_observation: None,
            workers: self.workers.snapshot_claims(),
            ready_queue: None,
        }
    }

    pub(crate) fn set_source_tracker(&mut self, tracker: Option<Arc<SourceTracker>>) {
        self.ingestion.set_source_tracker(tracker.clone());
        self.source_tracker = tracker;
    }

    pub(crate) async fn pending_exists(&self) -> Result<bool> {
        self.ready()?;
        Ok(!self.observed_scan(None, 1, "idle", None).await?.is_empty())
    }

    /// Open ephemeral execution. The retained journal argument is unused;
    /// use `open_checkpointed` to recover journaled execution history.
    pub async fn open(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
    ) -> Result<Self> {
        Self::open_ephemeral(store, configuration).await
    }

    /// Open ephemeral execution with a runtime admission policy. The retained
    /// journal argument is unused; existing history is not replayed or modified.
    pub async fn open_with_policy(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_ephemeral_with_policy(store, configuration, policy).await
    }

    pub async fn open_ephemeral(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
    ) -> Result<Self> {
        Self::open_ephemeral_with_policy(store, configuration, SchedulingPolicy::default()).await
    }

    pub async fn open_ephemeral_with_policy(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_configured(store, None, configuration, policy).await
    }

    pub async fn open_checkpointed(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
    ) -> Result<Self> {
        Self::open_checkpointed_with_policy(
            store,
            journal,
            configuration,
            SchedulingPolicy::default(),
        )
        .await
    }

    pub async fn open_checkpointed_with_policy(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        Self::open_configured(store, Some(journal), configuration, policy).await
    }

    pub fn execution_mode(&self) -> ExecutionMode {
        self.task_store.execution_mode()
    }

    async fn open_configured(
        store: Arc<dyn CoordinationStore>,
        journal: Option<Arc<dyn Journal>>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        validate_configuration(&configuration)?;
        let storage_id = store.initialize(&configuration).await?;
        let task_store = TaskStore::open(journal, &configuration, storage_id).await?;
        let ingestion =
            IngestionController::new(store.clone(), configuration.clone(), task_store.fence());
        let mut controller = Self {
            store,
            configuration,
            task_store,
            ingestion,
            profiled_store: None,
            scheduler: Scheduler::new(policy),
            source_tracker: None,
            source_watches: BTreeMap::new(),
            admission_observation: None,
            workers: crate::worker::WorkerSession::default(),
            ready_queue: None,
        };
        controller.reconcile().await?;
        Ok(controller)
    }

    pub async fn ingest(&mut self, change: Change) -> Result<()> {
        self.ready()?;
        self.ingestion.ingest(change).await
    }

    /// One bounded discovery window per call; an empty result does not establish
    /// global quiescence. Continue polling or consult `is_idle`.
    pub async fn schedule(&mut self, now: Timestamp, limit: usize) -> Result<Vec<Task>> {
        self.ready()?;
        self.reconcile().await?;
        self.discover_and_admit(now, limit).await
    }

    // Concurrent admission has an exclusive discovery reservation. Its snapshot
    // contains every occupied slot; reconciliation belongs to disjoint jobs.
    pub(crate) async fn discover_and_admit(
        &mut self,
        now: Timestamp,
        limit: usize,
    ) -> Result<Vec<Task>> {
        let plans = self
            .plan_admission(now, limit, 1, MAX_JOURNAL_BATCH_BYTES, usize::MAX)
            .await?;
        let mut states = BTreeMap::new();
        let tasks: Vec<_> = plans
            .into_iter()
            .map(|plan| {
                let (batch, state) = plan.into_parts();
                let task = batch.inputs.into_iter().next().expect("nonempty plan");
                states.insert(task.id.clone(), state);
                task
            })
            .collect();
        let result = self.task_store.create_tasks(&tasks).await;
        for task in &tasks {
            if self.task_store.contains(&task.id) {
                self.scheduler
                    .commit_policy(states.remove(&task.id).expect("planned state"));
            }
        }
        result?;
        Ok(tasks)
    }

    async fn observed_scan(
        &self,
        after: Option<&str>,
        limit: usize,
        purpose: &'static str,
        report: Option<&mut Admission>,
    ) -> Result<Vec<EntityState>> {
        self.scheduler
            .observed_scan(self.store.as_ref(), after, limit, purpose, report)
            .await
    }

    /// Admit only currently ready compatible inputs, with no batch-fill timer.
    pub async fn schedule_batches(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
    ) -> Result<Vec<TaskBatch>> {
        self.ready()?;
        self.reconcile().await?;
        self.discover_and_admit_batches(now, max_batches, max_inputs, max_bytes)
            .await
    }

    pub(crate) async fn discover_and_admit_batches(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
    ) -> Result<Vec<TaskBatch>> {
        self.discover_and_admit_batches_budget(now, max_batches, max_inputs, max_bytes, usize::MAX)
            .await
    }

    pub(crate) async fn discover_and_admit_batches_budget(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
        total_bytes: usize,
    ) -> Result<Vec<TaskBatch>> {
        validate_batch_limits(max_batches, max_inputs, max_bytes)?;
        if max_batches == 0 {
            return Ok(Vec::new());
        }
        let plans = self
            .plan_admission(now, max_batches, max_inputs, max_bytes, total_bytes)
            .await?;
        let mut states = BTreeMap::new();
        let batches: Vec<_> = plans
            .into_iter()
            .map(|plan| {
                let (batch, state) = plan.into_parts();
                states.insert(batch.id.clone(), state);
                batch
            })
            .collect();
        let result = self.task_store.create_batches(&batches).await;
        for batch in &batches {
            if batch
                .inputs
                .iter()
                .all(|task| self.task_store.contains(&task.id))
            {
                self.scheduler
                    .commit_policy(states.remove(&batch.id).expect("planned state"));
            }
        }
        result?;
        Ok(batches)
    }

    async fn plan_admission(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
        total_bytes: usize,
    ) -> Result<Vec<PlannedBatch>> {
        let mut report = observations::active().map(|_| Admission {
            limit: "candidates_exhausted",
            ..Default::default()
        });
        self.ready()?;
        let max_bytes = self.task_store.admission_byte_limit(max_bytes)?;
        let result = self
            .scheduler
            .plan(
                AdmissionContext {
                    configuration: &self.configuration,
                    store: self.store.as_ref(),
                    occupied: self
                        .task_store
                        .values()
                        .map(|execution| &execution.task)
                        .collect(),
                    source_tracker: self.source_tracker.as_ref(),
                    fence: &self.task_store.fence(),
                },
                now,
                AdmissionBudget {
                    max_batches,
                    max_inputs,
                    max_bytes,
                    total_bytes,
                },
                &mut self.source_watches,
                &mut report,
            )
            .await;
        if let Some(report) = &report {
            report.publish();
        }
        self.admission_observation = report;
        result
    }

    pub fn batches(&self) -> Vec<TaskBatch> {
        self.batches_excluding(&BTreeSet::new())
    }

    pub(crate) fn batches_excluding(&self, excluded: &BTreeSet<String>) -> Vec<TaskBatch> {
        if self.ready().is_err() {
            return Vec::new();
        }
        let mut groups = BTreeMap::<String, Vec<&Execution>>::new();
        for execution in self.task_store.values().filter(|execution| {
            execution.outcome.is_none() && !excluded.contains(&execution.batch_id)
        }) {
            groups
                .entry(execution.batch_id.clone())
                .or_default()
                .push(execution);
        }
        groups
            .into_iter()
            .map(|(id, mut executions)| {
                executions.sort_by_key(|execution| execution.input_index);
                TaskBatch {
                    id,
                    inputs: executions
                        .into_iter()
                        .map(|execution| execution.task.clone())
                        .collect(),
                }
            })
            .collect()
    }

    pub fn active_batch_count(&self) -> usize {
        self.active_batch_ids().len()
    }

    pub(crate) fn active_batch_ids(&self) -> BTreeSet<String> {
        self.task_store
            .values()
            .map(|execution| execution.batch_id.clone())
            .collect()
    }

    /// Unfinished inputs only; journaled outcomes awaiting reconciliation are
    /// deliberately excluded from worker dispatch.
    pub fn tasks(&self) -> Vec<Task> {
        if self.task_store.is_poisoned() {
            return Vec::new();
        }
        self.task_store
            .values()
            .filter(|e| e.outcome.is_none())
            .map(|e| e.task.clone())
            .collect()
    }

    /// Includes completed inputs whose reconciliation marker is not durable yet.
    pub fn has_task(&self, task_id: &str) -> bool {
        self.task_store.contains(task_id)
    }

    pub fn active_task_count(&self) -> usize {
        self.task_store.len()
    }

    pub fn continuation(&self, task_id: &str) -> Option<String> {
        self.task_store
            .get(task_id)
            .and_then(|e| e.continuation.clone())
    }

    pub async fn apply_resolution_page(
        &mut self,
        task_id: &str,
        page: ResolutionPage,
    ) -> Result<()> {
        self.ready()?;
        self.unfinished(task_id)?;
        let results = self
            .apply_results_inner(
                &[TaskResult::Resolution {
                    task_id: task_id.into(),
                    page,
                }],
                false,
            )
            .await?;
        match results.into_iter().next().expect("one result") {
            ApplyResult::Applied { .. } => Ok(()),
            ApplyResult::Deferred { reason } => Err(reason),
        }
    }

    /// The materializer must have already published or verified ordered output.
    pub async fn complete_refresh(&mut self, task_id: &str, coverage: Timestamp) -> Result<()> {
        self.ready()?;
        self.unfinished(task_id)?;
        let results = self
            .apply_results_inner(
                &[TaskResult::Refresh {
                    task_id: task_id.into(),
                    covered_through: coverage,
                }],
                false,
            )
            .await?;
        match results.into_iter().next().expect("one result") {
            ApplyResult::Applied { .. } => Ok(()),
            ApplyResult::Deferred { reason } => Err(reason),
        }
    }

    /// Apply independent answers through bounded, serialized durability phases.
    /// Keep Deferred answers and resubmit them instead of invoking workers again.
    /// A previously deferred ID can settle during another reconciliation flush;
    /// use has_task() before resubmitting. Unknown IDs remain protocol errors.
    pub async fn apply_results(&mut self, results: &[TaskResult]) -> Result<Vec<ApplyResult>> {
        self.apply_results_inner(results, true).await
    }

    async fn apply_results_inner(
        &mut self,
        results: &[TaskResult],
        retry_unknown: bool,
    ) -> Result<Vec<ApplyResult>> {
        self.ready()?;
        if results.len() > MAX_CAS_BATCH_ITEMS {
            return invalid("worker result batch exceeds 256 inputs");
        }
        let mut seen = BTreeSet::new();
        let mut prepared = Vec::with_capacity(results.len());
        for result in results {
            if !seen.insert(result.id()) {
                return invalid("duplicate input in result batch");
            }
            let execution = self
                .task_store
                .get(result.id())
                .ok_or_else(|| Error::Invalid("unknown or settled task".into()))?;
            let (subscriptions, continuation, outcome) = match result {
                TaskResult::Resolution { page, .. } => {
                    self.validate_page(execution, page)?;
                    let WorkKind::Resolve { subscriptions, .. } = &execution.task.kind else {
                        unreachable!()
                    };
                    (
                        Some(Arc::new(subscriptions.clone())),
                        page.continuation.clone(),
                        page.continuation.is_none().then_some(Outcome::Resolved),
                    )
                }
                TaskResult::Refresh {
                    covered_through, ..
                } => {
                    if !matches!(execution.task.kind, WorkKind::Refresh { .. }) {
                        return invalid("coverage supplied for resolver task");
                    }
                    (
                        None,
                        None,
                        Some(Outcome::Refreshed {
                            covered_through: *covered_through,
                        }),
                    )
                }
            };
            if let Some(previous) = &execution.outcome
                && outcome.as_ref() != Some(previous)
            {
                return invalid("resubmitted result differs from journaled completion");
            }
            prepared.push(PreparedResult {
                bounds: execution.task.bounds,
                subscriptions,
                continuation,
                outcome,
                already_completed: execution.outcome.is_some(),
            });
        }
        let mut failures: Vec<Option<Error>> = std::iter::repeat_with(|| None)
            .take(results.len())
            .collect();
        let mut phase = BTreeMap::<EntityRef, MutationGroup>::new();
        let mut phase_items = 0;
        let mut phase_bytes = 0usize;
        for (input, result) in results.iter().enumerate() {
            if prepared[input].already_completed {
                continue;
            }
            let TaskResult::Resolution { page, .. } = result else {
                continue;
            };
            for target in &page.targets {
                if failures[input].is_some() {
                    break;
                }
                let bytes = target
                    .entity
                    .key()
                    .len()
                    .saturating_add(serde_json::to_vec(&target.metadata)?.len());
                if phase_items == MAX_CAS_BATCH_ITEMS
                    || phase_bytes.saturating_add(bytes) > MAX_CAS_BATCH_BYTES
                {
                    self.apply_target_phase(
                        std::mem::take(&mut phase),
                        &mut failures,
                        retry_unknown,
                    )
                    .await?;
                    phase_items = 0;
                    phase_bytes = 0;
                    if failures[input].is_some() {
                        break;
                    }
                }
                let group = phase
                    .entry(target.entity.clone())
                    .or_insert_with(|| MutationGroup {
                        entity: target.entity.clone(),
                        mutations: Vec::new(),
                        inputs: BTreeSet::new(),
                    });
                group.inputs.insert(input);
                group.mutations.push(Mutation::Demand {
                    bounds: prepared[input].bounds,
                    metadata: target.metadata.clone(),
                    subscriptions: Some(
                        prepared[input]
                            .subscriptions
                            .as_ref()
                            .expect("resolver subscriptions")
                            .clone(),
                    ),
                });
                phase_items += 1;
                phase_bytes = phase_bytes.saturating_add(bytes);
            }
        }
        self.apply_target_phase(phase, &mut failures, retry_unknown)
            .await?;
        self.ready()?;
        let mut completions = Vec::new();
        let mut progress = Vec::new();
        for (input, result) in results.iter().enumerate() {
            if failures[input].is_some() || prepared[input].already_completed {
                continue;
            }
            if let Some(outcome) = &prepared[input].outcome {
                completions.push((result.id().to_string(), outcome.clone()));
            } else {
                progress.push((
                    result.id().to_string(),
                    prepared[input]
                        .continuation
                        .clone()
                        .expect("nonfinal cursor"),
                ));
            }
        }
        // Task state advances only after all resolver target effects commit.
        self.task_store.record_progress(progress).await?;
        self.task_store.record_outcomes(completions).await?;
        let mut reconciliation = self.reconcile_batch(retry_unknown).await?;
        Ok(results
            .iter()
            .enumerate()
            .map(|(input, result)| {
                if let Some(reason) = failures[input]
                    .take()
                    .or_else(|| reconciliation.remove(result.id()))
                {
                    ApplyResult::Deferred { reason }
                } else {
                    ApplyResult::Applied {
                        finished: prepared[input].outcome.is_some(),
                    }
                }
            })
            .collect())
    }

    fn validate_page(&self, execution: &Execution, page: &ResolutionPage) -> Result<()> {
        let WorkKind::Resolve { rule, .. } = &execution.task.kind else {
            return invalid("resolver page supplied for refresh task");
        };
        if page.targets.len() > MAX_PAGE_TARGETS {
            return invalid("resolver page exceeds target limit");
        }
        if let Some(cursor) = &page.continuation
            && (cursor.is_empty()
                || cursor.len() > 64 * 1024
                || Some(cursor) == execution.continuation.as_ref())
        {
            return invalid("nonfinal resolver cursor must be nonempty and advance");
        }
        let mut bytes = page.continuation.as_ref().map_or(0, String::len);
        for target in &page.targets {
            if target.entity.project_id != execution.task.entity.project_id
                || target.entity.incarnation_id != execution.task.entity.incarnation_id
                || target.entity.source_system != execution.task.entity.source_system
                || target.entity.entity_type != rule.target_type
            {
                return invalid("resolver target escapes frozen rule/project/source scope");
            }
            validate_metadata(&target.metadata)?;
            bytes = bytes
                .saturating_add(target.entity.key().len())
                .saturating_add(serde_json::to_vec(&target.metadata)?.len());
            if bytes > MAX_PAGE_BYTES {
                return invalid("resolver page exceeds 8 MiB limit");
            }
        }
        Ok(())
    }

    async fn apply_target_phase(
        &self,
        groups: BTreeMap<EntityRef, MutationGroup>,
        failures: &mut [Option<Error>],
        retry_unknown: bool,
    ) -> Result<()> {
        let groups: Vec<_> = groups.into_values().collect();
        let outcomes = self
            .ingestion
            .apply_mutations(&groups, retry_unknown)
            .await?;
        for (group, outcome) in groups.into_iter().zip(outcomes) {
            if let Some(reason) = outcome {
                let text = reason.to_string();
                for input in group.inputs {
                    if failures[input].is_none() {
                        failures[input] = Some(Error::Backend(text.clone()));
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn reconcile(&mut self) -> Result<()> {
        self.ready()?;
        self.reconcile_batch(true).await?;
        Ok(())
    }

    async fn reconcile_batch(&mut self, retry_unknown: bool) -> Result<BTreeMap<String, Error>> {
        let mut task_ids = Vec::new();
        let mut groups = BTreeMap::<EntityRef, MutationGroup>::new();
        for execution in self.task_store.values() {
            let Some(outcome) = &execution.outcome else {
                continue;
            };
            let input = task_ids.len();
            task_ids.push(execution.task.id.clone());
            let group = groups
                .entry(execution.task.entity.clone())
                .or_insert_with(|| MutationGroup {
                    entity: execution.task.entity.clone(),
                    mutations: Vec::new(),
                    inputs: BTreeSet::new(),
                });
            group.inputs.insert(input);
            group.mutations.push(Mutation::Reconcile {
                lifetime: execution.task.record_lifetime.clone(),
                kind: execution.task.kind.clone(),
                outcome: outcome.clone(),
            });
        }
        let groups: Vec<_> = groups.into_values().collect();
        let outcomes = self
            .ingestion
            .apply_mutations(&groups, retry_unknown)
            .await?;
        let mut failures = BTreeMap::new();
        let mut settled = Vec::new();
        for (group, outcome) in groups.into_iter().zip(outcomes) {
            if let Some(reason) = outcome {
                let text = reason.to_string();
                for input in group.inputs {
                    failures.insert(task_ids[input].clone(), Error::Backend(text.clone()));
                }
            } else {
                for input in group.inputs {
                    settled.push(task_ids[input].clone());
                }
            }
        }
        self.task_store.record_settled(settled).await?;
        Ok(failures)
    }

    /// Check live tasks and the durable pending-demand projection.
    /// Concurrent upstream ingestion can of course create new work afterwards.
    pub async fn is_idle(&mut self) -> Result<bool> {
        self.ready()?;
        self.reconcile().await?;
        if !self.task_store.is_empty() {
            return Ok(false);
        }
        Ok(self.observed_scan(None, 1, "idle", None).await?.is_empty())
    }

    pub(crate) fn ready(&self) -> Result<()> {
        self.task_store.ready()
    }

    fn unfinished(&self, task_id: &str) -> Result<&Execution> {
        let execution = self
            .task_store
            .get(task_id)
            .ok_or_else(|| Error::Invalid("unknown or settled task".into()))?;
        if execution.outcome.is_some() {
            return invalid("task already completed");
        }
        Ok(execution)
    }
}

pub(crate) fn validate_batch_limits(
    max_batches: usize,
    max_inputs: usize,
    max_bytes: usize,
) -> Result<()> {
    if max_batches > MAX_ACTIVE_TASKS
        || max_inputs == 0
        || max_inputs > MAX_CAS_BATCH_ITEMS
        || max_bytes == 0
        || max_bytes > MAX_JOURNAL_BATCH_BYTES
    {
        return invalid("batch limits require max_batches<=1024, inputs1..=256 and bytes1..=8MiB");
    }
    Ok(())
}

fn invalid<T>(message: &str) -> Result<T> {
    Err(Error::Invalid(message.into()))
}

#[cfg(test)]
mod cache_option_tests {
    use super::*;
    use crate::{cache::CacheOptions, scenario::commerce_configuration, storage::SqliteStore};

    #[tokio::test]
    async fn cache_configuration_is_opt_in_reversible_and_atomic_on_error() {
        let store: Arc<dyn CoordinationStore> = Arc::new(SqliteStore::memory().await.unwrap());
        let mut engine = TaskController::open_ephemeral(store.clone(), commerce_configuration())
            .await
            .unwrap();
        assert!(engine.scheduler.cache.is_none());
        assert!(engine.profiled_store.is_none());
        assert!(Arc::ptr_eq(&engine.store, &store));
        for _ in 0..3 {
            engine
                .configure_discovery_cache(Some(CacheOptions::default()))
                .unwrap();
            let cached_store = engine.store.clone();
            assert!(!Arc::ptr_eq(&cached_store, &store));
            let invalid = CacheOptions {
                max_records: 0,
                ..Default::default()
            };
            assert!(engine.configure_discovery_cache(Some(invalid)).is_err());
            assert!(Arc::ptr_eq(&engine.store, &cached_store));
            assert!(engine.scheduler.cache.is_some());
            engine.configure_discovery_cache(None).unwrap();
            assert!(Arc::ptr_eq(&engine.store, &store));
            assert!(engine.scheduler.cache.is_none());
            assert!(engine.profiled_store.is_none());
        }
        engine.configure_discovery_cache(None).unwrap();
        assert!(Arc::ptr_eq(&engine.store, &store));
    }
}
