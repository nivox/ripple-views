//! Serialized single-partition owner. Mutating calls require `&mut self` so a
//! caller can place the engine behind one Tokio mutex or drive it as an actor.
use crate::SchedulingPolicy;
use crate::observations::{self, Admission, add};
use crate::scheduling::{Candidates, Scheduler};
use crate::source_tracking::{SourceTracker, SourceWatch};
use crate::{
    CasOutcome, CasWrite, CoordinationStore, Error, Journal, MAX_CAS_BATCH_BYTES,
    MAX_CAS_BATCH_ITEMS, MAX_JOURNAL_BATCH_BYTES, MAX_JOURNAL_BATCH_ITEMS, Result, model::*,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use uuid::Uuid;

const DISCOVERY_WINDOW: usize = 256;
const RECOVERY_PAGE_ENTRIES: usize = 64;
pub const MAX_ACTIVE_TASKS: usize = 1024;
pub const MAX_PAGE_TARGETS: usize = 1024;
pub const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_METADATA_BYTES: usize = 1024 * 1024;
const MUTATION_ATTEMPTS: usize = 3;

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

enum Mutation {
    Demand {
        bounds: Bounds,
        metadata: Metadata,
        subscriptions: Arc<BTreeSet<String>>,
    },
    Reconcile {
        lifetime: String,
        kind: WorkKind,
        outcome: Outcome,
    },
}

struct MutationGroup {
    entity: EntityRef,
    mutations: Vec<Mutation>,
    inputs: BTreeSet<usize>,
}

enum MutationStatus {
    Pending(Option<Error>),
    Done,
    Failed(Error),
}

struct PreparedResult {
    bounds: Bounds,
    subscriptions: Option<Arc<BTreeSet<String>>>,
    continuation: Option<String>,
    outcome: Option<Outcome>,
    already_completed: bool,
}

#[derive(Clone)]
pub(crate) struct Execution {
    pub(crate) task: Task,
    pub(crate) continuation: Option<String>,
    pub(crate) outcome: Option<Outcome>,
    pub(crate) batch_id: String,
    pub(crate) input_index: usize,
}

pub struct Engine {
    store: Arc<dyn CoordinationStore>,
    journal: Option<Arc<dyn Journal>>,
    configuration: Configuration,
    pub(crate) executions: BTreeMap<String, Execution>,
    pub(crate) discovery_cursor: Option<String>,
    pub(crate) discovery_cache: Option<DiscoveryCache>,
    profiled_store: Option<Arc<crate::cache::ProfiledStore>>,
    pub(crate) scheduler: Scheduler,
    pub(crate) poisoned: bool,
    pub(crate) fence: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) source_tracker: Option<Arc<SourceTracker>>,
    pub(crate) source_watches: BTreeMap<EntityRef, SourceWatch>,
    pub(crate) admission_observation: Option<Admission>,
    pub(crate) worker_claims: BTreeSet<String>,
    pub(crate) worker_submissions: BTreeMap<String, crate::worker::Submission>,
}

#[derive(Clone)]
pub(crate) struct DiscoveryCache {
    store: Arc<crate::cache::ProfiledStore>,
    handle: crate::cache::CacheHandle,
    profile: Arc<crate::pending_cache::UnassignedPending>,
}

impl Engine {
    /// Opt into advisory discovery before admitting live tasks. Disabling
    /// restores the original store and authoritative/key-ordered access path.
    pub fn configure_discovery_cache(
        &mut self,
        options: Option<crate::cache::CacheOptions>,
    ) -> Result<()> {
        // Configuration happens before any accepted I/O or live responsibility.
        // Reconfiguration reuses the wrapper, dropping the old registration.
        self.ready()?;
        if !self.executions.is_empty() {
            return invalid("configure discovery cache requires no live tasks");
        }
        self.discovery_cache = if let Some(options) = options {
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
        self.discovery_cursor = None;
        Ok(())
    }

    pub(crate) fn discovery_cache_snapshot(&self) -> Option<crate::cache::CacheSnapshot> {
        self.discovery_cache
            .as_ref()
            .map(|cache| cache.handle.snapshot())
    }
    pub(crate) fn discovery_cache_notifications(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.discovery_cache
            .as_ref()
            .map(|cache| cache.handle.notifications())
    }

    pub(crate) fn fragment(&self, executions: BTreeMap<String, Execution>) -> Self {
        Self {
            store: self.store.clone(),
            journal: self.journal.clone(),
            configuration: self.configuration.clone(),
            executions,
            discovery_cursor: self.discovery_cursor.clone(),
            discovery_cache: self.discovery_cache.clone(),
            profiled_store: self.profiled_store.clone(),
            scheduler: self.scheduler.clone(),
            poisoned: self.poisoned,
            fence: self.fence.clone(),
            source_tracker: self.source_tracker.clone(),
            source_watches: BTreeMap::new(),
            admission_observation: None,
            worker_claims: self.worker_claims.clone(),
            worker_submissions: BTreeMap::new(),
        }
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
        if self.journal.is_some() {
            ExecutionMode::Checkpointed
        } else {
            ExecutionMode::Ephemeral
        }
    }

    async fn open_configured(
        store: Arc<dyn CoordinationStore>,
        journal: Option<Arc<dyn Journal>>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        validate_configuration(&configuration)?;
        let storage_id = store.initialize(&configuration).await?;
        let journal_len = if let Some(journal) = &journal {
            journal.len().await?
        } else {
            0
        };
        let mut engine = Self {
            store,
            journal,
            configuration,
            executions: BTreeMap::new(),
            discovery_cursor: None,
            discovery_cache: None,
            profiled_store: None,
            scheduler: Scheduler::new(policy),
            poisoned: false,
            fence: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            source_tracker: None,
            source_watches: BTreeMap::new(),
            admission_observation: None,
            worker_claims: BTreeSet::new(),
            worker_submissions: BTreeMap::new(),
        };
        if engine.journal.is_none() {
            return Ok(engine);
        }
        if journal_len == 0 {
            engine
                .append(JournalEvent::Initialized {
                    storage_id,
                    configuration: engine.configuration.clone(),
                })
                .await?;
        } else {
            let expected = JournalEvent::Initialized {
                storage_id,
                configuration: engine.configuration.clone(),
            };
            // The exclusive writer never retries an ambiguous append. Replay
            // follows frame boundaries and retains only live task identities;
            // generated IDs are a writer contract, not a historical lookup job.
            let mut offset = 0;
            let mut replayed = 0;
            while replayed < journal_len {
                let limit = (journal_len - replayed).min(RECOVERY_PAGE_ENTRIES as u64) as usize;
                let page = engine
                    .journal
                    .as_ref()
                    .expect("checkpointed journal")
                    .read(offset, limit)
                    .await?;
                let entries = page.entries;
                if entries.is_empty() || entries.len() > limit || page.next_offset <= offset {
                    return invalid("journal returned an invalid recovery page");
                }
                if replayed == 0 && entries[0].event != expected {
                    return invalid("journal belongs to another database or configuration");
                }
                let page_len = entries.len() as u64;
                for (index, entry) in entries.into_iter().enumerate() {
                    match entry.event {
                        JournalEvent::Initialized { .. } if replayed == 0 && index == 0 => {}
                        JournalEvent::Initialized { .. } => {
                            return invalid("duplicate initialization");
                        }
                        JournalEvent::TaskCreated(task) => {
                            engine.validate_task(&task)?;
                            if engine.executions.contains_key(&task.id)
                                || engine
                                    .executions
                                    .values()
                                    .any(|execution| execution.batch_id == task.id)
                                || engine.executions.len() >= MAX_ACTIVE_TASKS
                                || engine.slot_in_flight(
                                    &task.entity,
                                    &task.record_lifetime,
                                    &task.kind,
                                )
                            {
                                return invalid(
                                    "duplicate live task identity, recovered capacity exceeded, or occupied execution slot",
                                );
                            }
                            engine.executions.insert(
                                task.id.clone(),
                                Execution {
                                    batch_id: task.id.clone(),
                                    input_index: 0,
                                    task,
                                    continuation: None,
                                    outcome: None,
                                },
                            );
                        }
                        JournalEvent::TaskBatchCreated(batch) => {
                            engine.validate_batch(&batch)?;
                            if engine
                                .executions
                                .values()
                                .any(|execution| execution.batch_id == batch.id)
                                || engine.executions.len().saturating_add(batch.inputs.len())
                                    > MAX_ACTIVE_TASKS
                            {
                                return invalid(
                                    "duplicate active task batch or recovered input capacity exceeded",
                                );
                            }
                            for (input_index, task) in batch.inputs.into_iter().enumerate() {
                                if engine.executions.contains_key(&task.id)
                                    || engine.slot_in_flight(
                                        &task.entity,
                                        &task.record_lifetime,
                                        &task.kind,
                                    )
                                {
                                    return invalid(
                                        "duplicate input identity or occupied batch input slot",
                                    );
                                }
                                engine.executions.insert(
                                    task.id.clone(),
                                    Execution {
                                        task,
                                        continuation: None,
                                        outcome: None,
                                        batch_id: batch.id.clone(),
                                        input_index,
                                    },
                                );
                            }
                        }
                        JournalEvent::InputProgress {
                            task_id,
                            continuation,
                        } => {
                            let execution =
                                engine.executions.get_mut(&task_id).ok_or_else(|| {
                                    Error::Invalid("progress for unknown input".into())
                                })?;
                            if execution.outcome.is_some()
                                || !matches!(execution.task.kind, WorkKind::Resolve { .. })
                                || continuation.is_empty()
                                || continuation.len() > 64 * 1024
                                || execution.continuation.as_ref() == Some(&continuation)
                            {
                                return invalid("invalid or repeated input progress");
                            }
                            execution.continuation = Some(continuation);
                        }
                        JournalEvent::InputCompleted { task_id, outcome } => {
                            let execution =
                                engine.executions.get_mut(&task_id).ok_or_else(|| {
                                    Error::Invalid("completion for unknown task".into())
                                })?;
                            if execution.outcome.is_some()
                                || !outcome_matches(&execution.task.kind, &outcome)
                            {
                                return invalid("invalid or repeated completion");
                            }
                            execution.outcome = Some(outcome);
                        }
                        JournalEvent::Reconciled { task_id } => {
                            let execution =
                                engine.executions.remove(&task_id).ok_or_else(|| {
                                    Error::Invalid("reconciliation for unknown task".into())
                                })?;
                            if execution.outcome.is_none() {
                                return invalid("reconciliation before completion");
                            }
                        }
                    }
                }
                replayed += page_len;
                offset = page.next_offset;
            }
        }
        engine.reconcile().await?;
        Ok(engine)
    }

    pub async fn ingest(&mut self, change: Change) -> Result<()> {
        self.ready()?;
        self.project(&change.entity)?;
        self.merge_demand(
            &change.entity,
            Bounds::at(change.changed_at),
            &change.metadata,
            None,
        )
        .await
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
            .map(|(batch, state)| {
                let task = batch.inputs.into_iter().next().expect("nonempty plan");
                states.insert(task.id.clone(), state);
                task
            })
            .collect();
        if self.journal.is_none() {
            for task in &tasks {
                self.scheduler = states.remove(&task.id).expect("planned state");
                self.executions.insert(
                    task.id.clone(),
                    Execution {
                        batch_id: task.id.clone(),
                        input_index: 0,
                        task: task.clone(),
                        continuation: None,
                        outcome: None,
                    },
                );
            }
            return Ok(tasks);
        }
        for entries in journal_batches(tasks.iter().cloned().map(JournalEvent::TaskCreated))? {
            self.append_entries(&entries).await?;
            for entry in entries {
                if let JournalEvent::TaskCreated(task) = entry.event {
                    self.scheduler = states.remove(&task.id).expect("planned state");
                    self.executions.insert(
                        task.id.clone(),
                        Execution {
                            batch_id: task.id.clone(),
                            input_index: 0,
                            task,
                            continuation: None,
                            outcome: None,
                        },
                    );
                }
            }
        }
        Ok(tasks)
    }

    async fn observed_scan(
        &self,
        after: Option<&str>,
        limit: usize,
        purpose: &'static str,
        mut report: Option<&mut Admission>,
    ) -> Result<Vec<EntityState>> {
        let started = observations::active().map(|o| o.now());
        let result = if purpose == "admission"
            && let Some(cache) = &self.discovery_cache
        {
            cache
                .store
                .scan_with_profile(&cache.handle, None, limit)
                .await
        } else {
            self.store.scan_pending(after, limit).await
        };
        if let Some(o) = observations::active() {
            let rows = result.as_ref().map_or(0, Vec::len);
            let duration = o.now() - started.unwrap();
            o.count(
                if purpose == "admission" {
                    "admission_scan_calls"
                } else {
                    "idle_scan_calls"
                },
                1,
            );
            o.count(
                if purpose == "admission" {
                    "admission_scan_rows"
                } else {
                    "idle_scan_rows"
                },
                rows as u64,
            );
            o.count(
                if rows == 0 {
                    "empty_scan_calls"
                } else {
                    "nonempty_scan_calls"
                },
                1,
            );
            o.span("scan_ns", duration);
            let scan = serde_json::json!({"context":observations::context(),"purpose":purpose,
                "start_ns":started,"end_ns":o.now(),"rows":rows,"after":after,
                "last_returned":result.as_ref().ok().and_then(|r|r.last()).map(|r|r.entity.key()),
                "failed":result.is_err()});
            if let Some(report) = &mut report {
                report.scans.push(scan.clone());
            }
            o.event(
                "scan",
                o.sampled(observations::context().refill) || duration >= 200_000_000,
                || scan,
            );
        }
        result
    }

    async fn discover_candidates(
        &mut self,
        now: Timestamp,
        report: &mut Option<Admission>,
    ) -> Result<Vec<Task>> {
        self.ready()?;
        let capacity = MAX_ACTIVE_TASKS;
        if let Some(cache) = &self.discovery_cache {
            cache
                .profile
                .update(now, self.executions.values().map(|e| &e.task));
            cache.handle.refresh();
            self.discovery_cursor = None;
        }
        let mut states = self
            .observed_scan(
                self.discovery_cursor.as_deref(),
                DISCOVERY_WINDOW,
                "admission",
                report.as_mut(),
            )
            .await?;
        if states.is_empty() && self.discovery_cursor.is_some() {
            self.discovery_cursor = None;
            add(report, "cursor_wraps", 1);
            if let Some(o) = observations::active() {
                o.cursor_wrap();
            }
            states = self
                .observed_scan(None, DISCOVERY_WINDOW, "admission", report.as_mut())
                .await?;
        }
        if states.is_empty() {
            self.discovery_cursor = None;
            return Ok(Vec::new());
        }
        let mut tasks = Vec::new();
        for candidate in states {
            add(report, "discovery_processed_rows", 1);
            let discovered = self.candidates_from_state(&candidate, now, report, false)?;
            add(
                report,
                "discovery_candidate_cap_excluded",
                discovered.len().saturating_sub(capacity - tasks.len()),
            );
            tasks.extend(discovered.into_iter().take(capacity - tasks.len()));
            if self.discovery_cache.is_none() {
                self.discovery_cursor = Some(candidate.entity.key());
            }
            add(report, "cursor_advances", 1);
            if tasks.len() == capacity {
                break;
            }
        }
        Ok(tasks)
    }

    // Discovery values are provisional hints. Only selected entities are read
    // authoritatively before their inputs become live execution responsibilities.
    fn candidates_from_state(
        &self,
        state: &EntityState,
        now: Timestamp,
        report: &mut Option<Admission>,
        validation: bool,
    ) -> Result<Vec<Task>> {
        let project = self.project(&state.entity)?;
        let mut kinds = Vec::new();
        for rule in &self.configuration.rules {
            let Some(demand) = state.impacts.get(&rule.id) else {
                continue;
            };
            if let Some(bounds) = demand.bounds {
                add(
                    report,
                    if validation {
                        "validation_slots"
                    } else {
                        "discovery_slots"
                    },
                    1,
                );
                kinds.push((
                    bounds.earliest,
                    bounds,
                    WorkKind::Resolve {
                        rule: rule.clone(),
                        revision: demand.revision,
                        subscriptions: demand.subscriptions.clone(),
                    },
                ));
            }
        }
        for subscription in &project.subscriptions {
            let Some(demand) = state.refreshes.get(&subscription.id) else {
                continue;
            };
            if let Some(bounds) = demand.bounds {
                add(
                    report,
                    if validation {
                        "validation_slots"
                    } else {
                        "discovery_slots"
                    },
                    1,
                );
                let eligible_at = bounds
                    .latest
                    .saturating_add(subscription.view.stability_period)
                    .min(
                        bounds
                            .earliest
                            .saturating_add(subscription.view.max_latency),
                    );
                if eligible_at <= now {
                    kinds.push((
                        eligible_at,
                        bounds,
                        WorkKind::Refresh {
                            subscription: subscription.clone(),
                        },
                    ));
                } else {
                    add(
                        report,
                        if validation {
                            "validation_ineligible"
                        } else {
                            "discovery_ineligible"
                        },
                        1,
                    );
                }
            }
        }
        kinds.sort_by_key(|(eligible_at, _, _)| *eligible_at);
        let mut tasks = Vec::new();
        for (eligible_at, bounds, kind) in kinds {
            let occupied = self.slot_in_flight(&state.entity, &state.version.lifetime, &kind);
            if !validation && let Some(o) = observations::active() {
                o.visit(state, &kind, bounds.latest, occupied);
            }
            if occupied {
                add(
                    report,
                    if validation {
                        "validation_occupied"
                    } else {
                        "discovery_occupied"
                    },
                    1,
                );
                continue;
            }
            add(
                report,
                if validation {
                    "validation_candidates"
                } else {
                    "discovery_candidates"
                },
                1,
            );
            let task = Task {
                id: Uuid::new_v4().to_string(),
                entity: state.entity.clone(),
                record_lifetime: state.version.lifetime.clone(),
                bounds,
                metadata: state.metadata.clone(),
                kind,
                created_at: now,
                eligible_at,
            };
            if let Some(o) = observations::active() {
                o.task(
                    if validation {
                        "validated"
                    } else {
                        "discovered"
                    },
                    &task,
                );
            }
            tasks.push(task);
            if tasks.len() == MAX_ACTIVE_TASKS {
                break;
            }
        }
        Ok(tasks)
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
            .map(|(batch, state)| {
                states.insert(batch.id.clone(), state);
                batch
            })
            .collect();
        if self.journal.is_none() {
            for batch in &batches {
                self.scheduler = states.remove(&batch.id).expect("planned state");
                for (input_index, task) in batch.inputs.iter().enumerate() {
                    self.executions.insert(
                        task.id.clone(),
                        Execution {
                            task: task.clone(),
                            continuation: None,
                            outcome: None,
                            batch_id: batch.id.clone(),
                            input_index,
                        },
                    );
                }
            }
            return Ok(batches);
        }
        for entries in journal_batches(batches.iter().cloned().map(JournalEvent::TaskBatchCreated))?
        {
            self.append_entries(&entries).await?;
            for entry in entries {
                if let JournalEvent::TaskBatchCreated(batch) = entry.event {
                    self.scheduler = states.remove(&batch.id).expect("planned state");
                    for (input_index, task) in batch.inputs.into_iter().enumerate() {
                        self.executions.insert(
                            task.id.clone(),
                            Execution {
                                task,
                                continuation: None,
                                outcome: None,
                                batch_id: batch.id.clone(),
                                input_index,
                            },
                        );
                    }
                }
            }
        }
        Ok(batches)
    }

    async fn plan_admission(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
        total_bytes: usize,
    ) -> Result<Vec<(TaskBatch, Scheduler)>> {
        let mut report = observations::active().map(|_| Admission {
            limit: "candidates_exhausted",
            ..Default::default()
        });
        let result = self
            .plan_admission_observed(
                now,
                max_batches,
                max_inputs,
                max_bytes,
                total_bytes,
                &mut report,
            )
            .await;
        if let Some(report) = &report {
            report.publish();
        }
        self.admission_observation = report;
        result
    }

    async fn plan_admission_observed(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
        mut total_bytes: usize,
        report: &mut Option<Admission>,
    ) -> Result<Vec<(TaskBatch, Scheduler)>> {
        let mut capacity = MAX_ACTIVE_TASKS.saturating_sub(self.executions.len());
        if capacity == 0 || max_batches == 0 {
            if let Some(report) = report {
                report.limit = "input_or_task_capacity";
            }
            return Ok(Vec::new());
        }
        // Lookahead is independent of free input slots: a tight capacity limit
        // must not force selection of whichever class occurs first by row key.
        let mut candidates = Candidates::new();
        for task in self.discover_candidates(now, report).await? {
            candidates
                .entry(Scheduler::key(&task)?)
                .or_default()
                .push(task);
        }
        for inputs in candidates.values_mut() {
            inputs.sort_by(|a, b| {
                (a.bounds.earliest, &a.entity).cmp(&(b.bounds.earliest, &b.entity))
            });
        }
        let durable_budget = if self.journal.is_some() {
            MAX_JOURNAL_BATCH_BYTES.saturating_sub(task_batch_envelope_bytes()?)
        } else {
            MAX_JOURNAL_BATCH_BYTES
        };
        let byte_limit = max_bytes.min(durable_budget);
        let mut scheduler = self.scheduler.clone();
        let mut plans = Vec::new();
        let mut validated = BTreeSet::new();
        while plans.len() < max_batches && capacity > 0 {
            let Some(key) = scheduler.select(&candidates, now) else {
                break;
            };
            let empty_bytes = serde_json::to_vec(&TaskBatch {
                id: Uuid::nil().to_string(),
                inputs: Vec::new(),
            })?
            .len();
            let mut provisional_bytes = empty_bytes;
            let mut provisional_count = 0;
            for task in candidates[&key].iter().take(max_inputs.min(capacity)) {
                let next = provisional_bytes
                    .saturating_add(serde_json::to_vec(task)?.len())
                    .saturating_add(usize::from(provisional_count > 0));
                if provisional_count > 0 && (next > byte_limit || next > total_bytes) {
                    break;
                }
                if next > total_bytes && next <= byte_limit {
                    if let Some(report) = report {
                        report.limit = "ready_bytes";
                    }
                    add(
                        report,
                        "packing_remaining_candidates",
                        candidates.values().map(Vec::len).sum(),
                    );
                    return Ok(plans);
                }
                provisional_count += 1;
                provisional_bytes = next;
                if next > byte_limit {
                    break;
                }
            }
            let entities: Vec<_> = candidates[&key]
                .iter()
                .take(provisional_count)
                .filter(|input| !validated.contains(&input.entity))
                .map(|input| input.entity.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            if !entities.is_empty() {
                if let Some(tracker) = &self.source_tracker {
                    for entity in &entities {
                        self.source_watches
                            .entry(entity.clone())
                            .or_insert_with(|| tracker.watch(entity));
                    }
                }
                add(report, "validation_entities", entities.len());
                let records = self.read_selected(&entities).await?;
                self.ready()?;
                if records.len() != entities.len() {
                    return invalid("multi_get returned invalid result count");
                }
                let selected: BTreeSet<_> = entities.iter().cloned().collect();
                let previous: Vec<_> = if report.is_some() {
                    candidates
                        .values()
                        .flatten()
                        .filter(|input| selected.contains(&input.entity))
                        .cloned()
                        .collect()
                } else {
                    Vec::new()
                };
                add(report, "validation_replaced_provisional", previous.len());
                candidates.retain(|_, inputs| {
                    inputs.retain(|input| !selected.contains(&input.entity));
                    !inputs.is_empty()
                });
                let mut count: usize = candidates.values().map(Vec::len).sum();
                for (entity, record) in entities.into_iter().zip(records) {
                    validated.insert(entity.clone());
                    if let Some(record) = record {
                        if record.entity != entity {
                            return invalid("multi_get returned an unrelated entity");
                        }
                        let fresh = self.candidates_from_state(&record, now, report, true)?;
                        add(
                            report,
                            "validation_stale_or_missing",
                            previous
                                .iter()
                                .filter(|old| {
                                    old.entity == entity
                                        && !fresh.iter().any(|new| {
                                            new.record_lifetime == old.record_lifetime
                                                && new.kind == old.kind
                                                && new.bounds == old.bounds
                                                && new.metadata == old.metadata
                                        })
                                })
                                .count(),
                        );
                        for task in fresh {
                            if count == MAX_ACTIVE_TASKS {
                                break;
                            }
                            candidates
                                .entry(Scheduler::key(&task)?)
                                .or_default()
                                .push(task);
                            count += 1;
                        }
                    } else {
                        add(report, "validation_missing_entities", 1);
                        add(
                            report,
                            "validation_stale_or_missing",
                            previous.iter().filter(|old| old.entity == entity).count(),
                        );
                    }
                }
                for inputs in candidates.values_mut() {
                    inputs.sort_by(|a, b| {
                        (a.bounds.earliest, &a.entity).cmp(&(b.bounds.earliest, &b.entity))
                    });
                }
                // Recompute policy selection after changed priorities, missing
                // demand or new eligibility; an entity is validated once per call.
                continue;
            }
            let inputs = candidates.get_mut(&key).expect("selected group");
            let mut batch = TaskBatch {
                id: Uuid::new_v4().to_string(),
                inputs: Vec::new(),
            };
            let mut bytes = serde_json::to_vec(&batch)?.len();
            let mut take = 0;
            for task in inputs.iter().take(max_inputs.min(capacity)) {
                let next = bytes
                    .saturating_add(serde_json::to_vec(task)?.len())
                    .saturating_add(usize::from(take > 0));
                if next > byte_limit {
                    if take == 0 {
                        return invalid("one frozen task input cannot fit the batch byte limit");
                    }
                    break;
                }
                if next > total_bytes {
                    if take == 0 {
                        if let Some(report) = report {
                            report.limit = "ready_bytes";
                        }
                        add(
                            report,
                            "packing_remaining_candidates",
                            candidates.values().map(Vec::len).sum(),
                        );
                        return Ok(plans);
                    }
                    break;
                }
                bytes = next;
                take += 1;
            }
            batch.inputs.extend(inputs.drain(..take));
            add(report, "planned_inputs", take);
            add(report, "planned_tasks", 1);
            total_bytes -= bytes;
            capacity -= take;
            if inputs.is_empty() {
                candidates.remove(&key);
            }
            scheduler.admitted(key);
            plans.push((batch, scheduler.clone()));
        }
        add(
            report,
            "packing_remaining_candidates",
            candidates.values().map(Vec::len).sum(),
        );
        if let Some(report) = report {
            if capacity == 0 {
                report.limit = "live_input_capacity";
            } else if plans.len() == max_batches {
                report.limit = "task_target";
            }
        }
        Ok(plans)
    }

    async fn read_selected(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        let mut pending = vec![entities];
        let mut records = Vec::with_capacity(entities.len());
        while let Some(keys) = pending.pop() {
            if let Some(o) = observations::active() {
                o.count("validation_read_calls", 1);
                o.count("validation_read_items", keys.len() as u64);
            }
            match self.store.multi_get(keys).await {
                Err(Error::ReadBatchTooLarge) if keys.len() > 1 => {
                    let (left, right) = keys.split_at(keys.len() / 2);
                    pending.push(right);
                    pending.push(left);
                }
                result => {
                    let values = result?;
                    if values.len() != keys.len()
                        || keys.iter().zip(&values).any(|(key, value)| {
                            value.as_ref().is_some_and(|record| &record.entity != key)
                        })
                    {
                        return invalid("multi_get returned invalid identities or count");
                    }
                    records.extend(values);
                }
            }
            self.ready()?;
        }
        Ok(records)
    }

    pub fn batches(&self) -> Vec<TaskBatch> {
        self.batches_excluding(&BTreeSet::new())
    }

    pub(crate) fn batches_excluding(&self, excluded: &BTreeSet<String>) -> Vec<TaskBatch> {
        if self.ready().is_err() {
            return Vec::new();
        }
        let mut groups = BTreeMap::<String, Vec<&Execution>>::new();
        for execution in self.executions.values().filter(|execution| {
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
        self.executions
            .values()
            .map(|execution| execution.batch_id.clone())
            .collect()
    }

    /// Unfinished inputs only; journaled outcomes awaiting reconciliation are
    /// deliberately excluded from worker dispatch.
    pub fn tasks(&self) -> Vec<Task> {
        if self.poisoned {
            return Vec::new();
        }
        self.executions
            .values()
            .filter(|e| e.outcome.is_none())
            .map(|e| e.task.clone())
            .collect()
    }

    /// Includes completed inputs whose reconciliation marker is not durable yet.
    pub fn has_task(&self, task_id: &str) -> bool {
        self.executions.contains_key(task_id)
    }

    pub fn active_task_count(&self) -> usize {
        self.executions.len()
    }

    pub fn continuation(&self, task_id: &str) -> Option<String> {
        self.executions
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
                .executions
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
                    subscriptions: prepared[input]
                        .subscriptions
                        .as_ref()
                        .expect("resolver subscriptions")
                        .clone(),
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
            } else if self.journal.is_none() {
                self.executions
                    .get_mut(result.id())
                    .expect("validated input")
                    .continuation = prepared[input].continuation.clone();
            } else {
                progress.push(JournalEvent::InputProgress {
                    task_id: result.id().to_string(),
                    continuation: prepared[input]
                        .continuation
                        .clone()
                        .expect("nonfinal cursor"),
                });
            }
        }
        // Acknowledged progress is recoverable only after its targets and this
        // checkpoint are durable. Ephemeral append_entries performs no I/O.
        for entries in journal_batches(progress)? {
            self.append_entries(&entries).await?;
            for entry in entries {
                if let JournalEvent::InputProgress {
                    task_id,
                    continuation,
                } = entry.event
                {
                    self.executions
                        .get_mut(&task_id)
                        .expect("validated input")
                        .continuation = Some(continuation);
                }
            }
        }
        if self.journal.is_none() {
            for (task_id, outcome) in completions {
                self.executions
                    .get_mut(&task_id)
                    .expect("validated input")
                    .outcome = Some(outcome);
            }
        } else {
            for entries in journal_batches(
                completions
                    .into_iter()
                    .map(|(task_id, outcome)| JournalEvent::InputCompleted { task_id, outcome }),
            )? {
                self.append_entries(&entries).await?;
                for entry in entries {
                    if let JournalEvent::InputCompleted { task_id, outcome } = entry.event {
                        self.executions
                            .get_mut(&task_id)
                            .expect("validated task")
                            .outcome = Some(outcome);
                    }
                }
            }
        }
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
        let outcomes = self.apply_mutations(&groups, retry_unknown).await?;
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
        for execution in self.executions.values() {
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
        let outcomes = self.apply_mutations(&groups, retry_unknown).await?;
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
        if self.journal.is_none() {
            for task_id in settled {
                self.executions.remove(&task_id);
            }
            return Ok(failures);
        }
        for entries in journal_batches(
            settled
                .into_iter()
                .map(|task_id| JournalEvent::Reconciled { task_id }),
        )? {
            self.append_entries(&entries).await?;
            for entry in entries {
                if let JournalEvent::Reconciled { task_id } = entry.event {
                    self.executions.remove(&task_id);
                }
            }
        }
        Ok(failures)
    }

    async fn apply_mutations(
        &self,
        groups: &[MutationGroup],
        retry_unknown: bool,
    ) -> Result<Vec<Option<Error>>> {
        let mut statuses: Vec<_> = groups
            .iter()
            .map(|_| MutationStatus::Pending(None))
            .collect();
        for _ in 0..MUTATION_ATTEMPTS {
            self.ready()?;
            let mut writes = Vec::new();
            let mut indices = Vec::new();
            let mut bytes = 0usize;
            for (index, group) in groups.iter().enumerate() {
                if !matches!(statuses[index], MutationStatus::Pending(_)) {
                    continue;
                }
                let previous = match self.store.get(&group.entity).await {
                    Ok(state) => state,
                    Err(error) => {
                        statuses[index] = MutationStatus::Failed(error);
                        continue;
                    }
                };
                self.ready()?;
                let write = match self.build_mutation(group, previous) {
                    Ok(Some(write)) => write,
                    Ok(None) => {
                        statuses[index] = MutationStatus::Done;
                        continue;
                    }
                    Err(error) => {
                        statuses[index] = MutationStatus::Failed(error);
                        continue;
                    }
                };
                let size = serde_json::to_vec(&write)?.len();
                if size > MAX_CAS_BATCH_BYTES {
                    statuses[index] = MutationStatus::Failed(Error::Invalid(
                        "single conditional write exceeds 8 MiB".into(),
                    ));
                    continue;
                }
                if writes.len() == MAX_CAS_BATCH_ITEMS
                    || bytes.saturating_add(size) > MAX_CAS_BATCH_BYTES
                {
                    self.flush_mutations(&writes, &indices, &mut statuses, retry_unknown, groups)
                        .await?;
                    writes.clear();
                    indices.clear();
                    bytes = 0;
                }
                writes.push(write);
                indices.push(index);
                bytes += size;
            }
            self.flush_mutations(&writes, &indices, &mut statuses, retry_unknown, groups)
                .await?;
            if !statuses
                .iter()
                .any(|status| matches!(status, MutationStatus::Pending(_)))
            {
                break;
            }
        }
        Ok(statuses
            .into_iter()
            .map(|status| match status {
                MutationStatus::Done => None,
                MutationStatus::Pending(error) => Some(error.unwrap_or_else(|| {
                    Error::Backend("conditional write retry budget exhausted".into())
                })),
                MutationStatus::Failed(error) => Some(error),
            })
            .collect())
    }

    async fn flush_mutations(
        &self,
        writes: &[CasWrite],
        indices: &[usize],
        statuses: &mut [MutationStatus],
        retry_unknown: bool,
        groups: &[MutationGroup],
    ) -> Result<()> {
        if writes.is_empty() {
            return Ok(());
        }
        self.ready()?;
        let outcomes = self.store.compare_and_set_batch(writes).await;
        if let Some(tracker) = &self.source_tracker {
            for index in indices {
                if groups[*index]
                    .mutations
                    .iter()
                    .any(|mutation| matches!(mutation, Mutation::Demand { .. }))
                {
                    // Even a malformed acknowledgement can follow committed
                    // effects. Invalidate attempted demand writes before trusting
                    // the result shape or releasing their mutation scope.
                    tracker.invalidate(&groups[*index].entity);
                }
            }
        }
        self.ready()?;
        if outcomes.len() != writes.len() {
            return invalid("backend returned the wrong number of CAS outcomes");
        }
        for (index, outcome) in indices.iter().copied().zip(outcomes) {
            statuses[index] = match outcome {
                CasOutcome::Applied => MutationStatus::Done,
                CasOutcome::Conflict => MutationStatus::Pending(Some(Error::Backend(
                    "conditional write conflict; retry budget exhausted".into(),
                ))),
                CasOutcome::Unknown(error) if retry_unknown => MutationStatus::Pending(Some(error)),
                CasOutcome::Unknown(error) => MutationStatus::Failed(error),
            };
        }
        Ok(())
    }

    fn build_mutation(
        &self,
        group: &MutationGroup,
        previous: Option<EntityState>,
    ) -> Result<Option<CasWrite>> {
        let mut state = previous.clone();
        for mutation in &group.mutations {
            match mutation {
                Mutation::Demand {
                    bounds,
                    metadata,
                    subscriptions,
                } => {
                    if state.is_none() {
                        state = Some(new_state(&group.entity));
                    }
                    let current = state.as_mut().expect("target state");
                    self.merge_into(current, *bounds, metadata, Some(subscriptions))?;
                    if previous.is_none() && !current.has_pending() {
                        state = None;
                    }
                }
                Mutation::Reconcile {
                    lifetime,
                    kind,
                    outcome,
                } => {
                    if let Some(current) = state.as_mut()
                        && &current.version.lifetime == lifetime
                    {
                        reconcile_into(current, kind, outcome)?;
                    }
                }
            }
        }
        if state == previous {
            return Ok(None);
        }
        let Some(mut replacement) = state else {
            return Ok(None);
        };
        let expected = previous.map(|record| record.version);
        replacement.version.sequence = next(
            expected.as_ref().map_or(0, |version| version.sequence),
            "storage version",
        )?;
        Ok(Some(CasWrite {
            expected,
            replacement,
        }))
    }

    /// Check live tasks and the durable pending-demand projection.
    /// Concurrent upstream ingestion can of course create new work afterwards.
    pub async fn is_idle(&mut self) -> Result<bool> {
        self.ready()?;
        self.reconcile().await?;
        if !self.executions.is_empty() {
            return Ok(false);
        }
        Ok(self.observed_scan(None, 1, "idle", None).await?.is_empty())
    }

    async fn append(&mut self, event: JournalEvent) -> Result<()> {
        for entries in journal_batches(std::iter::once(event))? {
            self.append_entries(&entries).await?;
        }
        Ok(())
    }

    async fn append_entries(&mut self, entries: &[JournalEntry]) -> Result<()> {
        self.ready()?;
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        // Cancellation or an ambiguous append must not permit fresh decisions
        // against a journal prefix which this process has not reconstructed.
        self.poisoned = true;
        let positions = match journal.append_batch(entries).await {
            Ok(positions) => positions,
            Err(error) => {
                self.fence.store(true, std::sync::atomic::Ordering::SeqCst);
                return Err(error);
            }
        };
        if positions.len() != entries.len() || positions.windows(2).any(|pair| pair[0] >= pair[1]) {
            self.fence.store(true, std::sync::atomic::Ordering::SeqCst);
            return invalid("journal returned invalid batch positions; reopen required");
        }
        if self.fence.load(std::sync::atomic::Ordering::SeqCst) {
            return invalid("another journal operation failed; reopen required");
        }
        self.poisoned = false;
        Ok(())
    }

    pub(crate) fn ready(&self) -> Result<()> {
        if self.poisoned || self.fence.load(std::sync::atomic::Ordering::SeqCst) {
            invalid("engine requires reopen after interrupted or failed journal append")
        } else {
            Ok(())
        }
    }

    fn unfinished(&self, task_id: &str) -> Result<&Execution> {
        let execution = self
            .executions
            .get(task_id)
            .ok_or_else(|| Error::Invalid("unknown or settled task".into()))?;
        if execution.outcome.is_some() {
            return invalid("task already completed");
        }
        Ok(execution)
    }

    fn project(&self, entity: &EntityRef) -> Result<&Project> {
        self.configuration
            .projects
            .iter()
            .find(|p| p.id == entity.project_id && p.incarnation_id == entity.incarnation_id)
            .ok_or_else(|| Error::Invalid("unknown project or incarnation".into()))
    }

    fn slot_in_flight(&self, entity: &EntityRef, lifetime: &str, kind: &WorkKind) -> bool {
        self.executions.values().any(|e| {
            &e.task.entity == entity
                && e.task.record_lifetime == lifetime
                && same_slot(&e.task.kind, kind)
        })
    }

    fn validate_task(&self, task: &Task) -> Result<()> {
        let project = self.project(&task.entity)?;
        if task.bounds.earliest > task.bounds.latest
            || task.record_lifetime.is_empty()
            || task.id.is_empty()
        {
            return invalid("invalid frozen task identity/bounds");
        }
        validate_metadata(&task.metadata)?;
        match &task.kind {
            WorkKind::Resolve {
                rule,
                revision,
                subscriptions,
            } => {
                if *revision == 0
                    || rule.source_type != task.entity.entity_type
                    || !self.configuration.rules.contains(rule)
                    || subscriptions.is_empty()
                    || subscriptions
                        .iter()
                        .any(|s| !project.subscriptions.iter().any(|p| &p.id == s))
                {
                    return invalid("unknown frozen resolver contract/subscription");
                }
            }
            WorkKind::Refresh { subscription } => {
                if subscription.view.entity_type != task.entity.entity_type
                    || !project.subscriptions.contains(subscription)
                {
                    return invalid("unknown frozen refresh contract/subscription");
                }
            }
        }
        Ok(())
    }

    fn validate_batch(&self, batch: &TaskBatch) -> Result<()> {
        if batch.id.is_empty()
            || batch.inputs.is_empty()
            || batch.inputs.len() > MAX_CAS_BATCH_ITEMS
        {
            return invalid("invalid frozen task batch identity or membership");
        }
        let mut ids = BTreeSet::new();
        let mut slots = BTreeSet::new();
        for input in &batch.inputs {
            self.validate_task(input)?;
            if !ids.insert(&input.id) || !compatible_inputs(&batch.inputs[0], input) {
                return invalid("task batch has duplicate inputs or incompatible contracts");
            }
            let slot = match &input.kind {
                WorkKind::Resolve { rule, .. } => format!("resolve:{}", rule.id),
                WorkKind::Refresh { subscription } => format!("refresh:{}", subscription.id),
            };
            if !slots.insert((&input.entity, &input.record_lifetime, slot)) {
                return invalid("task batch repeats an entity work slot");
            }
        }
        Ok(())
    }

    async fn merge_demand(
        &self,
        entity: &EntityRef,
        bounds: Bounds,
        metadata: &Metadata,
        captured_subscriptions: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        validate_metadata(metadata)?;
        loop {
            self.ready()?;
            let previous = self.store.get(entity).await?;
            self.ready()?;
            let mut state = previous.clone().unwrap_or_else(|| new_state(entity));
            self.merge_into(&mut state, bounds, metadata, captured_subscriptions)?;
            if previous.as_ref() == Some(&state) || (previous.is_none() && !state.has_pending()) {
                return Ok(());
            }
            state.version.sequence = next(state.version.sequence, "storage version")?;
            let result = self
                .store
                .compare_and_set(previous.as_ref().map(|record| &record.version), &state)
                .await;
            if let Some(tracker) = &self.source_tracker {
                tracker.invalidate(entity);
            }
            match result {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(error) => return Err(error),
            }
        }
    }

    fn merge_into(
        &self,
        state: &mut EntityState,
        bounds: Bounds,
        metadata: &Metadata,
        captured_subscriptions: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        validate_metadata(metadata)?;
        let project = self.project(&state.entity)?;
        let selected: Vec<_> = project
            .subscriptions
            .iter()
            .filter(|subscription| {
                captured_subscriptions.is_none_or(|ids| ids.contains(&subscription.id))
            })
            .collect();
        let mut scopes = BTreeMap::<String, BTreeSet<String>>::new();
        let mut direct = Vec::new();
        for subscription in selected {
            if subscription.view.entity_type == state.entity.entity_type {
                direct.push(subscription.id.clone());
            }
            let reachable =
                reverse_reachable(&self.configuration.rules, &subscription.view.entity_type);
            for rule in &self.configuration.rules {
                if rule.source_type == state.entity.entity_type
                    && reachable.contains(&rule.target_type)
                {
                    scopes
                        .entry(rule.id.clone())
                        .or_default()
                        .insert(subscription.id.clone());
                }
            }
        }
        if scopes.is_empty() && direct.is_empty() {
            return Ok(());
        }
        let old_metadata = state.metadata.clone();
        for (key, values) in metadata {
            state
                .metadata
                .entry(key.clone())
                .or_default()
                .extend(values.iter().cloned());
        }
        validate_metadata(&state.metadata)?;
        let metadata_changed = state.metadata != old_metadata;
        for (rule, subscriptions) in &scopes {
            let demand = state
                .impacts
                .entry(rule.clone())
                .or_insert_with(|| ImpactDemand {
                    revision: 0,
                    bounds: None,
                    subscriptions: BTreeSet::new(),
                });
            let merged = demand
                .bounds
                .map_or(bounds, |current| current.merge(bounds));
            let old_subscriptions = demand.subscriptions.clone();
            demand.subscriptions.extend(subscriptions.iter().cloned());
            if demand.bounds != Some(merged)
                || old_subscriptions != demand.subscriptions
                || metadata_changed
            {
                demand.revision = next(demand.revision, "pending revision")?;
            }
            demand.bounds = Some(merged);
        }
        for subscription in &direct {
            let demand = state
                .refreshes
                .entry(subscription.clone())
                .or_insert(RefreshDemand {
                    bounds: None,
                    covered_through: None,
                });
            if demand
                .covered_through
                .is_none_or(|coverage| coverage <= bounds.latest)
            {
                let mut merged = demand
                    .bounds
                    .map_or(bounds, |current| current.merge(bounds));
                if let Some(coverage) = demand.covered_through {
                    merged.earliest = merged.earliest.max(coverage);
                }
                demand.bounds = Some(merged);
            }
        }
        if metadata_changed {
            for (rule, demand) in &mut state.impacts {
                if !scopes.contains_key(rule) && demand.bounds.is_some() {
                    demand.revision = next(demand.revision, "pending revision")?;
                }
            }
        }
        Ok(())
    }
}

fn new_state(entity: &EntityRef) -> EntityState {
    EntityState {
        entity: entity.clone(),
        version: Version {
            lifetime: Uuid::new_v4().to_string(),
            sequence: 0,
        },
        metadata: Metadata::new(),
        impacts: BTreeMap::new(),
        refreshes: BTreeMap::new(),
    }
}

fn reconcile_into(state: &mut EntityState, kind: &WorkKind, outcome: &Outcome) -> Result<()> {
    match (kind, outcome) {
        (
            WorkKind::Resolve {
                rule,
                revision,
                subscriptions,
            },
            Outcome::Resolved,
        ) => {
            if let Some(demand) = state.impacts.get_mut(&rule.id)
                && demand.revision == *revision
                && &demand.subscriptions == subscriptions
            {
                demand.bounds = None;
                demand.subscriptions.clear();
            }
        }
        (WorkKind::Refresh { subscription }, Outcome::Refreshed { covered_through }) => {
            if let Some(demand) = state.refreshes.get_mut(&subscription.id) {
                let coverage = demand.covered_through.unwrap_or(0).max(*covered_through);
                demand.covered_through = Some(coverage);
                if let Some(bounds) = demand.bounds {
                    demand.bounds = if coverage > bounds.latest {
                        None
                    } else {
                        Some(Bounds {
                            earliest: bounds.earliest.max(coverage),
                            latest: bounds.latest,
                        })
                    };
                }
            }
        }
        _ => return invalid("outcome does not match frozen work"),
    }
    Ok(())
}

fn journal_batches(
    events: impl IntoIterator<Item = JournalEvent>,
) -> Result<Vec<Vec<JournalEntry>>> {
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut bytes = 0usize;
    for event in events {
        let entry = JournalEntry {
            id: Uuid::new_v4().to_string(),
            event,
        };
        let size = serde_json::to_vec(&entry)?.len();
        if size > MAX_JOURNAL_BATCH_BYTES {
            return invalid("single journal entry exceeds 8 MiB");
        }
        if batch.len() == MAX_JOURNAL_BATCH_ITEMS
            || bytes.saturating_add(size) > MAX_JOURNAL_BATCH_BYTES
        {
            batches.push(std::mem::take(&mut batch));
            bytes = 0;
        }
        batch.push(entry);
        bytes += size;
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    Ok(batches)
}

fn task_batch_envelope_bytes() -> Result<usize> {
    let batch = TaskBatch {
        id: Uuid::nil().to_string(),
        inputs: Vec::new(),
    };
    let body_bytes = serde_json::to_vec(&batch)?.len();
    let entry = JournalEntry {
        id: Uuid::nil().to_string(),
        event: JournalEvent::TaskBatchCreated(batch),
    };
    Ok(serde_json::to_vec(&entry)?.len() - body_bytes)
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

fn compatible_inputs(left: &Task, right: &Task) -> bool {
    if left.entity.project_id != right.entity.project_id
        || left.entity.incarnation_id != right.entity.incarnation_id
        || left.entity.source_system != right.entity.source_system
        || left.entity.entity_type != right.entity.entity_type
    {
        return false;
    }
    match (&left.kind, &right.kind) {
        (WorkKind::Resolve { rule: left, .. }, WorkKind::Resolve { rule: right, .. }) => {
            left == right
        }
        (
            WorkKind::Refresh { subscription: left },
            WorkKind::Refresh {
                subscription: right,
            },
        ) => left == right,
        _ => false,
    }
}

fn same_slot(left: &WorkKind, right: &WorkKind) -> bool {
    match (left, right) {
        (WorkKind::Resolve { rule: l, .. }, WorkKind::Resolve { rule: r, .. }) => l.id == r.id,
        (WorkKind::Refresh { subscription: l }, WorkKind::Refresh { subscription: r }) => {
            l.id == r.id
        }
        _ => false,
    }
}

fn outcome_matches(kind: &WorkKind, outcome: &Outcome) -> bool {
    matches!(
        (kind, outcome),
        (WorkKind::Resolve { .. }, Outcome::Resolved)
            | (WorkKind::Refresh { .. }, Outcome::Refreshed { .. })
    )
}

fn reverse_reachable(rules: &[Rule], target: &str) -> BTreeSet<String> {
    let mut reachable = BTreeSet::from([target.to_string()]);
    loop {
        let before = reachable.len();
        for rule in rules {
            if reachable.contains(&rule.target_type) {
                reachable.insert(rule.source_type.clone());
            }
        }
        if reachable.len() == before {
            return reachable;
        }
    }
}

fn validate_metadata(metadata: &Metadata) -> Result<()> {
    if serde_json::to_vec(metadata)?.len() > MAX_METADATA_BYTES {
        return invalid("routing metadata exceeds 1 MiB limit");
    }
    Ok(())
}

fn validate_configuration(configuration: &Configuration) -> Result<()> {
    let mut rules = BTreeSet::new();
    for rule in &configuration.rules {
        if rule.id.is_empty()
            || rule.contract.is_empty()
            || rule.source_type.is_empty()
            || rule.target_type.is_empty()
            || !rules.insert(&rule.id)
        {
            return invalid("rules need unique IDs and nonempty contracts/types");
        }
    }
    let mut projects = BTreeSet::new();
    for project in &configuration.projects {
        if project.id.is_empty()
            || project.incarnation_id.is_empty()
            || !projects.insert(&project.id)
        {
            return invalid("projects need unique IDs and nonempty incarnations");
        }
        let mut subscriptions = BTreeSet::new();
        let mut views = BTreeSet::new();
        for subscription in &project.subscriptions {
            if subscription.id.is_empty()
                || !subscriptions.insert(&subscription.id)
                || subscription.view.id.is_empty()
                || !views.insert(&subscription.view.id)
                || subscription.view.version == 0
                || subscription.view.contract.is_empty()
                || subscription.view.entity_type.is_empty()
            {
                return invalid("invalid or duplicate subscription/view contract");
            }
        }
    }
    Ok(())
}

fn next(value: u64, label: &str) -> Result<u64> {
    value
        .checked_add(1)
        .ok_or_else(|| Error::Invalid(format!("{label} exhausted")))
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
        let mut engine = Engine::open_ephemeral(store.clone(), commerce_configuration())
            .await
            .unwrap();
        assert!(engine.discovery_cache.is_none());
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
            assert!(engine.discovery_cache.is_some());
            engine.configure_discovery_cache(None).unwrap();
            assert!(Arc::ptr_eq(&engine.store, &store));
            assert!(engine.discovery_cache.is_none());
            assert!(engine.profiled_store.is_none());
        }
        engine.configure_discovery_cache(None).unwrap();
        assert!(Arc::ptr_eq(&engine.store, &store));
    }
}
