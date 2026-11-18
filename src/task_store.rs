//! Execution-state ownership and mode-specific persistence.
//!
//! The controller supplies ordered transitions after their external effects are
//! durable. This store owns live input state, checkpoint replay, append fencing,
//! and the transition from an acknowledged journal chunk into live memory.
use crate::engine::MAX_ACTIVE_TASKS;
use crate::ingestion::validate_metadata;
use crate::{
    Configuration, EntityRef, Error, ExecutionMode, Journal, JournalEntry, JournalEvent,
    MAX_CAS_BATCH_ITEMS, MAX_JOURNAL_BATCH_BYTES, MAX_JOURNAL_BATCH_ITEMS, Outcome, Project,
    Result, Task, TaskBatch, WorkKind,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use uuid::Uuid;

const RECOVERY_PAGE_ENTRIES: usize = 64;

#[derive(Clone)]
pub(crate) struct Execution {
    pub(crate) task: Task,
    pub(crate) continuation: Option<String>,
    pub(crate) outcome: Option<Outcome>,
    pub(crate) batch_id: String,
    pub(crate) input_index: usize,
}

pub(crate) struct TaskStore {
    executions: BTreeMap<String, Execution>,
    journal: Option<Arc<dyn Journal>>,
    configuration: Arc<Configuration>,
    poisoned: bool,
    fence: Arc<AtomicBool>,
}

impl TaskStore {
    pub(crate) async fn open(
        journal: Option<Arc<dyn Journal>>,
        configuration: &Configuration,
        storage_id: String,
    ) -> Result<Self> {
        let mut store = Self {
            executions: BTreeMap::new(),
            journal,
            configuration: Arc::new(configuration.clone()),
            poisoned: false,
            fence: Arc::new(AtomicBool::new(false)),
        };
        let Some(journal) = store.journal.clone() else {
            return Ok(store);
        };
        let length = journal.len().await?;
        let expected = JournalEvent::Initialized {
            storage_id,
            configuration: configuration.clone(),
        };
        if length == 0 {
            for entries in journal_batches(std::iter::once(expected))? {
                store.append_entries(&entries).await?;
            }
            return Ok(store);
        }
        let mut offset = 0;
        let mut replayed = 0;
        while replayed < length {
            let limit = (length - replayed).min(RECOVERY_PAGE_ENTRIES as u64) as usize;
            let page = journal.read(offset, limit).await?;
            if page.entries.is_empty() || page.entries.len() > limit || page.next_offset <= offset {
                return invalid("journal returned an invalid recovery page");
            }
            if replayed == 0 && page.entries[0].event != expected {
                return invalid("journal belongs to another database or configuration");
            }
            let count = page.entries.len() as u64;
            for (index, entry) in page.entries.into_iter().enumerate() {
                if replayed == 0 && index == 0 {
                    continue;
                }
                store.apply_event(entry.event)?;
            }
            replayed += count;
            offset = page.next_offset;
        }
        Ok(store)
    }

    pub(crate) fn execution_mode(&self) -> ExecutionMode {
        if self.journal.is_some() {
            ExecutionMode::Checkpointed
        } else {
            ExecutionMode::Ephemeral
        }
    }

    pub(crate) fn ready(&self) -> Result<()> {
        if self.poisoned || self.fence.load(Ordering::SeqCst) {
            invalid("engine requires reopen after interrupted or failed journal append")
        } else {
            Ok(())
        }
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.poisoned
    }
    pub(crate) fn fence(&self) -> Arc<AtomicBool> {
        self.fence.clone()
    }
    pub(crate) fn len(&self) -> usize {
        self.executions.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.executions.is_empty()
    }
    pub(crate) fn contains(&self, id: &str) -> bool {
        self.executions.contains_key(id)
    }
    pub(crate) fn get(&self, id: &str) -> Option<&Execution> {
        self.executions.get(id)
    }
    pub(crate) fn values(&self) -> impl Iterator<Item = &Execution> {
        self.executions.values()
    }
    pub(crate) fn keys(&self) -> impl Iterator<Item = &String> {
        self.executions.keys()
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &Execution)> {
        self.executions.iter()
    }

    /// A job snapshot shares append authority/failure fencing, not mutable state.
    pub(crate) fn snapshot(&self) -> Self {
        Self {
            executions: self.executions.clone(),
            journal: self.journal.clone(),
            configuration: self.configuration.clone(),
            poisoned: self.poisoned,
            fence: self.fence.clone(),
        }
    }

    pub(crate) fn empty_fragment(&self) -> Self {
        Self {
            executions: BTreeMap::new(),
            journal: self.journal.clone(),
            configuration: self.configuration.clone(),
            poisoned: self.poisoned,
            fence: self.fence.clone(),
        }
    }

    pub(crate) fn select(&self, ids: &BTreeSet<String>) -> Self {
        let mut fragment = self.empty_fragment();
        fragment.executions.extend(
            ids.iter()
                .filter_map(|id| self.executions.get(id).map(|e| (id.clone(), e.clone()))),
        );
        fragment
    }

    /// Merge only inputs reserved for this job; an absent entry was settled.
    pub(crate) fn merge_reserved(&mut self, other: &mut Self, ids: &BTreeSet<String>) {
        for id in ids {
            self.executions.remove(id);
            if let Some(execution) = other.executions.remove(id) {
                self.executions.insert(id.clone(), execution);
            }
        }
    }

    /// Install the acknowledged creation prefix without overwriting old inputs.
    pub(crate) fn install_new_from(&mut self, other: &mut Self, previous_ids: &BTreeSet<String>) {
        let ids = other
            .executions
            .keys()
            .filter(|id| !previous_ids.contains(*id))
            .cloned()
            .collect();
        self.install_selected_from(other, &ids);
    }

    /// Install only preparation that survived source epoch validation.
    pub(crate) fn install_selected_from(&mut self, other: &mut Self, ids: &BTreeSet<String>) {
        for id in ids {
            if let Some(execution) = other.executions.remove(id) {
                assert!(
                    !self.executions.contains_key(id),
                    "admission replaced a live input"
                );
                self.executions.insert(id.clone(), execution);
            }
        }
    }

    /// The caller checks assignment ownership before discarding preparation.
    /// Discard never writes a journal marker or changes durable entity demand.
    pub(crate) fn discard_prepared(&mut self, ids: &BTreeSet<String>) {
        assert!(
            self.journal.is_none(),
            "checkpointed inputs cannot be discarded"
        );
        for id in ids {
            self.executions.remove(id);
        }
    }

    pub(crate) fn admission_byte_limit(&self, max_bytes: usize) -> Result<usize> {
        let limit = if self.journal.is_some() {
            MAX_JOURNAL_BATCH_BYTES.saturating_sub(task_batch_envelope_bytes()?)
        } else {
            MAX_JOURNAL_BATCH_BYTES
        };
        Ok(max_bytes.min(limit))
    }

    pub(crate) async fn create_tasks(&mut self, tasks: &[Task]) -> Result<()> {
        self.commit_events(
            tasks
                .iter()
                .cloned()
                .map(JournalEvent::TaskCreated)
                .collect(),
        )
        .await
    }

    pub(crate) async fn create_batches(&mut self, batches: &[TaskBatch]) -> Result<()> {
        self.commit_events(
            batches
                .iter()
                .cloned()
                .map(JournalEvent::TaskBatchCreated)
                .collect(),
        )
        .await
    }

    pub(crate) async fn record_progress(&mut self, progress: Vec<(String, String)>) -> Result<()> {
        self.commit_events(
            progress
                .into_iter()
                .map(|(task_id, continuation)| JournalEvent::InputProgress {
                    task_id,
                    continuation,
                })
                .collect(),
        )
        .await
    }

    pub(crate) async fn record_outcomes(&mut self, outcomes: Vec<(String, Outcome)>) -> Result<()> {
        self.commit_events(
            outcomes
                .into_iter()
                .map(|(task_id, outcome)| JournalEvent::InputCompleted { task_id, outcome })
                .collect(),
        )
        .await
    }

    pub(crate) async fn record_settled(&mut self, ids: Vec<String>) -> Result<()> {
        self.commit_events(
            ids.into_iter()
                .map(|task_id| JournalEvent::Reconciled { task_id })
                .collect(),
        )
        .await
    }

    async fn commit_events(&mut self, events: Vec<JournalEvent>) -> Result<()> {
        self.ready()?;
        if events.is_empty() {
            return Ok(());
        }
        // Validate against borrowed live state and a compact overlay of touched
        // inputs; no existing task payloads are cloned for transition validation.
        {
            let mut validation = TransitionValidation::new(self);
            for event in &events {
                validation.apply(event)?;
            }
        }
        if self.journal.is_none() {
            for event in events {
                self.install_event(event);
            }
            return Ok(());
        }
        for entries in journal_batches(events)? {
            self.append_entries(&entries).await?;
            for entry in entries {
                self.install_event(entry.event);
            }
        }
        Ok(())
    }

    async fn append_entries(&mut self, entries: &[JournalEntry]) -> Result<()> {
        self.ready()?;
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        self.poisoned = true;
        let positions = match journal.append_batch(entries).await {
            Ok(positions) => positions,
            Err(error) => {
                self.fence.store(true, Ordering::SeqCst);
                return Err(error);
            }
        };
        if positions.len() != entries.len() || positions.windows(2).any(|p| p[0] >= p[1]) {
            self.fence.store(true, Ordering::SeqCst);
            return invalid("journal returned invalid batch positions; reopen required");
        }
        if self.fence.load(Ordering::SeqCst) {
            return invalid("another journal operation failed; reopen required");
        }
        self.poisoned = false;
        Ok(())
    }

    fn apply_event(&mut self, event: JournalEvent) -> Result<()> {
        TransitionValidation::new(self).apply(&event)?;
        self.install_event(event);
        Ok(())
    }

    fn install_event(&mut self, event: JournalEvent) {
        match event {
            JournalEvent::Initialized { .. } => {
                unreachable!("initialization is not a live transition")
            }
            JournalEvent::TaskCreated(task) => {
                self.executions.insert(
                    task.id.clone(),
                    Execution {
                        batch_id: task.id.clone(),
                        task,
                        continuation: None,
                        outcome: None,
                        input_index: 0,
                    },
                );
            }
            JournalEvent::TaskBatchCreated(batch) => {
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
            JournalEvent::InputProgress {
                task_id,
                continuation,
            } => {
                self.executions
                    .get_mut(&task_id)
                    .expect("validated input progress")
                    .continuation = Some(continuation);
            }
            JournalEvent::InputCompleted { task_id, outcome } => {
                self.executions
                    .get_mut(&task_id)
                    .expect("validated input completion")
                    .outcome = Some(outcome);
            }
            JournalEvent::Reconciled { task_id } => {
                self.executions.remove(&task_id);
            }
        }
    }

    fn project(&self, entity: &EntityRef) -> Result<&Project> {
        self.configuration
            .projects
            .iter()
            .find(|p| p.id == entity.project_id && p.incarnation_id == entity.incarnation_id)
            .ok_or_else(|| Error::Invalid("unknown project or incarnation".into()))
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
}

/// A preflight view borrows existing payloads and stores only the state changed
/// by this request. It supports sequential validation without cloning the live
/// registry, including duplicate transitions and multiple creation chunks.
#[derive(Clone, Copy)]
struct ValidationExecution<'a> {
    task: &'a Task,
    continuation: Option<&'a str>,
    outcome: Option<&'a Outcome>,
    batch_id: &'a str,
}

impl<'a> From<&'a Execution> for ValidationExecution<'a> {
    fn from(execution: &'a Execution) -> Self {
        Self {
            task: &execution.task,
            continuation: execution.continuation.as_deref(),
            outcome: execution.outcome.as_ref(),
            batch_id: &execution.batch_id,
        }
    }
}

struct TransitionValidation<'a> {
    base: &'a TaskStore,
    changed: BTreeMap<&'a str, Option<ValidationExecution<'a>>>,
    len: usize,
}

impl<'a> TransitionValidation<'a> {
    fn new(base: &'a TaskStore) -> Self {
        Self {
            base,
            changed: BTreeMap::new(),
            len: base.len(),
        }
    }

    fn get(&self, id: &str) -> Option<ValidationExecution<'a>> {
        match self.changed.get(id) {
            Some(value) => *value,
            None => self.base.get(id).map(ValidationExecution::from),
        }
    }

    fn values(&self) -> impl Iterator<Item = ValidationExecution<'a>> {
        self.base
            .executions
            .iter()
            .filter(|(id, _)| !self.changed.contains_key(id.as_str()))
            .map(|(_, execution)| ValidationExecution::from(execution))
            .chain(self.changed.values().filter_map(|value| *value))
    }

    fn occupied(&self, task: &Task) -> bool {
        self.values().any(|e| {
            e.task.entity == task.entity
                && e.task.record_lifetime == task.record_lifetime
                && e.task.kind.same_slot(&task.kind)
        })
    }

    fn insert(&mut self, task: &'a Task, batch_id: &'a str) {
        self.changed.insert(
            task.id.as_str(),
            Some(ValidationExecution {
                task,
                continuation: None,
                outcome: None,
                batch_id,
            }),
        );
        self.len += 1;
    }

    fn apply(&mut self, event: &'a JournalEvent) -> Result<()> {
        match event {
            JournalEvent::Initialized { .. } => return invalid("duplicate initialization"),
            JournalEvent::TaskCreated(task) => {
                self.base.validate_task(task)?;
                if self.get(&task.id).is_some()
                    || self.values().any(|e| e.batch_id == task.id)
                    || self.len >= MAX_ACTIVE_TASKS
                    || self.occupied(task)
                {
                    return invalid(
                        "duplicate live task identity, recovered capacity exceeded, or occupied execution slot",
                    );
                }
                self.insert(task, &task.id);
            }
            JournalEvent::TaskBatchCreated(batch) => {
                self.base.validate_batch(batch)?;
                if self.values().any(|e| e.batch_id == batch.id)
                    || self.len.saturating_add(batch.inputs.len()) > MAX_ACTIVE_TASKS
                {
                    return invalid(
                        "duplicate active task batch or recovered input capacity exceeded",
                    );
                }
                for task in &batch.inputs {
                    if self.get(&task.id).is_some() || self.occupied(task) {
                        return invalid("duplicate input identity or occupied batch input slot");
                    }
                    self.insert(task, &batch.id);
                }
            }
            JournalEvent::InputProgress {
                task_id,
                continuation,
            } => {
                let mut execution = self
                    .get(task_id)
                    .ok_or_else(|| Error::Invalid("progress for unknown input".into()))?;
                if execution.outcome.is_some()
                    || !matches!(execution.task.kind, WorkKind::Resolve { .. })
                    || continuation.is_empty()
                    || continuation.len() > 64 * 1024
                    || execution.continuation == Some(continuation.as_str())
                {
                    return invalid("invalid or repeated input progress");
                }
                execution.continuation = Some(continuation);
                self.changed.insert(task_id, Some(execution));
            }
            JournalEvent::InputCompleted { task_id, outcome } => {
                let mut execution = self
                    .get(task_id)
                    .ok_or_else(|| Error::Invalid("completion for unknown task".into()))?;
                if execution.outcome.is_some() || !outcome_matches(&execution.task.kind, outcome) {
                    return invalid("invalid or repeated completion");
                }
                execution.outcome = Some(outcome);
                self.changed.insert(task_id, Some(execution));
            }
            JournalEvent::Reconciled { task_id } => {
                let execution = self
                    .get(task_id)
                    .ok_or_else(|| Error::Invalid("reconciliation for unknown task".into()))?;
                if execution.outcome.is_none() {
                    return invalid("reconciliation before completion");
                }
                self.changed.insert(task_id, None);
                self.len -= 1;
            }
        }
        Ok(())
    }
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

fn outcome_matches(kind: &WorkKind, outcome: &Outcome) -> bool {
    matches!(
        (kind, outcome),
        (WorkKind::Resolve { .. }, Outcome::Resolved)
            | (WorkKind::Refresh { .. }, Outcome::Refreshed { .. })
    )
}

fn invalid<T>(message: &str) -> Result<T> {
    Err(Error::Invalid(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Bounds, Metadata, Subscription,
        journal::MemoryJournal,
        scenario::{commerce_configuration, commerce_entity},
        traits::JournalPage,
    };
    use async_trait::async_trait;
    use std::sync::atomic::AtomicUsize;

    fn input(configuration: &Configuration, index: usize) -> Task {
        let subscription: Subscription = configuration.projects[0]
            .subscriptions
            .iter()
            .find(|s| s.view.entity_type == "Product")
            .unwrap()
            .clone();
        Task {
            id: format!("input-{index}"),
            entity: commerce_entity("Product", index.to_string()),
            record_lifetime: "record-lifetime".into(),
            bounds: Bounds::at(1),
            metadata: Metadata::new(),
            kind: WorkKind::Refresh { subscription },
            created_at: 10,
            eligible_at: 10,
        }
    }

    #[tokio::test]
    async fn invalid_transition_cannot_append_or_mutate_live_state() {
        let configuration = commerce_configuration();
        let journal = Arc::new(MemoryJournal::default());
        let mut store = TaskStore::open(Some(journal.clone()), &configuration, "storage".into())
            .await
            .unwrap();
        let task = input(&configuration, 0);
        store
            .create_tasks(std::slice::from_ref(&task))
            .await
            .unwrap();
        let before = journal.len().await.unwrap();
        assert!(
            store
                .record_outcomes(vec![(task.id.clone(), Outcome::Resolved)])
                .await
                .is_err()
        );
        assert_eq!(journal.len().await.unwrap(), before);
        assert!(store.get(&task.id).unwrap().outcome.is_none());
        assert!(store.ready().is_ok());
        assert!(store.record_settled(vec![task.id.clone()]).await.is_err());
        assert!(store.contains(&task.id));
        assert_eq!(journal.len().await.unwrap(), before);
    }

    #[tokio::test]
    async fn duplicate_transitions_reject_the_whole_request_before_effects() {
        let configuration = commerce_configuration();
        let journal = Arc::new(MemoryJournal::default());
        let mut store = TaskStore::open(Some(journal.clone()), &configuration, "storage".into())
            .await
            .unwrap();
        let task = input(&configuration, 0);
        store
            .create_tasks(std::slice::from_ref(&task))
            .await
            .unwrap();
        let before = journal.len().await.unwrap();
        let completion = (
            task.id.clone(),
            Outcome::Refreshed {
                covered_through: 20,
            },
        );
        assert!(
            store
                .record_outcomes(vec![completion.clone(), completion.clone()])
                .await
                .is_err()
        );
        assert!(store.get(&task.id).unwrap().outcome.is_none());
        assert_eq!(journal.len().await.unwrap(), before);
        store.record_outcomes(vec![completion]).await.unwrap();
        let before = journal.len().await.unwrap();
        assert!(
            store
                .record_settled(vec![task.id.clone(), task.id.clone()])
                .await
                .is_err()
        );
        assert!(store.contains(&task.id));
        assert_eq!(journal.len().await.unwrap(), before);
        store.record_settled(vec![task.id.clone()]).await.unwrap();
        let before = journal.len().await.unwrap();
        let mut duplicate_slot = task.clone();
        duplicate_slot.id = "different-input-same-slot".into();
        assert!(store.create_tasks(&[task, duplicate_slot]).await.is_err());
        assert!(store.is_empty());
        assert_eq!(journal.len().await.unwrap(), before);
    }

    #[tokio::test]
    async fn progress_preflight_observes_prior_cursors_in_the_same_request() {
        let configuration = commerce_configuration();
        let journal = Arc::new(MemoryJournal::default());
        let mut store = TaskStore::open(Some(journal.clone()), &configuration, "storage".into())
            .await
            .unwrap();
        let mut task = input(&configuration, 0);
        task.entity.entity_type = "Price".into();
        task.kind = WorkKind::Resolve {
            rule: configuration
                .rules
                .iter()
                .find(|r| r.source_type == "Price")
                .unwrap()
                .clone(),
            revision: 1,
            subscriptions: configuration.projects[0]
                .subscriptions
                .iter()
                .map(|s| s.id.clone())
                .collect(),
        };
        store
            .create_tasks(std::slice::from_ref(&task))
            .await
            .unwrap();
        let before = journal.len().await.unwrap();
        assert!(
            store
                .record_progress(vec![
                    (task.id.clone(), "page-1".into()),
                    (task.id.clone(), "page-1".into())
                ])
                .await
                .is_err()
        );
        assert!(store.get(&task.id).unwrap().continuation.is_none());
        assert_eq!(journal.len().await.unwrap(), before);
        store
            .record_progress(vec![
                (task.id.clone(), "page-1".into()),
                (task.id.clone(), "page-2".into()),
            ])
            .await
            .unwrap();
        assert_eq!(
            store.get(&task.id).unwrap().continuation.as_deref(),
            Some("page-2")
        );
        let recovered = TaskStore::open(Some(journal), &configuration, "storage".into())
            .await
            .unwrap();
        assert_eq!(
            recovered.get(&task.id).unwrap().continuation.as_deref(),
            Some("page-2")
        );
    }

    struct FailSecondCreationChunk {
        inner: Arc<MemoryJournal>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl Journal for FailSecondCreationChunk {
        async fn append(&self, entry: &JournalEntry) -> Result<u64> {
            self.inner.append(entry).await
        }
        async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 2 {
                return Err(Error::Backend("second creation chunk failed".into()));
            }
            self.inner.append_batch(entries).await
        }
        async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
            self.inner.read(from, limit).await
        }
        async fn len(&self) -> Result<u64> {
            self.inner.len().await
        }
    }

    #[tokio::test]
    async fn failed_creation_retains_only_acknowledged_prefix_and_fences_until_replay() {
        let configuration = commerce_configuration();
        let journal = Arc::new(MemoryJournal::default());
        let failing = Arc::new(FailSecondCreationChunk {
            inner: journal.clone(),
            calls: AtomicUsize::new(0),
        });
        let mut store = TaskStore::open(Some(failing), &configuration, "storage".into())
            .await
            .unwrap();
        let tasks: Vec<_> = (0..=MAX_JOURNAL_BATCH_ITEMS)
            .map(|i| input(&configuration, i))
            .collect();
        assert!(store.create_tasks(&tasks).await.is_err());
        assert_eq!(store.len(), MAX_JOURNAL_BATCH_ITEMS);
        assert!(!store.contains(&tasks[MAX_JOURNAL_BATCH_ITEMS].id));
        assert!(store.ready().is_err());
        let recovered = TaskStore::open(Some(journal), &configuration, "storage".into())
            .await
            .unwrap();
        assert_eq!(recovered.len(), MAX_JOURNAL_BATCH_ITEMS);
        assert!(recovered.ready().is_ok());
    }
}
