use async_trait::async_trait;
use ripple_views::{
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

struct ProbeStore {
    inner: Arc<SqliteStore>,
    batches: Mutex<Vec<Vec<CasWrite>>>,
    reads: Mutex<BTreeMap<EntityRef, usize>>,
    blocked: Option<EntityRef>,
    block: AtomicBool,
    inject_newer: AtomicBool,
    uncertain: Option<EntityRef>,
    unknown_once: AtomicBool,
}

impl ProbeStore {
    fn new(inner: Arc<SqliteStore>) -> Self {
        Self {
            inner,
            batches: Mutex::default(),
            reads: Mutex::default(),
            blocked: None,
            block: AtomicBool::new(false),
            inject_newer: AtomicBool::new(false),
            uncertain: None,
            unknown_once: AtomicBool::new(false),
        }
    }

    async fn add_newer_demand(&self, entity: &EntityRef) {
        if let Some(mut state) = self.inner.get(entity).await.unwrap() {
            let expected = state.version.clone();
            for demand in state.refreshes.values_mut() {
                demand.bounds = Some(
                    demand
                        .bounds
                        .unwrap_or(Bounds::at(30))
                        .merge(Bounds::at(30)),
                );
            }
            for demand in state.impacts.values_mut() {
                demand.bounds = Some(
                    demand
                        .bounds
                        .unwrap_or(Bounds::at(30))
                        .merge(Bounds::at(30)),
                );
                demand.revision += 1;
            }
            state
                .metadata
                .entry("routing".into())
                .or_default()
                .insert("concurrent".into());
            state.version.sequence += 1;
            assert!(
                self.inner
                    .compare_and_set(Some(&expected), &state)
                    .await
                    .unwrap()
            );
        }
    }
}

#[async_trait]
impl CoordinationStore for ProbeStore {
    async fn initialize(&self, config: &Configuration) -> Result<String> {
        self.inner.initialize(config).await
    }
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        *self
            .reads
            .lock()
            .unwrap()
            .entry(entity.clone())
            .or_default() += 1;
        self.inner.get(entity).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        self.inner.compare_and_set(expected, state).await
    }
    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        validate_cas_batch(writes).unwrap();
        self.batches.lock().unwrap().push(writes.to_vec());
        let mut outcomes = Vec::new();
        for write in writes {
            if self.blocked.as_ref() == Some(&write.replacement.entity)
                && self.block.load(Ordering::SeqCst)
            {
                if self.inject_newer.swap(false, Ordering::SeqCst) {
                    self.add_newer_demand(&write.replacement.entity).await;
                }
                outcomes.push(CasOutcome::Conflict);
                continue;
            }
            let applied = self
                .inner
                .compare_and_set(write.expected.as_ref(), &write.replacement)
                .await;
            if self.uncertain.as_ref() == Some(&write.replacement.entity)
                && self.unknown_once.swap(false, Ordering::SeqCst)
            {
                assert!(applied.unwrap());
                self.add_newer_demand(&write.replacement.entity).await;
                outcomes.push(CasOutcome::Unknown(Error::Backend(
                    "lost committed CAS acknowledgement".into(),
                )));
            } else {
                outcomes.push(match applied {
                    Ok(true) => CasOutcome::Applied,
                    Ok(false) => CasOutcome::Conflict,
                    Err(error) => CasOutcome::Unknown(error),
                });
            }
        }
        outcomes
    }
    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        self.inner.delete(entity, expected).await
    }
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(after, limit).await
    }
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(after, limit).await
    }
}

#[derive(Default)]
struct ProbeJournal {
    inner: MemoryJournal,
    batches: Mutex<Vec<Vec<JournalEntry>>>,
}

#[async_trait]
impl Journal for ProbeJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        self.inner.append(entry).await
    }
    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        validate_journal_batch(entries)?;
        self.batches.lock().unwrap().push(entries.to_vec());
        self.inner.append_batch(entries).await
    }
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

fn price_configuration() -> Configuration {
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|subscription| subscription.id == "s-price");
    config
}

fn product_configuration() -> Configuration {
    let mut config = commerce_configuration();
    config.projects[0]
        .subscriptions
        .retain(|subscription| subscription.id == "s-product");
    config
}

fn change(id: &str, time: u64) -> Change {
    Change {
        entity: commerce_entity("Price", id),
        changed_at: time,
        metadata: Metadata::new(),
    }
}

fn refresh(task: &Task, coverage: u64) -> TaskResult {
    TaskResult::Refresh {
        task_id: task.id.clone(),
        covered_through: coverage,
    }
}

fn resolution(task: &Task, targets: Vec<Target>) -> TaskResult {
    TaskResult::Resolution {
        task_id: task.id.clone(),
        page: ResolutionPage {
            targets,
            continuation: None,
        },
    }
}

fn target(id: &str, routing: &str) -> Target {
    Target {
        entity: commerce_entity("Variant", id),
        metadata: [("routing".into(), [routing.into()].into())].into(),
    }
}

async fn completion_count(journal: &dyn Journal, id: &str) -> usize {
    journal.replay().await.unwrap().iter().filter(|entry| matches!(&entry.event, JournalEvent::InputCompleted { task_id, .. } if task_id == id)).count()
}

#[tokio::test]
async fn admission_and_completion_batches_preserve_frozen_inputs_and_current_demand() {
    let store = Arc::new(ProbeStore::new(Arc::new(
        SqliteStore::memory().await.unwrap(),
    )));
    let journal = Arc::new(ProbeJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), price_configuration())
            .await
            .unwrap();
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let tasks = engine.schedule(100, 3).await.unwrap();
    assert_eq!(tasks.len(), 3);
    assert!(journal.batches.lock().unwrap().iter().any(|batch| {
        batch.len() == 3
            && batch
                .iter()
                .all(|entry| matches!(entry.event, JournalEvent::TaskCreated(_)))
    }));
    for task in &tasks {
        assert_eq!(task.bounds, Bounds::at(10));
        assert!(task.metadata.is_empty());
        assert_eq!(
            store
                .inner
                .get(&task.entity)
                .await
                .unwrap()
                .unwrap()
                .version
                .sequence,
            1
        );
    }
    let mut newer = change("a", 14);
    newer.metadata = [("routing".into(), ["new".into()].into())].into();
    engine.ingest(newer).await.unwrap();
    let results: Vec<_> = tasks.iter().map(|task| refresh(task, 12)).collect();
    let accepted = engine.apply_results(&results).await.unwrap();
    assert!(
        accepted
            .iter()
            .all(|status| matches!(status, ApplyResult::Applied { finished: true }))
    );
    assert!(
        store
            .batches
            .lock()
            .unwrap()
            .iter()
            .any(|batch| batch.len() == 3)
    );
    {
        let batches = journal.batches.lock().unwrap();
        assert!(batches.iter().any(|batch| {
            batch.len() == 3
                && batch
                    .iter()
                    .all(|entry| matches!(entry.event, JournalEvent::InputCompleted { .. }))
        }));
        assert!(batches.iter().any(|batch| {
            batch.len() == 3
                && batch
                    .iter()
                    .all(|entry| matches!(entry.event, JournalEvent::Reconciled { .. }))
        }));
    }
    let a = store
        .inner
        .get(&commerce_entity("Price", "a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        a.refreshes["s-price"].bounds,
        Some(Bounds {
            earliest: 12,
            latest: 14
        })
    );
    assert_eq!(a.metadata["routing"], ["new".into()].into());
    for id in ["b", "c"] {
        assert!(
            store
                .inner
                .get(&commerce_entity("Price", id))
                .await
                .unwrap()
                .unwrap()
                .refreshes["s-price"]
                .bounds
                .is_none()
        );
    }
    let next = engine.schedule(100, 1).await.unwrap().remove(0);
    engine.complete_refresh(&next.id, 20).await.unwrap();
    assert!(engine.is_idle().await.unwrap());
}

#[tokio::test]
async fn source_conflicts_defer_one_input_while_siblings_settle_and_newer_demand_survives() {
    let inner = Arc::new(SqliteStore::memory().await.unwrap());
    let mut probe = ProbeStore::new(inner.clone());
    probe.blocked = Some(commerce_entity("Price", "a"));
    probe.block.store(true, Ordering::SeqCst);
    probe.inject_newer.store(true, Ordering::SeqCst);
    let store = Arc::new(probe);
    let journal = Arc::new(ProbeJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), price_configuration())
            .await
            .unwrap();
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let tasks = engine.schedule(100, 3).await.unwrap();
    store.reads.lock().unwrap().clear();
    let results: Vec<_> = tasks.iter().map(|task| refresh(task, 20)).collect();
    let statuses = engine.apply_results(&results).await.unwrap();
    for (task, status) in tasks.iter().zip(statuses) {
        if task.entity.entity_id == "a" {
            assert!(matches!(status, ApplyResult::Deferred { .. }));
            assert!(engine.has_task(&task.id));
            assert!(!engine.tasks().iter().any(|pending| pending.id == task.id));
        } else {
            assert!(matches!(status, ApplyResult::Applied { finished: true }));
            assert!(!engine.has_task(&task.id));
            assert_eq!(store.reads.lock().unwrap()[&task.entity], 1);
        }
    }
    let a = commerce_entity("Price", "a");
    assert_eq!(store.reads.lock().unwrap()[&a], 3);
    assert_eq!(
        inner.get(&a).await.unwrap().unwrap().refreshes["s-price"]
            .bounds
            .unwrap()
            .latest,
        30
    );
    let task = tasks.iter().find(|task| task.entity == a).unwrap();
    assert_eq!(completion_count(journal.as_ref(), &task.id).await, 1);
    store.block.store(false, Ordering::SeqCst);
    let statuses = engine.apply_results(&[refresh(task, 20)]).await.unwrap();
    assert!(matches!(
        statuses[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(completion_count(journal.as_ref(), &task.id).await, 1);
    assert_eq!(
        inner.get(&a).await.unwrap().unwrap().refreshes["s-price"].bounds,
        Some(Bounds {
            earliest: 20,
            latest: 30
        })
    );
    let next = engine.schedule(100, 1).await.unwrap().remove(0);
    engine.complete_refresh(&next.id, 40).await.unwrap();
    assert!(engine.is_idle().await.unwrap());
}

#[tokio::test]
async fn target_conflicts_keep_the_original_result_reusable_without_replaying_successful_siblings()
{
    let inner = Arc::new(SqliteStore::memory().await.unwrap());
    let mut probe = ProbeStore::new(inner.clone());
    probe.blocked = Some(commerce_entity("Variant", "v-a"));
    probe.block.store(true, Ordering::SeqCst);
    let store = Arc::new(probe);
    let journal = Arc::new(ProbeJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), product_configuration())
            .await
            .unwrap();
    for id in ["a", "b"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let tasks = engine.schedule(100, 2).await.unwrap();
    let results: Vec<_> = tasks
        .iter()
        .map(|task| {
            resolution(
                task,
                vec![target(&format!("v-{}", task.entity.entity_id), "original")],
            )
        })
        .collect();
    let statuses = engine.apply_results(&results).await.unwrap();
    let a_index = tasks
        .iter()
        .position(|task| task.entity.entity_id == "a")
        .unwrap();
    let b_index = 1 - a_index;
    assert!(matches!(statuses[a_index], ApplyResult::Deferred { .. }));
    assert!(matches!(
        statuses[b_index],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(
        completion_count(journal.as_ref(), &tasks[a_index].id).await,
        0
    );
    assert_eq!(
        completion_count(journal.as_ref(), &tasks[b_index].id).await,
        1
    );
    let b_target = inner
        .get(&commerce_entity("Variant", "v-b"))
        .await
        .unwrap()
        .unwrap();
    engine.ingest(change("a", 40)).await.unwrap();
    store.block.store(false, Ordering::SeqCst);
    assert!(matches!(
        engine
            .apply_results(&[results[a_index].clone()])
            .await
            .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(
        inner
            .get(&commerce_entity("Variant", "v-b"))
            .await
            .unwrap()
            .unwrap(),
        b_target
    );
    let a = inner
        .get(&commerce_entity("Price", "a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.impacts["price-variant"].bounds.unwrap().latest, 40);
    assert_eq!(a.impacts["price-variant"].revision, 2);
}

#[tokio::test]
async fn shared_targets_are_coalesced_into_one_conditional_write_per_phase() {
    let store = Arc::new(ProbeStore::new(Arc::new(
        SqliteStore::memory().await.unwrap(),
    )));
    let journal = Arc::new(ProbeJournal::default());
    let mut engine = Engine::open_checkpointed(store.clone(), journal, product_configuration())
        .await
        .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    engine.ingest(change("b", 20)).await.unwrap();
    let tasks = engine.schedule(100, 2).await.unwrap();
    let results: Vec<_> = tasks
        .iter()
        .map(|task| {
            let item = target("shared", &task.entity.entity_id);
            resolution(task, vec![item.clone(), item])
        })
        .collect();
    assert!(
        engine
            .apply_results(&results)
            .await
            .unwrap()
            .iter()
            .all(|status| matches!(status, ApplyResult::Applied { finished: true }))
    );
    let target = store
        .inner
        .get(&commerce_entity("Variant", "shared"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target.version.sequence, 1);
    assert_eq!(target.impacts["variant-product"].revision, 2);
    assert_eq!(
        target.impacts["variant-product"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 20
        })
    );
    assert_eq!(target.metadata["routing"], ["a".into(), "b".into()].into());
    let batches = store.batches.lock().unwrap();
    assert_eq!(batches[0].len(), 1);
    assert_eq!(batches[1].len(), 2);
    for batch in batches.iter() {
        assert_eq!(
            batch
                .iter()
                .map(|write| write.replacement.entity.key())
                .collect::<BTreeSet<_>>()
                .len(),
            batch.len()
        );
    }
}

#[tokio::test]
async fn unknown_committed_target_acknowledgement_is_resolved_from_fresh_state() {
    let inner = Arc::new(SqliteStore::memory().await.unwrap());
    let mut probe = ProbeStore::new(inner.clone());
    let uncertain = commerce_entity("Variant", "uncertain");
    probe.uncertain = Some(uncertain.clone());
    probe.unknown_once.store(true, Ordering::SeqCst);
    let store = Arc::new(probe);
    let journal = Arc::new(ProbeJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), product_configuration())
            .await
            .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let statuses = engine
        .apply_results(&[resolution(&task, vec![target("uncertain", "original")])])
        .await
        .unwrap();
    assert!(matches!(
        statuses[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(store.reads.lock().unwrap()[&uncertain], 2);
    let state = inner.get(&uncertain).await.unwrap().unwrap();
    assert_eq!(state.version.sequence, 2);
    assert_eq!(state.impacts["variant-product"].revision, 2);
    assert_eq!(
        state.impacts["variant-product"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 30
        })
    );
    assert_eq!(
        state.metadata["routing"],
        ["concurrent".into(), "original".into()].into()
    );
    assert_eq!(completion_count(journal.as_ref(), &task.id).await, 1);
    assert_eq!(
        store
            .batches
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .filter(|write| write.replacement.entity == uncertain)
            .count(),
        1
    );
}

#[tokio::test]
async fn large_fanout_is_split_into_bounded_unique_entity_cas_batches() {
    let store = Arc::new(ProbeStore::new(Arc::new(
        SqliteStore::memory().await.unwrap(),
    )));
    let journal = Arc::new(ProbeJournal::default());
    let mut engine = Engine::open_checkpointed(store.clone(), journal, product_configuration())
        .await
        .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let result = resolution(
        &task,
        (0..300)
            .map(|index| target(&format!("v-{index:04}"), "fanout"))
            .collect(),
    );
    assert!(matches!(
        engine.apply_results(&[result]).await.unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    let batches = store.batches.lock().unwrap();
    assert_eq!(
        batches.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![256, 44, 1]
    );
    for batch in batches.iter() {
        validate_cas_batch(batch).unwrap();
    }
}

#[tokio::test]
async fn staged_admission_splits_large_creation_groups_at_the_journal_item_limit() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(ProbeJournal::default());
    let mut engine = Engine::open_checkpointed(store, journal.clone(), commerce_configuration())
        .await
        .unwrap();
    for index in 0..150 {
        engine
            .ingest(change(&format!("price-{index:04}"), 10))
            .await
            .unwrap();
    }
    let tasks = engine.schedule(100, 300).await.unwrap();
    assert_eq!(tasks.len(), 300);
    assert_eq!(engine.active_task_count(), 300);
    let batches = journal.batches.lock().unwrap();
    let creations: Vec<_> = batches
        .iter()
        .filter(|batch| {
            batch
                .iter()
                .all(|entry| matches!(entry.event, JournalEvent::TaskCreated(_)))
        })
        .collect();
    assert_eq!(
        creations
            .iter()
            .map(|batch| batch.len())
            .collect::<Vec<_>>(),
        vec![256, 44]
    );
    for batch in creations {
        validate_journal_batch(batch).unwrap();
    }
}

#[tokio::test]
async fn cas_chunking_counts_the_full_replacement_envelope_at_the_byte_limit() {
    let store = Arc::new(ProbeStore::new(Arc::new(
        SqliteStore::memory().await.unwrap(),
    )));
    let journal = Arc::new(ProbeJournal::default());
    let mut engine = Engine::open_checkpointed(store.clone(), journal, product_configuration())
        .await
        .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let mut targets = Vec::new();
    for index in 0..8 {
        let mut item = target(&format!("v-{index}"), "");
        let overhead = item.entity.key().len() + serde_json::to_vec(&item.metadata).unwrap().len();
        let payload = MAX_CAS_BATCH_BYTES / 8 - overhead - 1;
        item.metadata = [("routing".into(), ["x".repeat(payload)].into())].into();
        targets.push(item);
    }
    let result = resolution(&task, targets);
    assert!(matches!(
        engine.apply_results(&[result]).await.unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    let batches = store.batches.lock().unwrap();
    assert_eq!(
        batches.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![7, 1, 1]
    );
    for batch in batches.iter() {
        validate_cas_batch(batch).unwrap();
    }
}

struct InterruptedBatch {
    inner: MemoryJournal,
    completions: bool,
    armed: AtomicBool,
    committed: Notify,
}

#[async_trait]
impl Journal for InterruptedBatch {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        self.inner.append(entry).await
    }
    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        let matching = entries.iter().all(|entry| {
            if self.completions {
                matches!(entry.event, JournalEvent::InputCompleted { .. })
            } else {
                matches!(entry.event, JournalEvent::TaskCreated(_))
            }
        });
        if matching && entries.len() >= 3 && self.armed.swap(false, Ordering::SeqCst) {
            for entry in entries.iter().take(2) {
                self.inner.append(entry).await?;
            }
            self.committed.notify_one();
            std::future::pending::<()>().await;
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

async fn interrupted_batch_recovery(completions: bool) {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(InterruptedBatch {
        inner: MemoryJournal::default(),
        completions,
        armed: AtomicBool::new(true),
        committed: Notify::new(),
    });
    let config = price_configuration();
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    if completions {
        let tasks = engine.schedule(100, 3).await.unwrap();
        let results: Vec<_> = tasks.iter().map(|task| refresh(task, 20)).collect();
        {
            let pending = engine.apply_results(&results);
            tokio::pin!(pending);
            tokio::select! {
                result = &mut pending => panic!("batch acknowledgement should be suspended: {result:?}"),
                () = journal.committed.notified() => {},
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("completion batch did not reach durable prefix"),
            }
        }
    } else {
        {
            let pending = engine.schedule(100, 3);
            tokio::pin!(pending);
            tokio::select! {
                result = &mut pending => panic!("batch acknowledgement should be suspended: {result:?}"),
                () = journal.committed.notified() => {},
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("creation batch did not reach durable prefix"),
            }
        }
    }
    assert!(engine.tasks().is_empty());
    assert!(engine.schedule(100, 3).await.is_err());
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store.clone(), journal.clone(), config)
        .await
        .unwrap();
    assert_eq!(recovered.tasks().len(), if completions { 1 } else { 2 });
    if !completions {
        assert_eq!(recovered.schedule(100, 3).await.unwrap().len(), 1);
    }
    for task in recovered.tasks() {
        assert_eq!(task.bounds, Bounds::at(10));
        assert!(task.metadata.is_empty());
        recovered.complete_refresh(&task.id, 20).await.unwrap();
    }
    assert!(recovered.is_idle().await.unwrap());
    for id in ["a", "b", "c"] {
        let state = store
            .get(&commerce_entity("Price", id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.refreshes["s-price"].covered_through, Some(20));
        assert!(state.refreshes["s-price"].bounds.is_none());
    }
}

#[tokio::test]
async fn cancelled_creation_batch_replays_only_the_durable_frozen_prefix() {
    interrupted_batch_recovery(false).await;
}

#[tokio::test]
async fn cancelled_completion_batch_reconciles_the_prefix_without_reexecuting_its_inputs() {
    interrupted_batch_recovery(true).await;
}

struct InterruptedSecondCreationChunk {
    inner: MemoryJournal,
    creation_chunks: AtomicUsize,
    committed: Notify,
}

#[async_trait]
impl Journal for InterruptedSecondCreationChunk {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        self.inner.append(entry).await
    }

    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        if entries
            .iter()
            .all(|entry| matches!(entry.event, JournalEvent::TaskCreated(_)))
        {
            match self.creation_chunks.fetch_add(1, Ordering::SeqCst) {
                0 => assert_eq!(entries.len(), 256),
                1 => {
                    assert_eq!(entries.len(), 44);
                    for entry in entries.iter().take(2) {
                        self.inner.append(entry).await?;
                    }
                    self.committed.notify_one();
                    std::future::pending::<()>().await;
                }
                _ => {}
            }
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

fn execution_slot(task: &Task) -> (EntityRef, String) {
    let work = match &task.kind {
        WorkKind::Resolve { rule, .. } => format!("resolve:{}", rule.id),
        WorkKind::Refresh { subscription } => format!("refresh:{}", subscription.id),
    };
    (task.entity.clone(), work)
}

#[tokio::test]
async fn cancellation_in_second_creation_chunk_recovers_both_durable_chunks_without_duplicate_slots()
 {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(InterruptedSecondCreationChunk {
        inner: MemoryJournal::default(),
        creation_chunks: AtomicUsize::new(0),
        committed: Notify::new(),
    });
    let config = commerce_configuration();
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    for index in 0..150 {
        engine
            .ingest(change(&format!("price-{index:04}"), 10))
            .await
            .unwrap();
    }
    {
        let pending = engine.schedule(100, 300);
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("second chunk acknowledgement should be suspended: {result:?}"),
            () = journal.committed.notified() => {},
            () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("second creation chunk did not reach durable prefix"),
        }
    }
    // The first acknowledgement installed its whole chunk before the second
    // append could start. The ambiguous second chunk keeps dispatch fail-closed.
    assert_eq!(engine.active_task_count(), 256);
    assert!(engine.tasks().is_empty());
    assert!(engine.schedule(100, 300).await.is_err());
    let durable: Vec<_> = journal
        .replay()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|entry| {
            if let JournalEvent::TaskCreated(task) = entry.event {
                Some(task)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(durable.len(), 258);
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store.clone(), journal.clone(), config)
        .await
        .unwrap();
    let recovered_ids: BTreeSet<_> = recovered.tasks().into_iter().map(|task| task.id).collect();
    assert_eq!(
        recovered_ids,
        durable.iter().map(|task| task.id.clone()).collect()
    );
    assert_eq!(recovered.active_task_count(), 258);
    let newly_admitted = recovered.schedule(100, 300).await.unwrap();
    assert_eq!(newly_admitted.len(), 42);
    assert!(
        newly_admitted
            .iter()
            .all(|task| !recovered_ids.contains(&task.id))
    );
    let all_tasks = recovered.tasks();
    assert_eq!(all_tasks.len(), 300);
    assert_eq!(
        all_tasks
            .iter()
            .map(execution_slot)
            .collect::<BTreeSet<_>>()
            .len(),
        300
    );
    assert_eq!(
        all_tasks
            .iter()
            .map(|task| &task.id)
            .collect::<BTreeSet<_>>()
            .len(),
        300
    );
    for task in &all_tasks {
        assert_eq!(task.bounds, Bounds::at(10));
        assert!(task.metadata.is_empty());
        assert_eq!(
            store
                .get(&task.entity)
                .await
                .unwrap()
                .unwrap()
                .version
                .sequence,
            1
        );
    }
    let answers: Vec<_> = all_tasks
        .iter()
        .map(|task| match task.kind {
            WorkKind::Resolve { .. } => resolution(task, vec![]),
            WorkKind::Refresh { .. } => refresh(task, 20),
        })
        .collect();
    for chunk in answers.chunks(256) {
        assert!(
            recovered
                .apply_results(chunk)
                .await
                .unwrap()
                .iter()
                .all(|status| matches!(status, ApplyResult::Applied { finished: true }))
        );
    }
    assert!(recovered.is_idle().await.unwrap());
    let slots: Vec<_> = journal
        .replay()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|entry| {
            if let JournalEvent::TaskCreated(task) = entry.event {
                Some(execution_slot(&task))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(slots.len(), 300);
    assert_eq!(slots.into_iter().collect::<BTreeSet<_>>().len(), 300);
}

#[tokio::test]
async fn mixed_source_completions_share_one_cas_and_preserve_newer_revision_and_partial_coverage() {
    let store = Arc::new(ProbeStore::new(Arc::new(
        SqliteStore::memory().await.unwrap(),
    )));
    let journal = Arc::new(ProbeJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
            .await
            .unwrap();
    let mut original = change("price", 10);
    original.metadata = [("routing".into(), ["old".into()].into())].into();
    engine.ingest(original.clone()).await.unwrap();
    let tasks = engine.schedule(100, 2).await.unwrap();
    assert_eq!(tasks.len(), 2);
    let mut newer = change("price", 14);
    newer.metadata = [("routing".into(), ["new".into()].into())].into();
    engine.ingest(newer).await.unwrap();
    let before = store.inner.get(&original.entity).await.unwrap().unwrap();
    assert_eq!(before.impacts["price-variant"].revision, 2);
    assert_eq!(before.version.sequence, 2);
    let answers: Vec<_> = tasks
        .iter()
        .map(|task| {
            assert_eq!(task.bounds, Bounds::at(10));
            assert_eq!(task.metadata["routing"], ["old".into()].into());
            match task.kind {
                WorkKind::Resolve { revision, .. } => {
                    assert_eq!(revision, 1);
                    resolution(task, vec![])
                }
                WorkKind::Refresh { .. } => refresh(task, 12),
            }
        })
        .collect();
    assert!(
        engine
            .apply_results(&answers)
            .await
            .unwrap()
            .iter()
            .all(|status| matches!(status, ApplyResult::Applied { finished: true }))
    );
    assert!(tasks.iter().all(|task| !engine.has_task(&task.id)));
    {
        let batches = store.batches.lock().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 1);
        let write = &batches[0][0];
        assert_eq!(write.expected.as_ref(), Some(&before.version));
        assert_eq!(write.replacement.entity, original.entity);
        assert_eq!(write.replacement.version.sequence, 3);
    }
    let after = store.inner.get(&original.entity).await.unwrap().unwrap();
    assert_eq!(after.version.sequence, 3);
    assert_eq!(after.impacts["price-variant"].revision, 2);
    assert_eq!(
        after.impacts["price-variant"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 14
        })
    );
    assert_eq!(
        after.impacts["price-variant"].subscriptions,
        ["s-product".into()].into()
    );
    assert_eq!(after.refreshes["s-price"].covered_through, Some(12));
    assert_eq!(
        after.refreshes["s-price"].bounds,
        Some(Bounds {
            earliest: 12,
            latest: 14
        })
    );
    assert_eq!(
        after.metadata["routing"],
        ["new".into(), "old".into()].into()
    );
    for task in &tasks {
        assert_eq!(completion_count(journal.as_ref(), &task.id).await, 1);
    }
    assert!(!engine.is_idle().await.unwrap());
}
