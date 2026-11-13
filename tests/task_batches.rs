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
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

fn price_configuration() -> Configuration {
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|view| view.id == "s-price");
    config
}

fn product_configuration() -> Configuration {
    let mut config = commerce_configuration();
    config.projects[0]
        .subscriptions
        .retain(|view| view.id == "s-product");
    config
}

fn change(id: &str, changed_at: u64) -> Change {
    Change {
        entity: commerce_entity("Price", id),
        changed_at,
        metadata: [("routing".into(), [id.into()].into())].into(),
    }
}

fn refresh(input: &Task, covered_through: u64) -> TaskResult {
    TaskResult::Refresh {
        task_id: input.id.clone(),
        covered_through,
    }
}

fn resolution(input: &Task, targets: Vec<Target>) -> TaskResult {
    TaskResult::Resolution {
        task_id: input.id.clone(),
        page: ResolutionPage {
            targets,
            continuation: None,
        },
    }
}

async fn setup(config: Configuration) -> (Engine, Arc<SqliteStore>, Arc<MemoryJournal>) {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let engine = Engine::open_checkpointed(store.clone(), journal.clone(), config)
        .await
        .unwrap();
    (engine, store, journal)
}

fn compatible(left: &Task, right: &Task) -> bool {
    if left.entity.project_id != right.entity.project_id
        || left.entity.incarnation_id != right.entity.incarnation_id
        || left.entity.source_system != right.entity.source_system
        || left.entity.entity_type != right.entity.entity_type
    {
        return false;
    }
    match (&left.kind, &right.kind) {
        (WorkKind::Resolve { rule: a, .. }, WorkKind::Resolve { rule: b, .. }) => a == b,
        (WorkKind::Refresh { subscription: a }, WorkKind::Refresh { subscription: b }) => a == b,
        _ => false,
    }
}

#[tokio::test]
async fn sparse_and_boundary_backlogs_form_real_tasks_without_waiting_for_a_full_batch() {
    for count in [1_usize, 3, 16, 17, 31] {
        let (mut engine, _, journal) = setup(price_configuration()).await;
        for index in 0..count {
            engine
                .ingest(change(&format!("price-{index:04}"), index as u64 + 10))
                .await
                .unwrap();
        }
        let batches = tokio::time::timeout(
            Duration::from_secs(5),
            engine.schedule_batches(100, 64, 16, MAX_JOURNAL_BATCH_BYTES),
        )
        .await
        .expect("sparse admission waited for a full task")
        .unwrap();
        assert_eq!(batches.len(), count.div_ceil(16));
        assert_eq!(engine.active_batch_count(), batches.len());
        let sizes: Vec<_> = batches.iter().map(|batch| batch.inputs.len()).collect();
        assert_eq!(sizes.iter().sum::<usize>(), count);
        assert!(sizes.iter().all(|size| (1..=16).contains(size)));
        if count % 16 != 0 {
            assert_eq!(*sizes.last().unwrap(), count % 16);
        }
        let ids: BTreeSet<_> = batches
            .iter()
            .flat_map(|batch| batch.inputs.iter().map(|input| input.id.clone()))
            .collect();
        assert_eq!(ids.len(), count);
        let created: Vec<_> = journal
            .replay()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|entry| {
                if let JournalEvent::TaskBatchCreated(batch) = entry.event {
                    Some(batch)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            created, batches,
            "one durable task envelope freezes all of its inputs"
        );
        assert!(
            engine
                .schedule_batches(100, 64, 16, MAX_JOURNAL_BATCH_BYTES)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn task_limits_bound_membership_serialized_bytes_and_number_of_groups() {
    let (mut engine, _, journal) = setup(price_configuration()).await;
    for index in 0..5 {
        engine
            .ingest(change(&format!("p{index}"), 10))
            .await
            .unwrap();
    }
    let first = engine
        .schedule_batches(100, 2, 2, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap();
    assert_eq!(
        first
            .iter()
            .map(|batch| batch.inputs.len())
            .collect::<Vec<_>>(),
        vec![2, 2]
    );
    let final_batch = engine
        .schedule_batches(100, 2, 2, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap();
    assert_eq!(final_batch.len(), 1);
    assert_eq!(final_batch[0].inputs.len(), 1);
    let before = journal.len().await.unwrap();
    for (inputs, bytes) in [
        (0, 8_192),
        (257, 8_192),
        (16, 0),
        (16, MAX_JOURNAL_BATCH_BYTES + 1),
    ] {
        assert!(
            engine
                .schedule_batches(100, 8, inputs, bytes)
                .await
                .is_err()
        );
    }
    assert_eq!(journal.len().await.unwrap(), before);

    let (mut engine, _, journal) = setup(price_configuration()).await;
    for index in 0..3 {
        let mut event = change(&format!("large-{index}"), 10);
        event
            .metadata
            .insert("payload".into(), ["x".repeat(5_000)].into());
        engine.ingest(event).await.unwrap();
    }
    let before = journal.len().await.unwrap();
    assert!(engine.schedule_batches(100, 8, 16, 1).await.is_err());
    assert_eq!(
        journal.len().await.unwrap(),
        before,
        "a first input that cannot fit creates no task"
    );
    let batches = engine.schedule_batches(100, 8, 16, 8_000).await.unwrap();
    assert_eq!(batches.len(), 3);
    for batch in batches {
        assert_eq!(batch.inputs.len(), 1);
        assert!(serde_json::to_vec(&batch).unwrap().len() <= 8_000);
    }
}

#[tokio::test]
async fn compatibility_separates_project_incarnation_source_rule_and_view_contracts() {
    let mut config = commerce_configuration();
    config.projects[0].subscriptions.push(Subscription {
        id: "s-price-search".into(),
        view: ViewDefinition {
            id: "price-search".into(),
            version: 3,
            contract: "price-search/v3".into(),
            entity_type: "Price".into(),
            stability_period: 2,
            max_latency: 30,
        },
    });
    config.rules.push(Rule {
        id: "price-product".into(),
        contract: "direct/v2".into(),
        source_type: "Price".into(),
        target_type: "Product".into(),
    });
    let mut other = config.projects[0].clone();
    other.id = "shop-b".into();
    other.incarnation_id = "i2".into();
    config.projects.push(other);
    let (mut engine, _, _) = setup(config).await;
    let mut events = vec![change("a", 10), change("b", 11)];
    let mut another_source = change("c", 12);
    another_source.entity.source_system = "erp".into();
    events.push(another_source);
    let mut another_project = change("d", 13);
    another_project.entity.project_id = "shop-b".into();
    another_project.entity.incarnation_id = "i2".into();
    events.push(another_project);
    for id in ["product-a", "product-b"] {
        events.push(Change {
            entity: commerce_entity("Product", id),
            changed_at: 14,
            metadata: Metadata::new(),
        });
    }
    for event in &events {
        engine.ingest(event.clone()).await.unwrap();
    }
    let batches = engine
        .schedule_batches(100, 32, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap();
    assert_eq!(batches.len(), 13);
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.inputs.len())
            .sum::<usize>(),
        18
    );
    assert_eq!(
        batches
            .iter()
            .filter(|batch| batch.inputs.len() == 2)
            .count(),
        5
    );
    for batch in &batches {
        let first = &batch.inputs[0];
        assert!(batch.inputs.iter().all(|input| compatible(first, input)));
        for input in &batch.inputs {
            let event = events
                .iter()
                .find(|event| event.entity == input.entity)
                .unwrap();
            assert_eq!(input.bounds, Bounds::at(event.changed_at));
            assert_eq!(input.metadata, event.metadata);
            if let WorkKind::Resolve {
                revision,
                subscriptions,
                ..
            } = &input.kind
            {
                assert_eq!(*revision, 1);
                assert_eq!(subscriptions, &["s-product".into()].into());
            }
        }
    }
}

struct BlockingStore {
    inner: Arc<SqliteStore>,
    blocked: EntityRef,
    block: AtomicBool,
    applied: Mutex<BTreeMap<EntityRef, usize>>,
}

#[async_trait]
impl CoordinationStore for BlockingStore {
    async fn initialize(&self, configuration: &Configuration) -> Result<String> {
        self.inner.initialize(configuration).await
    }
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(entity).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        let is_completion = state
            .impacts
            .get("price-variant")
            .is_some_and(|demand| demand.bounds.is_none());
        if self.block.load(Ordering::SeqCst)
            && state.entity == self.blocked
            && (state.entity.entity_type == "Variant" || is_completion)
        {
            return Ok(false);
        }
        let applied = self.inner.compare_and_set(expected, state).await?;
        if applied {
            *self
                .applied
                .lock()
                .unwrap()
                .entry(state.entity.clone())
                .or_default() += 1;
        }
        Ok(applied)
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

async fn partial_input_failure_survives_recovery(source_reconciliation: bool) {
    let inner = Arc::new(SqliteStore::memory().await.unwrap());
    let blocked = commerce_entity(
        if source_reconciliation {
            "Price"
        } else {
            "Variant"
        },
        "b",
    );
    let store = Arc::new(BlockingStore {
        inner: inner.clone(),
        blocked,
        block: AtomicBool::new(true),
        applied: Mutex::default(),
    });
    let journal = Arc::new(MemoryJournal::default());
    let config = product_configuration();
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let batch = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(batch.inputs.len(), 3);
    // Worker answers are assembled once, then retained independently of backend retries.
    let results: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| {
            resolution(
                input,
                vec![Target {
                    entity: commerce_entity("Variant", &input.entity.entity_id),
                    metadata: input.metadata.clone(),
                }],
            )
        })
        .collect();
    let statuses = engine.apply_results(&results).await.unwrap();
    for (input, status) in batch.inputs.iter().zip(&statuses) {
        assert_eq!(
            matches!(status, ApplyResult::Deferred { .. }),
            input.entity.entity_id == "b"
        );
    }
    assert_eq!(engine.active_batch_count(), 1);
    let pending = &batch
        .inputs
        .iter()
        .find(|input| input.entity.entity_id == "b")
        .unwrap();
    assert!(engine.has_task(&pending.id));
    if !source_reconciliation {
        let unfinished = engine.batches();
        assert_eq!(unfinished.len(), 1);
        assert_eq!(unfinished[0].id, batch.id);
        assert_eq!(unfinished[0].inputs, vec![(*pending).clone()]);
    }
    for id in ["a", "c"] {
        assert!(
            !engine.has_task(
                &batch
                    .inputs
                    .iter()
                    .find(|input| input.entity.entity_id == id)
                    .unwrap()
                    .id
            )
        );
        assert_eq!(
            store.applied.lock().unwrap()[&commerce_entity("Variant", id)],
            1
        );
    }
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store.clone(), journal.clone(), config)
        .await
        .unwrap();
    assert_eq!(recovered.active_batch_count(), 1);
    if !source_reconciliation {
        let unfinished = recovered.batches();
        assert_eq!(unfinished[0].id, batch.id);
        assert_eq!(unfinished[0].inputs, vec![(*pending).clone()]);
    }
    store.block.store(false, Ordering::SeqCst);
    let original = results
        .iter()
        .find(|result| result.id() == pending.id)
        .unwrap()
        .clone();
    assert!(matches!(
        recovered.apply_results(&[original]).await.unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(recovered.active_batch_count(), 0);
    for input in &batch.inputs {
        let completions = journal
            .replay()
            .await
            .unwrap()
            .iter()
            .filter(|entry| {
                matches!(&entry.event,
            JournalEvent::InputCompleted { task_id, .. } if task_id == &input.id)
            })
            .count();
        assert_eq!(completions, 1);
        assert_eq!(
            store.applied.lock().unwrap()[&commerce_entity("Variant", &input.entity.entity_id)],
            1
        );
    }
}

#[tokio::test]
async fn target_failure_keeps_only_its_input_and_original_answer_in_the_same_task() {
    partial_input_failure_survives_recovery(false).await;
}

#[tokio::test]
async fn source_reconciliation_failure_keeps_durable_completion_and_settled_siblings() {
    partial_input_failure_survives_recovery(true).await;
}

#[tokio::test]
async fn refresh_inputs_keep_independent_current_bounds_lifetimes_and_exclusive_coverage() {
    let (mut engine, store, _) = setup(price_configuration()).await;
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let batch = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    engine.ingest(change("a", 14)).await.unwrap();
    let b = commerce_entity("Price", "b");
    let previous = store.get(&b).await.unwrap().unwrap();
    assert!(store.delete(&b, &previous.version).await.unwrap());
    engine.ingest(change("b", 15)).await.unwrap();
    let recreated = store.get(&b).await.unwrap().unwrap();
    let results: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| {
            refresh(
                input,
                match input.entity.entity_id.as_str() {
                    "a" => 12,
                    "b" => 20,
                    _ => 10,
                },
            )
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
    let a = store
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
    assert_eq!(a.refreshes["s-price"].covered_through, Some(12));
    assert_eq!(store.get(&b).await.unwrap().unwrap(), recreated);
    assert_eq!(
        store
            .get(&commerce_entity("Price", "c"))
            .await
            .unwrap()
            .unwrap()
            .refreshes["s-price"]
            .bounds,
        Some(Bounds::at(10))
    );
    assert_eq!(engine.active_batch_count(), 0);
    let next = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    assert_ne!(next.id, batch.id);
    assert_eq!(next.inputs.len(), 3);
    for original in batch.inputs {
        assert_eq!(original.bounds, Bounds::at(10));
    }
}

#[tokio::test]
async fn resolver_inputs_preserve_new_revisions_and_recreated_record_lifetimes() {
    let (mut engine, store, _) = setup(product_configuration()).await;
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let batch = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    engine.ingest(change("a", 14)).await.unwrap();
    let b = commerce_entity("Price", "b");
    let previous = store.get(&b).await.unwrap().unwrap();
    assert!(store.delete(&b, &previous.version).await.unwrap());
    engine.ingest(change("b", 15)).await.unwrap();
    let recreated = store.get(&b).await.unwrap().unwrap();
    let results: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| resolution(input, vec![]))
        .collect();
    assert!(
        engine
            .apply_results(&results)
            .await
            .unwrap()
            .iter()
            .all(|status| matches!(status, ApplyResult::Applied { finished: true }))
    );
    let a = store
        .get(&commerce_entity("Price", "a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        a.impacts["price-variant"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 14
        })
    );
    assert_eq!(a.impacts["price-variant"].revision, 2);
    assert_eq!(store.get(&b).await.unwrap().unwrap(), recreated);
    assert!(
        store
            .get(&commerce_entity("Price", "c"))
            .await
            .unwrap()
            .unwrap()
            .impacts["price-variant"]
            .bounds
            .is_none()
    );
    let next = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(next.inputs.len(), 2);
    assert_ne!(next.id, batch.id);
}

struct InterruptedCreation {
    inner: MemoryJournal,
    armed: AtomicBool,
    committed: Notify,
}

#[async_trait]
impl Journal for InterruptedCreation {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        self.inner.append(entry).await
    }
    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        if entries
            .iter()
            .any(|entry| matches!(entry.event, JournalEvent::TaskBatchCreated(_)))
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.inner.append(&entries[0]).await?;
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

#[tokio::test]
async fn cancelled_task_creation_recovers_the_complete_frozen_group_and_unadmitted_demand() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(InterruptedCreation {
        inner: MemoryJournal::default(),
        armed: AtomicBool::new(true),
        committed: Notify::new(),
    });
    let config = price_configuration();
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    for index in 0..6 {
        engine
            .ingest(change(&format!("price-{index}"), index + 10))
            .await
            .unwrap();
    }
    {
        let pending = engine.schedule_batches(100, 8, 2, MAX_JOURNAL_BATCH_BYTES);
        tokio::pin!(pending);
        tokio::select! {
            answer = &mut pending => panic!("creation acknowledgement was meant to remain uncertain: {answer:?}"),
            () = journal.committed.notified() => {},
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("creation never reached its durable prefix"),
        }
    }
    assert!(
        engine
            .schedule_batches(100, 8, 2, MAX_JOURNAL_BATCH_BYTES)
            .await
            .is_err()
    );
    let frozen: Vec<_> = journal
        .replay()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|entry| {
            if let JournalEvent::TaskBatchCreated(batch) = entry.event {
                Some(batch)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(frozen.len(), 1);
    assert_eq!(frozen[0].inputs.len(), 2);
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store, journal.clone(), config)
        .await
        .unwrap();
    assert_eq!(recovered.batches(), frozen);
    let additional = recovered
        .schedule_batches(100, 8, 2, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap();
    assert_eq!(additional.len(), 2);
    let mut inputs = BTreeSet::new();
    for batch in recovered.batches() {
        for input in &batch.inputs {
            assert!(inputs.insert(input.entity.clone()));
        }
        let results: Vec<_> = batch
            .inputs
            .iter()
            .map(|input| refresh(input, 100))
            .collect();
        recovered.apply_results(&results).await.unwrap();
    }
    assert_eq!(inputs.len(), 6);
    assert!(recovered.is_idle().await.unwrap());
}

#[tokio::test]
async fn legacy_singleton_task_created_records_recover_as_one_input_groups() {
    let config = price_configuration();
    let (mut engine, store, journal) = setup(config.clone()).await;
    engine.ingest(change("legacy", 10)).await.unwrap();
    let entity = commerce_entity("Price", "legacy");
    let state = store.get(&entity).await.unwrap().unwrap();
    let input = Task {
        id: "legacy-task-and-input-id".into(),
        entity,
        record_lifetime: state.version.lifetime,
        bounds: Bounds::at(10),
        metadata: state.metadata,
        kind: WorkKind::Refresh {
            subscription: config.projects[0].subscriptions[0].clone(),
        },
        created_at: 100,
        eligible_at: 12,
    };
    let old_wire = serde_json::json!({ "id": "legacy-entry", "event": { "TaskCreated": input } });
    let legacy: JournalEntry = serde_json::from_value(old_wire).unwrap();
    drop(engine);
    journal.append(&legacy).await.unwrap();
    let mut recovered = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    let groups = recovered.batches();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].id, input.id);
    assert_eq!(groups[0].inputs, vec![input.clone()]);
    assert!(matches!(
        recovered
            .apply_results(&[refresh(&input, 20)])
            .await
            .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(recovered.active_batch_count(), 0);
    assert!(recovered.is_idle().await.unwrap());
    drop(recovered);
    let mut reopened = Engine::open_checkpointed(store, journal, config)
        .await
        .unwrap();
    assert!(reopened.batches().is_empty());
    assert!(reopened.is_idle().await.unwrap());
}

#[tokio::test]
async fn one_free_worker_task_packs_compatible_inputs_across_alternating_work_kinds() {
    let (mut engine, _, _) = setup(commerce_configuration()).await;
    for index in 0..32 {
        engine
            .ingest(change(&format!("price-{index:04}"), 10))
            .await
            .unwrap();
    }
    let batches = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].inputs.len(),
        16,
        "alternating refresh/resolve candidates must not underfill the chosen contract"
    );
    assert!(
        batches[0]
            .inputs
            .iter()
            .all(|input| compatible(&batches[0].inputs[0], input))
    );
}

#[tokio::test]
async fn input_page_progress_is_independent_and_restart_repeats_only_unfinished_inputs() {
    let (mut engine, store, journal) = setup(product_configuration()).await;
    for id in ["a", "b", "c"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let batch = engine
        .schedule_batches(100, 1, 16, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    let a = batch
        .inputs
        .iter()
        .find(|input| input.entity.entity_id == "a")
        .unwrap();
    let b = batch
        .inputs
        .iter()
        .find(|input| input.entity.entity_id == "b")
        .unwrap();
    let c = batch
        .inputs
        .iter()
        .find(|input| input.entity.entity_id == "c")
        .unwrap();
    let target_a = Target {
        entity: commerce_entity("Variant", "a"),
        metadata: Metadata::new(),
    };
    let results = vec![
        TaskResult::Resolution {
            task_id: a.id.clone(),
            page: ResolutionPage {
                targets: vec![target_a.clone()],
                continuation: Some("a-page-two".into()),
            },
        },
        resolution(b, vec![]),
    ];
    let accepted = engine.apply_results(&results).await.unwrap();
    assert!(matches!(
        accepted[0],
        ApplyResult::Applied { finished: false }
    ));
    assert!(matches!(
        accepted[1],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(engine.continuation(&a.id).as_deref(), Some("a-page-two"));
    assert_eq!(engine.continuation(&c.id), None);
    let durable_target = store.get(&target_a.entity).await.unwrap().unwrap();
    let unfinished = engine.batches();
    assert_eq!(unfinished[0].id, batch.id);
    assert_eq!(unfinished[0].inputs, vec![a.clone(), c.clone()]);
    drop(engine);
    let mut recovered =
        Engine::open_checkpointed(store.clone(), journal.clone(), product_configuration())
            .await
            .unwrap();
    assert_eq!(recovered.batches(), unfinished);
    assert_eq!(
        recovered.continuation(&a.id),
        Some("a-page-two".into()),
        "checkpointed page state survives recovery"
    );
    assert!(!recovered.has_task(&b.id));
    recovered
        .apply_results(&[resolution(a, vec![target_a.clone()]), resolution(c, vec![])])
        .await
        .unwrap();
    assert_eq!(
        store.get(&target_a.entity).await.unwrap().unwrap(),
        durable_target,
        "repeating the unfinished input's already-durable target is an idempotent merge"
    );
    assert_eq!(recovered.active_batch_count(), 0);
    let completed_b = journal
        .replay()
        .await
        .unwrap()
        .iter()
        .filter(|entry| {
            matches!(&entry.event,
        JournalEvent::InputCompleted { task_id, .. } if task_id == &b.id)
        })
        .count();
    assert_eq!(completed_b, 1);
}

#[tokio::test]
async fn legacy_singleton_id_cannot_alias_an_active_multi_input_task_id() {
    let config = price_configuration();
    let (mut engine, store, journal) = setup(config.clone()).await;
    for id in ["a", "b", "z"] {
        engine.ingest(change(id, 10)).await.unwrap();
    }
    let batch = engine
        .schedule_batches(100, 1, 2, MAX_JOURNAL_BATCH_BYTES)
        .await
        .unwrap()
        .remove(0);
    let entity = commerce_entity("Price", "z");
    assert!(batch.inputs.iter().all(|input| input.entity != entity));
    let state = store.get(&entity).await.unwrap().unwrap();
    let malicious = Task {
        id: batch.id.clone(),
        entity,
        record_lifetime: state.version.lifetime,
        bounds: Bounds::at(10),
        metadata: state.metadata,
        kind: WorkKind::Refresh {
            subscription: config.projects[0].subscriptions[0].clone(),
        },
        created_at: 100,
        eligible_at: 12,
    };
    drop(engine);
    journal
        .append(&JournalEntry {
            id: "conflicting-legacy-identity".into(),
            event: JournalEvent::TaskCreated(malicious),
        })
        .await
        .unwrap();
    let recovered = Engine::open_checkpointed(store, journal, config).await;
    assert!(matches!(recovered, Err(Error::Invalid(_))));
}
