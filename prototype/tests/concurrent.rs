use async_trait::async_trait;
use ripple_views::{
    batching::{BatchedJournal, BatchedStore},
    concurrent::*,
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::*,
    storage::SqliteStore,
    *,
};
use std::{
    collections::BTreeSet,
    future::{Future, poll_fn},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};
use tokio::sync::Semaphore;

struct Gate {
    armed: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
impl Gate {
    fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
    async fn block(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
    }
    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.entered.acquire())
            .await
            .expect("gate never reached")
            .unwrap()
            .forget();
    }
    fn release(&self) {
        self.release.add_permits(1);
    }
}
struct ProbeStore {
    inner: Arc<SqliteStore>,
    entity: EntityRef,
    gate: Gate,
    batches: Mutex<Vec<usize>>,
    fail: AtomicUsize,
}
impl ProbeStore {
    async fn new(entity: EntityRef) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(SqliteStore::memory().await.unwrap()),
            entity,
            gate: Gate::new(),
            batches: Mutex::new(vec![]),
            fail: AtomicUsize::new(0),
        })
    }
}
#[async_trait]
impl CoordinationStore for ProbeStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        let mut result = self
            .compare_and_set_batch(&[CasWrite {
                expected: v.cloned(),
                replacement: s.clone(),
            }])
            .await;
        match result.remove(0) {
            CasOutcome::Applied => Ok(true),
            CasOutcome::Conflict => Ok(false),
            CasOutcome::Unknown(e) => Err(e),
        }
    }
    async fn compare_and_set_batch(&self, w: &[CasWrite]) -> Vec<CasOutcome> {
        self.batches.lock().unwrap().push(w.len());
        if w.iter().any(|w| w.replacement.entity == self.entity) {
            self.gate.block().await;
        }
        if self
            .fail
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return w
                .iter()
                .map(|_| CasOutcome::Unknown(Error::Backend("injected retryable failure".into())))
                .collect();
        }
        self.inner.compare_and_set_batch(w).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.inner.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(a, n).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(a, n).await
    }
}
struct ProbeJournal {
    inner: Arc<MemoryJournal>,
    gate: Gate,
    event: usize,
    fail: AtomicBool,
    batches: Mutex<Vec<usize>>,
}
impl ProbeJournal {
    fn new(event: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(MemoryJournal::default()),
            gate: Gate::new(),
            event,
            fail: AtomicBool::new(false),
            batches: Mutex::new(vec![]),
        })
    }
    fn matches(&self, entry: &JournalEntry) -> bool {
        matches!(
            (&entry.event, self.event),
            (JournalEvent::TaskCreated(_), 1)
                | (JournalEvent::InputCompleted { .. }, 2)
                | (JournalEvent::Reconciled { .. }, 3)
                | (JournalEvent::TaskBatchCreated(_), 4)
        )
    }
}
#[async_trait]
impl Journal for ProbeJournal {
    async fn append(&self, e: &JournalEntry) -> Result<u64> {
        Ok(self.append_batch(std::slice::from_ref(e)).await?[0])
    }
    async fn append_batch(&self, e: &[JournalEntry]) -> Result<Vec<u64>> {
        self.batches.lock().unwrap().push(e.len());
        let positions = self.inner.append_batch(e).await?;
        if e.iter().any(|e| self.matches(e)) {
            self.gate.block().await;
            if self.fail.swap(false, Ordering::SeqCst) {
                return Err(Error::Backend(
                    "injected lost durable journal acknowledgement".into(),
                ));
            }
        }
        Ok(positions)
    }
    async fn read(&self, f: u64, n: usize) -> Result<JournalPage> {
        self.inner.read(f, n).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}
fn change(id: &str, time: u64) -> Change {
    Change {
        entity: commerce_entity("Price", id),
        changed_at: time,
        metadata: Metadata::new(),
    }
}
fn resolution(task: &Task, target: EntityRef, label: &str) -> TaskResult {
    TaskResult::Resolution {
        task_id: task.id.clone(),
        page: ResolutionPage {
            targets: vec![Target {
                entity: target,
                metadata: [("routing".into(), [label.into()].into())].into(),
            }],
            continuation: None,
        },
    }
}
fn empty_result(task: &Task) -> TaskResult {
    match task.kind {
        WorkKind::Resolve { .. } => TaskResult::Resolution {
            task_id: task.id.clone(),
            page: ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        },
        WorkKind::Refresh { .. } => TaskResult::Refresh {
            task_id: task.id.clone(),
            covered_through: 100,
        },
    }
}
async fn actor(
    store: Arc<dyn CoordinationStore>,
    journal: Arc<dyn Journal>,
) -> ConcurrentCoordinator {
    ConcurrentCoordinator::open_checkpointed(
        store,
        journal,
        commerce_configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap()
}
async fn parked<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_shared_target_conflict_and_ingress_preserve_every_demand() {
    let target = commerce_entity("Variant", "shared");
    let store = ProbeStore::new(target.clone()).await;
    let journal = Arc::new(MemoryJournal::default());
    let coordinator = actor(store.clone(), journal.clone()).await;
    let handle = coordinator.handle();
    handle.ingest(change("a", 10)).await.unwrap();
    handle.ingest(change("b", 20)).await.unwrap();
    let tasks = handle.schedule(100, 16).await.unwrap();
    let a = tasks
        .iter()
        .find(|t| t.entity.entity_id == "a" && matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    let b = tasks
        .iter()
        .find(|t| t.entity.entity_id == "b" && matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    store.gate.arm();
    let first = resolution(a, target.clone(), "a");
    let h = handle.clone();
    let job = tokio::spawn(async move { h.apply_results(vec![first]).await });
    store.gate.entered().await;
    handle.ingest(change("a", 30)).await.unwrap();
    assert!(matches!(
        handle
            .apply_results(vec![resolution(b, target.clone(), "b")])
            .await
            .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    store.gate.release();
    assert!(matches!(
        job.await.unwrap().unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    let shared = store.get(&target).await.unwrap().unwrap();
    assert_eq!(
        shared.metadata["routing"],
        BTreeSet::from(["a".into(), "b".into()])
    );
    assert_eq!(
        shared.impacts["variant-product"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 20
        })
    );
    let source = store.get(&a.entity).await.unwrap().unwrap();
    assert_eq!(
        source.impacts["price-variant"].bounds,
        Some(Bounds {
            earliest: 10,
            latest: 30
        })
    );
    assert!(handle.snapshot().await.unwrap().metrics.peak_operations >= 2);
    coordinator.shutdown().await.unwrap();
    let mut reopened = Engine::open_checkpointed(store, journal, commerce_configuration())
        .await
        .unwrap();
    assert!(!reopened.is_idle().await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_keeps_result_owned_and_overlapping_submission_is_rejected() {
    let target = commerce_entity("Variant", "blocked");
    let store = ProbeStore::new(target.clone()).await;
    let coordinator = actor(store.clone(), Arc::new(MemoryJournal::default())).await;
    let handle = coordinator.handle();
    handle.ingest(change("a", 10)).await.unwrap();
    let task = handle.schedule(100, 1).await.unwrap().remove(0);
    let input = resolution(&task, target.clone(), "accepted");
    store.gate.arm();
    let h = handle.clone();
    let original = input.clone();
    let caller = tokio::spawn(async move { h.apply_results(vec![original]).await });
    store.gate.entered().await;
    assert!(handle.apply_results(vec![input]).await.is_err());
    caller.abort();
    let _ = caller.await;
    store.gate.release();
    let metrics = coordinator.shutdown().await.unwrap();
    assert!(metrics.operations_completed >= 3);
    assert!(store.get(&target).await.unwrap().is_some());
    assert!(handle.snapshot().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_admission_keeps_slot_reserved_until_durable_installation() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = ProbeJournal::new(1);
    let coordinator = actor(store, journal.clone()).await;
    let h = coordinator.handle();
    h.ingest(change("a", 10)).await.unwrap();
    journal.gate.arm();
    let h1 = h.clone();
    let caller = tokio::spawn(async move { h1.schedule(100, 1).await });
    journal.gate.entered().await;
    let snapshot = h.snapshot().await.unwrap();
    assert_eq!(snapshot.reserved_task_count, 1);
    assert!(snapshot.tasks.is_empty());
    assert!(h.schedule(100, 1).await.unwrap().is_empty());
    caller.abort();
    let _ = caller.await;
    journal.gate.release();
    coordinator.shutdown().await.unwrap();
    let entries = journal.inner.replay().await.unwrap();
    assert_eq!(
        entries
            .iter()
            .filter(|entry| matches!(entry.event, JournalEvent::TaskCreated(_)))
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_batch_admission_advances_round_robin_after_durable_installation() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = ProbeJournal::new(4);
    let coordinator = actor(store, journal.clone()).await;
    let h = coordinator.handle();
    for id in ["a", "b"] {
        h.ingest(change(id, 10)).await.unwrap();
    }
    let product = Change {
        entity: commerce_entity("Product", "product"),
        changed_at: 10,
        metadata: Metadata::new(),
    };
    h.ingest(product.clone()).await.unwrap();
    journal.gate.arm();
    let caller_handle = h.clone();
    let caller =
        tokio::spawn(async move { caller_handle.schedule_batches(100, 1, 1, 1024 * 1024).await });
    journal.gate.entered().await;
    caller.abort();
    let _ = caller.await;
    // An unrelated operation finishes from a fragment carrying the old cursor.
    h.ingest(product).await.unwrap();
    journal.gate.release();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if h.snapshot().await.unwrap().reserved_batch_count == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled caller's admission did not finish");
    let next = h.schedule_batches(100, 1, 1, 1024 * 1024).await.unwrap();
    assert!(matches!(next[0].inputs[0].kind, WorkKind::Refresh { .. }));
    assert_eq!(next[0].inputs[0].entity.entity_type, "Price");
    let next = h.schedule_batches(100, 1, 1, 1024 * 1024).await.unwrap();
    assert_eq!(next[0].inputs[0].entity.entity_type, "Product");
    coordinator.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncertain_journal_append_globally_fences_another_pending_result() {
    let target = commerce_entity("Variant", "blocked");
    let store = ProbeStore::new(target.clone()).await;
    let journal = ProbeJournal::new(2);
    let coordinator = actor(store.clone(), journal.clone()).await;
    let h = coordinator.handle();
    h.ingest(change("a", 10)).await.unwrap();
    h.ingest(change("b", 10)).await.unwrap();
    let tasks = h.schedule(100, 16).await.unwrap();
    let a = tasks
        .iter()
        .find(|t| t.entity.entity_id == "a" && matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    let b = tasks
        .iter()
        .find(|t| t.entity.entity_id == "b" && matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    store.gate.arm();
    let input = resolution(b, target.clone(), "b");
    let h2 = h.clone();
    let blocked = tokio::spawn(async move { h2.apply_results(vec![input]).await });
    store.gate.entered().await;
    journal.fail.store(true, Ordering::SeqCst);
    assert!(h.apply_results(vec![empty_result(a)]).await.is_err());
    assert!(h.snapshot().await.unwrap().poisoned);
    assert!(h.ingest(change("c", 10)).await.is_err());
    store.gate.release();
    assert!(blocked.await.unwrap().is_err());
    assert!(coordinator.shutdown().await.is_err());
    let entries = journal.inner.replay().await.unwrap();
    assert!(
        !entries.iter().any(
            |e| matches!(&e.event,JournalEvent::InputCompleted {task_id,..} if task_id==&b.id)
        )
    );
    let recovered =
        Engine::open_checkpointed(store, journal.inner.clone(), commerce_configuration())
            .await
            .unwrap();
    assert!(recovered.has_task(&b.id));
    assert!(!recovered.has_task(&a.id));
}

fn state(id: &str) -> EntityState {
    EntityState {
        entity: commerce_entity("Price", id),
        version: Version {
            lifetime: format!("l-{id}"),
            sequence: 1,
        },
        metadata: Metadata::new(),
        impacts: Default::default(),
        refreshes: Default::default(),
    }
}
#[tokio::test]
async fn automatic_cas_batches_route_conflicts_and_preserve_accepted_cancelled_writes() {
    let store = ProbeStore::new(commerce_entity("Price", "first")).await;
    store.initialize(&commerce_configuration()).await.unwrap();
    let writer = BatchedStore::new(store.clone(), 8).unwrap();
    store.gate.arm();
    let first_state = state("first");
    let mut first = Box::pin(writer.compare_and_set(None, &first_state));
    parked(first.as_mut()).await;
    store.gate.entered().await;
    let good_state = state("good");
    let mut bad_state = state("bad");
    let cancelled_state = state("cancelled");
    let expected = bad_state.version.clone();
    bad_state.version.sequence = 2;
    let mut good = Box::pin(writer.compare_and_set(None, &good_state));
    let mut bad = Box::pin(writer.compare_and_set(Some(&expected), &bad_state));
    let mut cancelled = Box::pin(writer.compare_and_set(None, &cancelled_state));
    parked(good.as_mut()).await;
    parked(bad.as_mut()).await;
    parked(cancelled.as_mut()).await;
    drop(cancelled);
    store.gate.release();
    assert!(first.await.unwrap());
    assert!(good.await.unwrap());
    assert!(!bad.await.unwrap());
    writer.flush().await.unwrap();
    assert!(store.get(&cancelled_state.entity).await.unwrap().is_some());
    assert_eq!(*store.batches.lock().unwrap(), vec![1, 3]);
    writer.shutdown().await.unwrap();
}
#[tokio::test]
async fn repeated_cas_keys_keep_fifo_outcomes_across_physical_batches() {
    let store = ProbeStore::new(commerce_entity("Price", "first")).await;
    store.initialize(&commerce_configuration()).await.unwrap();
    let writer = BatchedStore::new(store.clone(), 8).unwrap();
    store.gate.arm();
    let first_state = state("first");
    let mut first = Box::pin(writer.compare_and_set(None, &first_state));
    parked(first.as_mut()).await;
    store.gate.entered().await;
    let one = state("same");
    let mut two = one.clone();
    two.version.sequence = 2;
    let mut a = Box::pin(writer.compare_and_set(None, &one));
    let mut b = Box::pin(writer.compare_and_set(Some(&one.version), &two));
    parked(a.as_mut()).await;
    parked(b.as_mut()).await;
    store.gate.release();
    assert!(first.await.unwrap());
    assert!(a.await.unwrap());
    assert!(b.await.unwrap());
    assert_eq!(
        store
            .get(&one.entity)
            .await
            .unwrap()
            .unwrap()
            .version
            .sequence,
        2
    );
    assert_eq!(*store.batches.lock().unwrap(), vec![1, 1, 1]);
    writer.shutdown().await.unwrap();
}
fn entry(id: &str) -> JournalEntry {
    JournalEntry {
        id: id.into(),
        event: JournalEvent::Initialized {
            storage_id: id.into(),
            configuration: commerce_configuration(),
        },
    }
}
#[tokio::test]
async fn automatic_journal_grouping_routes_offsets_and_does_not_cancel_accepted_appends() {
    let journal = Arc::new(MemoryJournal::default());
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut engine = Engine::open_checkpointed(store, journal.clone(), commerce_configuration())
        .await
        .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let gate_journal = ProbeJournal::new(1);
    let writer2 = BatchedJournal::new(gate_journal.clone(), 8).unwrap();
    gate_journal.gate.arm();
    let creation = JournalEntry {
        id: "creation".into(),
        event: JournalEvent::TaskCreated(task),
    };
    let mut first = Box::pin(writer2.append(&creation));
    parked(first.as_mut()).await;
    gate_journal.gate.entered().await;
    let a_entry = entry("a");
    let b_entry = entry("b");
    let c_entry = entry("c");
    let mut a = Box::pin(writer2.append(&a_entry));
    let mut b = Box::pin(writer2.append(&b_entry));
    let mut c = Box::pin(writer2.append(&c_entry));
    parked(a.as_mut()).await;
    parked(b.as_mut()).await;
    parked(c.as_mut()).await;
    drop(c);
    gate_journal.gate.release();
    let first_offset = first.await.unwrap();
    let a_offset = a.await.unwrap();
    let b_offset = b.await.unwrap();
    assert!(first_offset < a_offset && a_offset < b_offset);
    writer2.flush().await.unwrap();
    assert_eq!(gate_journal.len().await.unwrap(), 4);
    assert_eq!(*gate_journal.batches.lock().unwrap(), vec![1, 3]);
    writer2.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commerce_parallelism_sweep_has_identical_outputs_and_reopens_file_locks() {
    for file in [false, true] {
        for parallelism in [1, 4, 16] {
            let directory = tempfile::tempdir().unwrap();
            let backend: Box<dyn BackendFactory> = if file {
                Box::new(SqliteFileBackend::new(directory.path()))
            } else {
                Box::new(SqliteMemoryBackend)
            };
            let fixture = commerce_scenario(16);
            let changes = fixture.changes.clone();
            let config = fixture.configuration.clone();
            let mut runner = ConcurrentScenarioRunner::open_checkpointed(
                backend.as_ref(),
                fixture,
                ConcurrentOptions {
                    max_operations: 4,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            runner.ingest(changes).await.unwrap();
            let report = tokio::time::timeout(
                Duration::from_secs(30),
                runner.run_with_options(
                    100,
                    RunOptions {
                        parallelism,
                        result_batch: 4,
                        ..Default::default()
                    },
                ),
            )
            .await
            .expect("driver hung")
            .unwrap();
            assert_eq!(report.tasks_created, 64);
            assert_eq!(report.tasks_completed, 64);
            assert_eq!(report.worker_execution.count, 64);
            assert_eq!(report.task_lifetime.count, 64);
            assert!(report.coordinator_occupancy <= 1.0);
            assert!(report.peak_coordination_operations <= 4);
            assert!(report.peak_result_backlog <= parallelism);
            for i in 0..16 {
                let output = runner
                    .workers
                    .output(
                        &commerce_entity("Product", format!("product-{i:08}")),
                        "s-product",
                    )
                    .await
                    .unwrap();
                assert_eq!(output.covered_through, 100);
                assert_eq!(
                    output.value,
                    serde_json::json!([{"name":format!("Product {i}")},{"sku":format!("sku-{i}")},{"centAmount":i+100}])
                );
            }
            let handles = runner.close().await.unwrap();
            assert_eq!(handles.journal.len().await.unwrap(), 193);
            let mut reopened =
                Engine::open_checkpointed(handles.store, handles.journal, config.clone())
                    .await
                    .unwrap();
            assert!(reopened.is_idle().await.unwrap());
            drop(reopened);
            drop(handles.diagnostics);
            if file {
                let handles = backend.open().await.unwrap();
                let mut reopened =
                    Engine::open_checkpointed(handles.store, handles.journal, config)
                        .await
                        .unwrap();
                assert!(reopened.is_idle().await.unwrap());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_refresh_cas_keeps_events_arriving_during_publication() {
    let entity = commerce_entity("Price", "a");
    let store = ProbeStore::new(entity.clone()).await;
    let coordinator = actor(store.clone(), Arc::new(MemoryJournal::default())).await;
    let handle = coordinator.handle();
    handle.ingest(change("a", 10)).await.unwrap();
    let tasks = handle.schedule(200, 8).await.unwrap();
    let refresh = tasks
        .iter()
        .find(|task| matches!(task.kind, WorkKind::Refresh { .. }))
        .unwrap();
    let input = TaskResult::Refresh {
        task_id: refresh.id.clone(),
        covered_through: 100,
    };
    store.gate.arm();
    let h = handle.clone();
    let job = tokio::spawn(async move { h.apply_results(vec![input]).await });
    store.gate.entered().await;
    handle.ingest(change("a", 150)).await.unwrap();
    store.gate.release();
    assert!(matches!(
        job.await.unwrap().unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    let state = store.get(&entity).await.unwrap().unwrap();
    assert_eq!(
        state.refreshes["s-price"].bounds,
        Some(Bounds {
            earliest: 100,
            latest: 150
        })
    );
    assert_eq!(state.refreshes["s-price"].covered_through, Some(100));
    coordinator.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_resolver_reconciliation_cannot_clear_recreated_lifetime() {
    let entity = commerce_entity("Price", "a");
    let store = ProbeStore::new(entity.clone()).await;
    let coordinator = actor(store.clone(), Arc::new(MemoryJournal::default())).await;
    let handle = coordinator.handle();
    handle.ingest(change("a", 10)).await.unwrap();
    let task = handle.schedule(100, 1).await.unwrap().remove(0);
    store.gate.arm();
    let input = empty_result(&task);
    let h = handle.clone();
    let job = tokio::spawn(async move { h.apply_results(vec![input]).await });
    store.gate.entered().await;
    let before = store.get(&entity).await.unwrap().unwrap();
    assert!(store.delete(&entity, &before.version).await.unwrap());
    handle.ingest(change("a", 30)).await.unwrap();
    let recreated = store.get(&entity).await.unwrap().unwrap();
    assert_ne!(before.version.lifetime, recreated.version.lifetime);
    store.gate.release();
    assert!(matches!(
        job.await.unwrap().unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    assert_eq!(store.get(&entity).await.unwrap().unwrap(), recreated);
    coordinator.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ingress_to_one_entity_preserves_bounds_and_routing_evidence() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let writer = BatchedStore::new(store.clone(), 8).unwrap();
    let coordinator = actor(Arc::new(writer.clone()), Arc::new(MemoryJournal::default())).await;
    let handle = coordinator.handle();
    let mut jobs = tokio::task::JoinSet::new();
    for timestamp in 1..=32 {
        let h = handle.clone();
        jobs.spawn(async move {
            let mut event = change("a", timestamp);
            event.metadata = [("routing".into(), [timestamp.to_string()].into())].into();
            h.ingest(event).await
        });
    }
    while let Some(result) = jobs.join_next().await {
        result.unwrap().unwrap();
    }
    let state = store
        .get(&commerce_entity("Price", "a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.metadata["routing"].len(), 32);
    assert_eq!(
        state.impacts["price-variant"].bounds,
        Some(Bounds {
            earliest: 1,
            latest: 32
        })
    );
    coordinator.shutdown().await.unwrap();
    writer.shutdown().await.unwrap();
}

#[tokio::test]
async fn journal_combiner_failure_fences_queued_and_future_callers() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut engine = Engine::open_checkpointed(
        store,
        Arc::new(MemoryJournal::default()),
        commerce_configuration(),
    )
    .await
    .unwrap();
    engine.ingest(change("a", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let journal = ProbeJournal::new(1);
    let writer = BatchedJournal::new(journal.clone(), 8).unwrap();
    journal.gate.arm();
    journal.fail.store(true, Ordering::SeqCst);
    let creation = JournalEntry {
        id: "created".into(),
        event: JournalEvent::TaskCreated(task),
    };
    let mut first = Box::pin(writer.append(&creation));
    parked(first.as_mut()).await;
    journal.gate.entered().await;
    let later = entry("later");
    let mut second = Box::pin(writer.append(&later));
    parked(second.as_mut()).await;
    journal.gate.release();
    assert!(first.await.is_err());
    assert!(second.await.is_err());
    assert!(writer.is_poisoned());
    assert!(writer.append(&entry("future")).await.is_err());
    assert!(writer.flush().await.is_err());
    assert_eq!(journal.len().await.unwrap(), 1);
    writer.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_driver_keeps_paginated_fanout_in_order() {
    let mut fixture = commerce_scenario(16);
    fixture.page_size = 1;
    fixture.changes.truncate(1);
    let price = fixture.changes[0].entity.clone();
    let targets = (0..16)
        .map(|index| Target {
            entity: commerce_entity("Variant", format!("variant-{index:08}")),
            metadata: Metadata::new(),
        })
        .collect();
    fixture
        .relationships
        .insert(("price-variant".into(), price), targets);
    let changes = fixture.changes.clone();
    let mut runner = ConcurrentScenarioRunner::open_checkpointed(
        &SqliteMemoryBackend,
        fixture,
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    runner.ingest(changes).await.unwrap();
    let report = runner
        .run_with_options(
            100,
            RunOptions {
                parallelism: 16,
                result_batch: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.tasks_completed, 34);
    assert_eq!(report.resolver_pages, 32);
    assert_eq!(report.materializations, 17);
    assert_eq!(runner.workers.outputs().await.len(), 17);
    assert_eq!(report.worker_execution.count, 49);
    runner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operation_budget_one_drains_accepted_mailbox_requests_on_shutdown() {
    let store = ProbeStore::new(commerce_entity("Price", "a")).await;
    let coordinator = ConcurrentCoordinator::open_checkpointed(
        store.clone(),
        Arc::new(MemoryJournal::default()),
        commerce_configuration(),
        ConcurrentOptions {
            max_operations: 1,
            mailbox_capacity: 2,
        },
    )
    .await
    .unwrap();
    let handle = coordinator.handle();
    store.gate.arm();
    let mut a = Box::pin(handle.ingest(change("a", 10)));
    parked(a.as_mut()).await;
    store.gate.entered().await;
    let mut b = Box::pin(handle.ingest(change("b", 20)));
    parked(b.as_mut()).await;
    drop(b);
    let shutdown = tokio::spawn(coordinator.shutdown());
    store.gate.release();
    a.await.unwrap();
    let metrics = shutdown.await.unwrap().unwrap();
    assert_eq!(metrics.peak_operations, 1);
    assert_eq!(metrics.operations_completed, 2);
    assert!(
        store
            .get(&commerce_entity("Price", "b"))
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit concurrent scale qualification; RIPPLE_SCALE_ENTITIES defaults to 1000"]
async fn concurrent_scale_commerce() {
    let products = std::env::var("RIPPLE_SCALE_ENTITIES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000);
    for file in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let backend: Box<dyn BackendFactory> = if file {
            Box::new(SqliteFileBackend::new(directory.path()))
        } else {
            Box::new(SqliteMemoryBackend)
        };
        let fixture = commerce_scenario(products);
        let changes = fixture.changes.clone();
        let mut runner = ConcurrentScenarioRunner::open_checkpointed(
            backend.as_ref(),
            fixture,
            ConcurrentOptions::default(),
        )
        .await
        .unwrap();
        runner.ingest(changes).await.unwrap();
        let report = runner
            .run_with_options(
                100,
                RunOptions {
                    parallelism: 32,
                    max_admitted_tasks: 1024,
                    max_steps: products * 32 + 1024,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(report.tasks_completed, products * 4);
        assert_eq!(report.tasks_created, products * 4);
        assert!(report.peak_admitted_tasks <= 1024);
        assert_eq!(runner.workers.outputs().await.len(), products * 2);
        for i in 0..products {
            let product = runner
                .workers
                .output(
                    &commerce_entity("Product", format!("product-{i:08}")),
                    "s-product",
                )
                .await
                .unwrap();
            assert_eq!(product.covered_through, 100);
            assert_eq!(
                product.value,
                serde_json::json!([{"name":format!("Product {i}")},{"sku":format!("sku-{i}")},{"centAmount":i+100}])
            );
            let price = runner
                .workers
                .output(
                    &commerce_entity("Price", format!("price-{i:08}")),
                    "s-price",
                )
                .await
                .unwrap();
            assert_eq!(price.covered_through, 100);
            assert_eq!(price.value, serde_json::json!([{"centAmount":i+100}]));
        }
        println!(
            "{name}: products={products} tasks={} drain_seconds={:.3} tasks_per_second={:.1} peak_operations={} owner_occupancy={:.3}",
            report.tasks_completed,
            report.elapsed_seconds,
            report.completed_tasks_per_second,
            report.peak_coordination_operations,
            report.coordinator_occupancy,
            name = backend.name()
        );
        let handles = runner.close().await.unwrap();
        let mut cursor = None;
        loop {
            let states = handles.store.scan(cursor.as_deref(), 256).await.unwrap();
            if states.is_empty() {
                break;
            }
            assert!(states.iter().all(|state| !state.has_pending()));
            cursor = states.last().map(|state| state.entity.key());
        }
        assert_eq!(
            handles.journal.len().await.unwrap(),
            products as u64 * 12 + 1
        );
    }
}
