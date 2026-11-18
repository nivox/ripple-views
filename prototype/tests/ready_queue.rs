use async_trait::async_trait;
use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions, CoordinatorHandle},
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    ready::{ReadyQueueOptions, ReadyQueueSnapshot},
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

fn configuration() -> Configuration {
    let mut configuration = commerce_configuration();
    configuration.rules.clear();
    configuration.projects[0]
        .subscriptions
        .retain(|subscription| subscription.id == "s-product");
    configuration.projects[0].subscriptions[0]
        .view
        .stability_period = 0;
    configuration
}
fn change(index: usize, time: u64) -> Change {
    Change {
        entity: commerce_entity("Product", format!("{index:04}")),
        changed_at: time,
        metadata: Metadata::new(),
    }
}
fn settings(target: usize) -> ReadyQueueOptions {
    ReadyQueueOptions {
        target,
        max_inputs_per_task: 1,
        max_task_bytes: 4096,
        max_ready_bytes: 64 * 1024,
        retry_interval: Duration::from_secs(60),
        discovery_cache: None,
    }
}
async fn queue_when(
    handle: &CoordinatorHandle,
    predicate: impl Fn(&ReadyQueueSnapshot) -> bool,
) -> ReadyQueueSnapshot {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = handle.snapshot().await.unwrap().ready_queue.unwrap();
            if predicate(&snapshot) {
                return snapshot;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("queue condition never reached")
}

struct ProbeStore {
    inner: Arc<SqliteStore>,
    gate_scan: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
    reads: Mutex<Vec<Vec<EntityRef>>>,
    too_large: usize,
    malformed: u8,
}
impl ProbeStore {
    async fn new() -> Self {
        Self {
            inner: Arc::new(SqliteStore::memory().await.unwrap()),
            gate_scan: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            reads: Mutex::new(Vec::new()),
            too_large: usize::MAX,
            malformed: 0,
        }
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
    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        self.reads.lock().unwrap().push(entities.to_vec());
        if entities.len() > self.too_large {
            return Err(Error::ReadBatchTooLarge);
        }
        let mut records = self.inner.multi_get(entities).await?;
        if self.malformed == 1 {
            records.clear();
        }
        if self.malformed == 2
            && let Some(Some(record)) = records.first_mut()
        {
            record.entity.entity_id = "unrelated".into();
        }
        Ok(records)
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        self.inner.compare_and_set(v, s).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.inner.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(a, n).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        if n > 1 && self.gate_scan.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        self.inner.scan_pending(a, n).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hysteresis_and_ready_pulls_do_not_wait_for_refill_at_one_operation() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = ConcurrentCoordinator::open_ephemeral(
        store.clone(),
        configuration(),
        ConcurrentOptions {
            max_operations: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let handle = owner.handle();
    for index in 0..20 {
        handle.ingest(change(index, 10)).await.unwrap();
    }
    handle
        .configure_ready_queue(100, settings(4))
        .await
        .unwrap();
    let full = queue_when(&handle, |queue| queue.ready_tasks == 4 && !queue.refilling).await;
    assert_eq!(full.refill_calls, 1);
    assert!(
        handle.snapshot().await.unwrap().batches.is_empty(),
        "prepared work is not assigned"
    );
    let mut ids = BTreeSet::new();
    ids.insert(handle.take_ready().await.unwrap().unwrap().id);
    let above_low = handle.snapshot().await.unwrap().ready_queue.unwrap();
    assert_eq!(above_low.ready_tasks, 3);
    assert_eq!(above_low.refill_calls, 1);

    store.gate_scan.store(true, Ordering::SeqCst);
    ids.insert(handle.take_ready().await.unwrap().unwrap().id);
    tokio::time::timeout(Duration::from_secs(5), store.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    for _ in 0..2 {
        let batch = tokio::time::timeout(Duration::from_millis(250), handle.take_ready())
            .await
            .expect("pull waited behind storage")
            .unwrap()
            .unwrap();
        assert!(ids.insert(batch.id));
    }
    assert!(handle.take_ready().await.unwrap().is_none());
    store.release.add_permits(1);
    let refilled = queue_when(&handle, |queue| queue.ready_tasks == 4 && !queue.refilling).await;
    assert!(refilled.refill_calls >= 2);
    assert_eq!(refilled.claimed_tasks, 4);
    assert!(refilled.peak_ready_tasks <= 4);
    assert!(!handle.is_idle().await.unwrap());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_claims_are_unique_and_shutdown_preserves_unexecuted_demand() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner = ConcurrentCoordinator::open_ephemeral(
        store.clone(),
        configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let handle = owner.handle();
    for index in 0..16 {
        handle.ingest(change(index, 10)).await.unwrap();
    }
    handle
        .configure_ready_queue(100, settings(8))
        .await
        .unwrap();
    queue_when(&handle, |queue| queue.ready_tasks == 8).await;
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let h = handle.clone();
        jobs.spawn(async move { h.take_ready().await.unwrap().unwrap() });
    }
    let mut ids = BTreeSet::new();
    let mut entities = BTreeSet::new();
    while let Some(result) = jobs.join_next().await {
        let batch = result.unwrap();
        assert!(ids.insert(batch.id));
        assert!(entities.insert(batch.inputs[0].entity.clone()));
    }
    owner.shutdown().await.unwrap();
    assert!(handle.take_ready().await.is_err());
    let mut reopened = Engine::open_ephemeral(store, configuration())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .schedule_batches(100, 32, 1, 4096)
            .await
            .unwrap()
            .len(),
        16
    );
}

#[tokio::test]
async fn sparse_work_wakes_on_ingress_and_explicit_logical_time() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut c = configuration();
    c.projects[0].subscriptions[0].view.stability_period = 10;
    c.projects[0].subscriptions[0].view.max_latency = 100;
    let owner = ConcurrentCoordinator::open_ephemeral(store, c, ConcurrentOptions::default())
        .await
        .unwrap();
    let handle = owner.handle();
    handle.configure_ready_queue(10, settings(4)).await.unwrap();
    queue_when(&handle, |queue| queue.refill_calls >= 1 && !queue.refilling).await;
    assert!(handle.take_ready().await.unwrap().is_none());
    handle.ingest(change(0, 10)).await.unwrap();
    queue_when(&handle, |queue| queue.refill_calls >= 2 && !queue.refilling).await;
    assert!(handle.take_ready().await.unwrap().is_none());
    handle.set_ready_time(20).await.unwrap();
    queue_when(&handle, |queue| queue.ready_tasks == 1 && !queue.refilling).await;
    let batch = handle.take_ready().await.unwrap().unwrap();
    assert_eq!(batch.inputs.len(), 1);
    assert!(handle.set_ready_time(19).await.is_err());
    assert!(matches!(
        handle
            .apply_results(vec![TaskResult::Refresh {
                task_id: batch.inputs[0].id.clone(),
                covered_through: 21
            }])
            .await
            .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn actual_byte_headroom_pauses_without_failing_and_refills_after_a_pull() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner =
        ConcurrentCoordinator::open_ephemeral(store, configuration(), ConcurrentOptions::default())
            .await
            .unwrap();
    let handle = owner.handle();
    for index in 0..8 {
        handle.ingest(change(index, 10)).await.unwrap();
    }
    // Inputs fit a task, but the entire waiting queue holds only a few tasks.
    let mut q = settings(8);
    q.max_task_bytes = 1400;
    q.max_ready_bytes = 1400;
    handle.configure_ready_queue(100, q).await.unwrap();
    let before = queue_when(&handle, |queue| queue.ready_tasks > 0 && !queue.refilling).await;
    assert!(before.ready_tasks < 8);
    assert!(before.last_error.is_none());
    assert!(before.ready_bytes <= 1400);
    let first = handle.take_ready().await.unwrap().unwrap();
    let after = queue_when(&handle, |queue| {
        queue.prepared_tasks > before.prepared_tasks && !queue.refilling
    })
    .await;
    assert!(after.last_error.is_none());
    assert!(after.peak_ready_bytes <= 1400);
    assert!(!handle.snapshot().await.unwrap().active_task_ids.is_empty());
    assert!(first.inputs.len() == 1);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_singleton_is_an_explicit_refill_error_even_at_the_queue_byte_limit() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner =
        ConcurrentCoordinator::open_ephemeral(store, configuration(), ConcurrentOptions::default())
            .await
            .unwrap();
    let handle = owner.handle();
    handle.ingest(change(0, 10)).await.unwrap();
    let mut q = settings(2);
    q.max_task_bytes = 100;
    q.max_ready_bytes = 100;
    handle.configure_ready_queue(100, q).await.unwrap();
    let snapshot = queue_when(&handle, |queue| queue.last_error.is_some()).await;
    assert!(snapshot.last_error.unwrap().contains("cannot fit"));
    assert!(handle.take_ready().await.is_err());
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn validation_reads_only_selected_entities_and_splits_large_bulk_responses() {
    let mut probe = ProbeStore::new().await;
    probe.too_large = 2;
    let store = Arc::new(probe);
    let mut engine = Engine::open_ephemeral(store.clone(), configuration())
        .await
        .unwrap();
    for index in 0..20 {
        engine.ingest(change(index, 10)).await.unwrap();
    }
    let batches = engine.schedule_batches(100, 1, 4, 4096).await.unwrap();
    assert_eq!(batches[0].inputs.len(), 4);
    let reads = store.reads.lock().unwrap();
    assert_eq!(reads.iter().map(Vec::len).collect::<Vec<_>>(), [4, 2, 2]);
    let entities: BTreeSet<_> = reads.iter().flatten().collect();
    assert_eq!(entities.len(), 4, "unused discovery entities were re-read");
}

#[tokio::test]
async fn configuration_rejects_checkpointed_mode_and_invalid_bounds() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner = ConcurrentCoordinator::open_checkpointed(
        store,
        Arc::new(MemoryJournal::default()),
        configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    assert!(
        owner
            .handle()
            .configure_ready_queue(100, settings(4))
            .await
            .is_err()
    );
    owner.shutdown().await.unwrap();
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner =
        ConcurrentCoordinator::open_ephemeral(store, configuration(), ConcurrentOptions::default())
            .await
            .unwrap();
    assert!(
        owner
            .handle()
            .configure_ready_queue(100, settings(0))
            .await
            .is_err()
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn no_op_reconciliation_and_results_do_not_restart_sparse_refill_before_idle_checks() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = ConcurrentCoordinator::open_ephemeral(
        store.clone(),
        configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let handle = owner.handle();
    handle
        .configure_ready_queue(100, settings(4))
        .await
        .unwrap();
    queue_when(&handle, |queue| queue.refill_calls == 1 && !queue.refilling).await;
    store.gate_scan.store(true, Ordering::SeqCst);
    for _ in 0..8 {
        handle.reconcile().await.unwrap();
        assert!(handle.apply_results(Vec::new()).await.unwrap().is_empty());
        assert!(handle.is_idle().await.unwrap());
    }
    let snapshot = handle.snapshot().await.unwrap().ready_queue.unwrap();
    assert_eq!(
        snapshot.refill_calls, 1,
        "no-op observation woke background discovery"
    );
    assert!(!snapshot.refilling);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn prepared_assigned_and_reserved_inputs_share_the_live_capacity_limit() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner =
        ConcurrentCoordinator::open_ephemeral(store, configuration(), ConcurrentOptions::default())
            .await
            .unwrap();
    let handle = owner.handle();
    for index in 0..1056 {
        handle.ingest(change(index, 10)).await.unwrap();
    }
    let mut q = settings(64);
    q.max_inputs_per_task = 32;
    q.max_task_bytes = 64 * 1024;
    q.max_ready_bytes = 8 * 1024 * 1024;
    handle.configure_ready_queue(100, q).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = handle.snapshot().await.unwrap();
            assert!(snapshot.active_task_count + snapshot.reserved_task_count <= 1024);
            if snapshot.active_task_count == 1024 && snapshot.reserved_task_count == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let unassigned_id = handle
        .snapshot()
        .await
        .unwrap()
        .active_task_ids
        .into_iter()
        .next()
        .unwrap();
    assert!(
        handle
            .apply_results(vec![TaskResult::Refresh {
                task_id: unassigned_id,
                covered_through: 11
            }])
            .await
            .is_err()
    );
    let batch = handle.take_ready().await.unwrap().unwrap();
    let assigned = handle.snapshot().await.unwrap();
    assert_eq!(assigned.active_task_count, 1024);
    assert_eq!(assigned.batches.len(), 1);
    assert!(assigned.ready_queue.unwrap().ready_inputs < 1024);
    let answers = batch
        .inputs
        .iter()
        .map(|input| TaskResult::Refresh {
            task_id: input.id.clone(),
            covered_through: 11,
        })
        .collect();
    assert!(
        handle
            .apply_results(answers)
            .await
            .unwrap()
            .iter()
            .all(|outcome| matches!(outcome, ApplyResult::Applied { finished: true }))
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = handle.snapshot().await.unwrap();
            assert!(snapshot.active_task_count + snapshot.reserved_task_count <= 1024);
            if snapshot.active_task_count == 1024 && snapshot.reserved_task_count == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn provisional_validation_respects_task_bytes_and_rejects_malformed_read_results() {
    let store = Arc::new(ProbeStore::new().await);
    let mut engine = Engine::open_ephemeral(store.clone(), configuration())
        .await
        .unwrap();
    for index in 0..8 {
        let mut input = change(index, 10);
        input
            .metadata
            .insert("payload".into(), ["x".repeat(1600)].into());
        engine.ingest(input).await.unwrap();
    }
    let batches = engine.schedule_batches(100, 1, 8, 3000).await.unwrap();
    assert_eq!(batches[0].inputs.len(), 1);
    assert_eq!(
        store
            .reads
            .lock()
            .unwrap()
            .iter()
            .map(Vec::len)
            .sum::<usize>(),
        1
    );

    for malformed in [1, 2] {
        let mut probe = ProbeStore::new().await;
        probe.malformed = malformed;
        let mut engine = Engine::open_ephemeral(Arc::new(probe), configuration())
            .await
            .unwrap();
        engine.ingest(change(0, 10)).await.unwrap();
        assert!(engine.schedule_batches(100, 1, 8, 4096).await.is_err());
        assert_eq!(engine.active_task_count(), 0);
    }
}

struct PortableStore(Arc<SqliteStore>);
#[async_trait]
impl CoordinationStore for PortableStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.0.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.0.get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        self.0.compare_and_set(v, s).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.0.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.0.scan(a, n).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.0.scan_pending(a, n).await
    }
}

#[tokio::test]
async fn native_and_portable_multi_get_preserve_order_duplicates_absence_and_bounds() {
    for native in [false, true] {
        let inner = Arc::new(SqliteStore::memory().await.unwrap());
        let store: Arc<dyn CoordinationStore> = if native {
            inner.clone()
        } else {
            Arc::new(PortableStore(inner))
        };
        let mut engine = Engine::open_ephemeral(store.clone(), configuration())
            .await
            .unwrap();
        engine.ingest(change(1, 10)).await.unwrap();
        let present = change(1, 10).entity;
        let missing = change(9, 10).entity;
        let records = store
            .multi_get(&[missing, present.clone(), present.clone()])
            .await
            .unwrap();
        assert!(records[0].is_none());
        assert_eq!(records[1], records[2]);
        assert_eq!(records[1].as_ref().unwrap().entity, present);
        assert!(store.multi_get(&[]).await.unwrap().is_empty());
        assert!(
            store
                .multi_get(&vec![present.clone(); MAX_GET_BATCH_ITEMS + 1])
                .await
                .is_err()
        );
        assert_eq!(
            store
                .multi_get(&vec![present; MAX_GET_BATCH_ITEMS])
                .await
                .unwrap()
                .len(),
            MAX_GET_BATCH_ITEMS
        );
        let mut oversized = change(0, 10).entity;
        oversized.entity_id = "x".repeat(MAX_GET_BATCH_BYTES);
        assert!(store.multi_get(&[oversized]).await.is_err());
        let mut keys = Vec::new();
        for index in 0..9 {
            let mut input = change(index, 10);
            input
                .metadata
                .insert("payload".into(), ["x".repeat(1024 * 1024 - 1024)].into());
            keys.push(input.entity.clone());
            engine.ingest(input).await.unwrap();
        }
        assert!(matches!(
            store.multi_get(&keys).await,
            Err(Error::ReadBatchTooLarge)
        ));
    }
}
