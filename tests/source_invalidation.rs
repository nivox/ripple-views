use async_trait::async_trait;
use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions, CoordinatorHandle},
    engine::{ApplyResult, TaskResult},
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
    let mut c = commerce_configuration();
    c.rules.clear();
    c.projects[0].subscriptions.retain(|s| s.id == "s-product");
    c.projects[0].subscriptions[0].view.stability_period = 0;
    c
}
fn change(index: usize, time: u64) -> Change {
    Change {
        entity: commerce_entity("Product", format!("{index:04}")),
        changed_at: time,
        metadata: Metadata::new(),
    }
}
fn settings(target: usize, inputs: usize) -> ReadyQueueOptions {
    ReadyQueueOptions {
        target,
        max_inputs_per_task: inputs,
        max_task_bytes: 32 * 1024,
        max_ready_bytes: 1024 * 1024,
        retry_interval: Duration::from_secs(60),
        discovery_cache: Some(Default::default()),
    }
}
async fn queue_when(
    handle: &CoordinatorHandle,
    predicate: impl Fn(&ReadyQueueSnapshot) -> bool,
) -> ReadyQueueSnapshot {
    let mut last = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let q = handle.snapshot().await.unwrap().ready_queue.unwrap();
            assert!(q.last_error.is_none(), "{:?}", q.last_error);
            if predicate(&q) {
                return q;
            }
            last = Some(q);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("queue condition not reached: {error}; last {last:?}"))
}
struct UnusedJournal;
#[async_trait]
impl Journal for UnusedJournal {
    async fn append(&self, _: &JournalEntry) -> Result<u64> {
        panic!("ephemeral cancellation used journal")
    }
    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        panic!("ephemeral cancellation replayed journal")
    }
    async fn len(&self) -> Result<u64> {
        panic!("ephemeral cancellation inspected journal")
    }
    async fn read(&self, _: u64, _: usize) -> Result<JournalPage> {
        panic!("ephemeral cancellation read journal")
    }
}
async fn owner(
    store: Arc<dyn CoordinationStore>,
    c: Configuration,
    policy: SchedulingPolicy,
) -> ConcurrentCoordinator {
    ConcurrentCoordinator::open_with_policy(
        store,
        Arc::new(UnusedJournal),
        c,
        ConcurrentOptions {
            max_operations: 4,
            ..Default::default()
        },
        policy,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn changed_input_is_replaced_without_losing_clean_siblings_or_durable_demand() {
    for policy in [SchedulingPolicy::RoundRobin, SchedulingPolicy::MaxLatency] {
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let owner = owner(store.clone(), configuration(), policy).await;
        let h = owner.handle();
        for index in 0..3 {
            h.ingest(change(index, 10)).await.unwrap();
        }
        h.configure_ready_queue(100, settings(2, 3)).await.unwrap();
        queue_when(&h, |q| q.ready_inputs == 3 && !q.refilling).await;
        let before = h.snapshot().await.unwrap();
        let original_batch = before.active_batch_ids.iter().next().unwrap().clone();
        let mut update = change(0, 20);
        update
            .metadata
            .insert("routing".into(), ["new".into()].into());
        h.ingest(update).await.unwrap();
        let q = queue_when(&h, |q| {
            q.invalidated_inputs == 1 && q.ready_inputs == 3 && !q.refilling
        })
        .await;
        assert_eq!(q.invalidated_tasks, 0);
        let siblings = h.take_ready().await.unwrap().unwrap();
        assert_eq!(siblings.id, original_batch);
        assert_eq!(
            siblings
                .inputs
                .iter()
                .map(|i| &i.entity)
                .collect::<Vec<_>>(),
            [&change(1, 10).entity, &change(2, 10).entity]
        );
        assert!(
            siblings
                .inputs
                .iter()
                .all(|input| before.active_task_ids.contains(&input.id))
        );
        let replacement = h.take_ready().await.unwrap().unwrap();
        let fresh = &replacement.inputs[0];
        assert_eq!(
            q.ready_bytes,
            serde_json::to_vec(&siblings).unwrap().len()
                + serde_json::to_vec(&replacement).unwrap().len()
        );
        assert_eq!(fresh.entity, change(0, 20).entity);
        assert!(!before.active_task_ids.contains(&fresh.id));
        assert_eq!(
            fresh.bounds,
            Bounds {
                earliest: 10,
                latest: 20
            }
        );
        assert_eq!(fresh.metadata["routing"], ["new".into()].into());
        let old_id = before
            .active_task_ids
            .difference(&siblings.inputs.iter().map(|i| i.id.clone()).collect())
            .next()
            .unwrap()
            .clone();
        assert!(
            h.apply_results(vec![TaskResult::Refresh {
                task_id: old_id,
                covered_through: 100
            }])
            .await
            .is_err()
        );
        assert!(
            store
                .get(&fresh.entity)
                .await
                .unwrap()
                .unwrap()
                .has_pending()
        );
        owner.shutdown().await.unwrap();
        let mut reopened = Engine::open_ephemeral(store, configuration())
            .await
            .unwrap();
        assert_eq!(
            reopened
                .schedule_batches(100, 8, 32, 32 * 1024)
                .await
                .unwrap()
                .iter()
                .map(|b| b.inputs.len())
                .sum::<usize>(),
            3
        );
    }
}

#[tokio::test]
async fn duplicate_input_keeps_preparation_and_assigned_work_is_never_cancelled() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    h.ingest(change(0, 10)).await.unwrap();
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let before = h.snapshot().await.unwrap().active_task_ids;
    h.ingest(change(0, 10)).await.unwrap();
    let after = h.snapshot().await.unwrap();
    assert_eq!(after.active_task_ids, before);
    assert_eq!(after.ready_queue.unwrap().invalidated_inputs, 0);
    let old = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
    h.ingest(change(0, 20)).await.unwrap();
    assert!(
        h.snapshot()
            .await
            .unwrap()
            .active_task_ids
            .contains(&old.id)
    );
    assert!(matches!(
        h.apply_results(vec![TaskResult::Refresh {
            task_id: old.id.clone(),
            covered_through: 11
        }])
        .await
        .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let fresh = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
    assert_ne!(fresh.id, old.id);
    assert_eq!(
        fresh.bounds,
        Bounds {
            earliest: 11,
            latest: 20
        }
    );
    assert_eq!(
        h.snapshot()
            .await
            .unwrap()
            .ready_queue
            .unwrap()
            .invalidated_inputs,
        0
    );
    h.apply_results(vec![TaskResult::Refresh {
        task_id: fresh.id,
        covered_through: 21,
    }])
    .await
    .unwrap();
    assert!(
        !store
            .get(&fresh.entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
    owner.shutdown().await.unwrap();
}

struct Gate {
    entity: Mutex<Option<EntityRef>>,
    entered: Semaphore,
    release: Semaphore,
}
impl Gate {
    fn new() -> Self {
        Self {
            entity: Mutex::new(None),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
    fn arm(&self, entity: EntityRef) {
        *self.entity.lock().unwrap() = Some(entity);
    }
    async fn block(&self, entities: &[EntityRef]) {
        let blocked = {
            let mut armed = self.entity.lock().unwrap();
            if armed
                .as_ref()
                .is_some_and(|entity| entities.contains(entity))
            {
                armed.take();
                true
            } else {
                false
            }
        };
        if blocked {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
    }
    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self) {
        self.release.add_permits(1);
    }
}
struct ProbeStore {
    inner: Arc<SqliteStore>,
    write: Gate,
    read: Gate,
    unknown: AtomicBool,
    fail_read: AtomicBool,
    malformed: AtomicBool,
}
impl ProbeStore {
    async fn new() -> Self {
        Self {
            inner: Arc::new(SqliteStore::memory().await.unwrap()),
            write: Gate::new(),
            read: Gate::new(),
            unknown: AtomicBool::new(false),
            fail_read: AtomicBool::new(false),
            malformed: AtomicBool::new(false),
        }
    }
}
#[async_trait]
impl CoordinationStore for ProbeStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        let record = self.inner.get(e).await?;
        self.read.block(std::slice::from_ref(e)).await;
        if self.fail_read.swap(false, Ordering::SeqCst) {
            return Err(Error::Backend("read unavailable before mutation".into()));
        }
        Ok(record)
    }
    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        let records = self.inner.multi_get(entities).await?;
        self.read.block(entities).await;
        Ok(records)
    }
    async fn compare_and_set(&self, v: Option<&Version>, state: &EntityState) -> Result<bool> {
        self.write.block(std::slice::from_ref(&state.entity)).await;
        let applied = self.inner.compare_and_set(v, state).await?;
        if applied && self.unknown.swap(false, Ordering::SeqCst) {
            return Err(Error::Backend("lost write acknowledgement".into()));
        }
        Ok(applied)
    }
    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        let keys: Vec<_> = writes
            .iter()
            .map(|write| write.replacement.entity.clone())
            .collect();
        self.write.block(&keys).await;
        let outcomes = self.inner.compare_and_set_batch(writes).await;
        if self.malformed.swap(false, Ordering::SeqCst) {
            Vec::new()
        } else {
            outcomes
        }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_mutation_blocks_only_affected_claims_and_survives_cancelled_caller() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    for index in 0..2 {
        h.ingest(change(index, 10)).await.unwrap();
    }
    h.configure_ready_queue(100, settings(2, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 2 && !q.refilling).await;
    store.write.arm(change(0, 20).entity);
    let update = {
        let h = h.clone();
        tokio::spawn(async move { h.ingest(change(0, 20)).await })
    };
    store.write.entered().await;
    queue_when(&h, |q| q.blocked_tasks == 1).await;
    let clean = h.take_ready().await.unwrap().unwrap();
    assert_eq!(clean.inputs[0].entity, change(1, 10).entity);
    assert!(h.take_ready().await.unwrap().is_none());
    update.abort();
    store.write.release();
    queue_when(&h, |q| {
        q.invalidated_inputs == 1 && q.ready_inputs == 1 && !q.refilling
    })
    .await;
    let fresh = h.take_ready().await.unwrap().unwrap();
    assert_eq!(fresh.inputs[0].bounds.latest, 20);
    owner.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_during_validation_discards_stale_refill_and_retries_without_sparse_delay() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    h.ingest(change(0, 10)).await.unwrap();
    store.read.arm(change(0, 10).entity);
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    store.read.entered().await;
    h.ingest(change(0, 20)).await.unwrap();
    store.read.release();
    queue_when(&h, |q| {
        q.discarded_preparation_inputs == 1 && q.ready_inputs == 1 && !q.refilling
    })
    .await;
    let fresh = h.take_ready().await.unwrap().unwrap();
    assert_eq!(fresh.inputs[0].bounds.latest, 20);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_committed_ingestion_invalidates_old_input_without_losing_new_demand() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    h.ingest(change(0, 10)).await.unwrap();
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let old = h.snapshot().await.unwrap().active_task_ids;
    store.unknown.store(true, Ordering::SeqCst);
    assert!(h.ingest(change(0, 20)).await.is_err());
    queue_when(&h, |q| {
        q.invalidated_inputs == 1 && q.ready_inputs == 1 && !q.refilling
    })
    .await;
    let fresh = h.take_ready().await.unwrap().unwrap();
    assert!(!old.contains(&fresh.inputs[0].id));
    assert_eq!(fresh.inputs[0].bounds.latest, 20);
    assert!(
        store
            .inner
            .get(&fresh.inputs[0].entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn propagated_demand_invalidates_waiting_target_even_with_malformed_write_acknowledgement() {
    for malformed in [false, true] {
        let store = Arc::new(ProbeStore::new().await);
        let mut c = commerce_configuration();
        c.rules.retain(|rule| rule.id == "variant-product");
        c.projects[0].subscriptions.retain(|s| s.id == "s-product");
        c.projects[0].subscriptions[0].view.stability_period = 0;
        let owner = owner(store.clone(), c, SchedulingPolicy::MaxLatency).await;
        let h = owner.handle();
        let upstream = commerce_entity("Variant", "upstream");
        h.ingest(Change {
            entity: upstream.clone(),
            changed_at: 1,
            metadata: Metadata::new(),
        })
        .await
        .unwrap();
        h.ingest(change(0, 10)).await.unwrap();
        h.configure_ready_queue(100, settings(4, 1)).await.unwrap();
        queue_when(&h, |q| q.ready_inputs == 2 && !q.refilling).await;
        let resolver = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
        assert_eq!(resolver.entity, upstream);
        let old_target_ids: BTreeSet<_> = h
            .snapshot()
            .await
            .unwrap()
            .active_task_ids
            .into_iter()
            .filter(|id| id != &resolver.id)
            .collect();
        store.write.arm(change(0, 10).entity);
        store.malformed.store(malformed, Ordering::SeqCst);
        let answer = TaskResult::Resolution {
            task_id: resolver.id.clone(),
            page: ResolutionPage {
                targets: vec![Target {
                    entity: change(0, 10).entity,
                    metadata: [("routing".into(), ["new".into()].into())].into(),
                }],
                continuation: None,
            },
        };
        let applying = {
            let h = h.clone();
            let answer = answer.clone();
            tokio::spawn(async move { h.apply_results(vec![answer]).await })
        };
        store.write.entered().await;
        assert!(h.take_ready().await.unwrap().is_none());
        store.write.release();
        let result = applying.await.unwrap();
        if malformed {
            assert!(result.is_err());
        } else {
            assert!(result.is_ok());
        }
        queue_when(&h, |q| {
            q.invalidated_inputs == 1 && q.ready_inputs == 1 && !q.refilling
        })
        .await;
        let fresh = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
        assert!(!old_target_ids.contains(&fresh.id));
        assert_eq!(
            fresh.bounds,
            Bounds {
                earliest: 1,
                latest: 10
            }
        );
        assert_eq!(fresh.metadata["routing"], ["new".into()].into());
        if malformed {
            h.apply_results(vec![answer]).await.unwrap();
        }
        owner.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_updates_keep_source_blocked_until_all_mutations_settle() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    h.ingest(change(0, 10)).await.unwrap();
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let old = h.snapshot().await.unwrap().active_task_ids;
    store.write.arm(change(0, 20).entity);
    let first = {
        let h = h.clone();
        tokio::spawn(async move {
            let mut input = change(0, 20);
            input
                .metadata
                .insert("updates".into(), ["twenty".into()].into());
            h.ingest(input).await
        })
    };
    store.write.entered().await;
    let mut second = change(0, 30);
    second
        .metadata
        .insert("updates".into(), ["thirty".into()].into());
    h.ingest(second).await.unwrap();
    assert!(h.take_ready().await.unwrap().is_none());
    store.write.release();
    first.await.unwrap().unwrap();
    queue_when(&h, |q| {
        q.ready_inputs == 1 && q.blocked_tasks == 0 && !q.refilling
    })
    .await;
    let fresh = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
    assert!(!old.contains(&fresh.id));
    assert_eq!(
        fresh.bounds,
        Bounds {
            earliest: 10,
            latest: 30
        }
    );
    assert_eq!(
        fresh.metadata["updates"],
        ["twenty".into(), "thirty".into()].into()
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_read_unblocks_the_unchanged_prepared_input() {
    let store = Arc::new(ProbeStore::new().await);
    let owner = owner(store.clone(), configuration(), SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    h.ingest(change(0, 10)).await.unwrap();
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let old = h.snapshot().await.unwrap().active_task_ids;
    store.read.arm(change(0, 20).entity);
    store.fail_read.store(true, Ordering::SeqCst);
    let update = {
        let h = h.clone();
        tokio::spawn(async move { h.ingest(change(0, 20)).await })
    };
    store.read.entered().await;
    assert!(h.take_ready().await.unwrap().is_none());
    store.read.release();
    assert!(update.await.unwrap().is_err());
    queue_when(&h, |q| q.blocked_tasks == 0).await;
    let unchanged = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
    assert!(old.contains(&unchanged.id));
    assert_eq!(unchanged.bounds, Bounds::at(10));
    assert_eq!(
        h.snapshot()
            .await
            .unwrap()
            .ready_queue
            .unwrap()
            .invalidated_inputs,
        0
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn changed_resolver_preparation_captures_new_revision_metadata_and_scope() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut c = commerce_configuration();
    c.rules.retain(|rule| rule.id == "variant-product");
    c.projects[0].subscriptions.retain(|s| s.id == "s-product");
    let owner = owner(store.clone(), c, SchedulingPolicy::RoundRobin).await;
    let h = owner.handle();
    let entity = commerce_entity("Variant", "one");
    h.ingest(Change {
        entity: entity.clone(),
        changed_at: 10,
        metadata: [("route".into(), ["old".into()].into())].into(),
    })
    .await
    .unwrap();
    h.configure_ready_queue(100, settings(1, 1)).await.unwrap();
    queue_when(&h, |q| q.ready_inputs == 1 && !q.refilling).await;
    let old = h
        .snapshot()
        .await
        .unwrap()
        .active_task_ids
        .into_iter()
        .next()
        .unwrap();
    h.ingest(Change {
        entity: entity.clone(),
        changed_at: 20,
        metadata: [("route".into(), ["new".into()].into())].into(),
    })
    .await
    .unwrap();
    queue_when(&h, |q| {
        q.invalidated_inputs == 1 && q.ready_inputs == 1 && !q.refilling
    })
    .await;
    assert!(
        h.apply_results(vec![TaskResult::Resolution {
            task_id: old.clone(),
            page: ResolutionPage {
                targets: Vec::new(),
                continuation: None
            }
        }])
        .await
        .is_err()
    );
    let fresh = h.take_ready().await.unwrap().unwrap().inputs.remove(0);
    assert_ne!(fresh.id, old);
    let WorkKind::Resolve {
        revision,
        subscriptions,
        ..
    } = &fresh.kind
    else {
        panic!("resolver input")
    };
    assert_eq!(*revision, 2);
    assert_eq!(subscriptions, &["s-product".into()].into());
    assert_eq!(
        fresh.bounds,
        Bounds {
            earliest: 10,
            latest: 20
        }
    );
    assert_eq!(fresh.metadata["route"], ["old".into(), "new".into()].into());
    assert_eq!(
        store.get(&entity).await.unwrap().unwrap().impacts["variant-product"].revision,
        2
    );
    assert!(matches!(
        h.apply_results(vec![TaskResult::Resolution {
            task_id: fresh.id,
            page: ResolutionPage {
                targets: Vec::new(),
                continuation: None
            }
        }])
        .await
        .unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    owner.shutdown().await.unwrap();
}
