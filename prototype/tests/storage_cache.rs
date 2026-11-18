use async_trait::async_trait;
use ripple_views::{
    cache::*,
    concurrent::*,
    engine::TaskResult,
    ready::ReadyQueueOptions,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

struct Oldest;
impl CacheProfile for Oldest {
    fn retain(&self, s: &EntityState) -> bool {
        s.has_pending()
    }
    fn rank(&self, s: &EntityState) -> Option<u64> {
        PendingAge::of(s).map(|a| a.pending_since)
    }
}
fn record(id: &str, age: u64) -> EntityState {
    EntityState {
        entity: commerce_entity("Product", id),
        version: Version {
            lifetime: id.into(),
            sequence: 1,
        },
        metadata: Metadata::new(),
        impacts: Default::default(),
        refreshes: [(
            "s-product".into(),
            RefreshDemand {
                bounds: Some(Bounds::at(age)),
                covered_through: None,
            },
        )]
        .into(),
    }
}
fn options(capacity: usize) -> CacheOptions {
    CacheOptions {
        max_records: capacity,
        population_interval: Duration::from_secs(60),
        ..Default::default()
    }
}

#[tokio::test]
async fn ranked_profiles_merge_committed_writes_reads_and_deletions() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    let store = ProfiledStore::new(raw.clone());
    let cache = store.register(Arc::new(Oldest), options(2)).unwrap();
    for (id, age) in [("a", 30), ("b", 10), ("c", 20)] {
        assert!(store.compare_and_set(None, &record(id, age)).await.unwrap());
    }
    let rows = store.scan_with_profile(&cache, None, 2).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|s| s.entity.entity_id.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert_eq!(cache.snapshot().records, 2);
    assert!(cache.snapshot().evictions > 0);
    // A miss reads through; an external write remains stale until fresh read/population.
    let mut b = raw.get(&record("b", 0).entity).await.unwrap().unwrap();
    let previous = b.version.clone();
    b.version.sequence += 1;
    b.refreshes.get_mut("s-product").unwrap().bounds = Some(Bounds::at(40));
    raw.compare_and_set(Some(&previous), &b).await.unwrap();
    assert_eq!(
        store
            .get_with_profile(&b.entity, &cache, ReadFreshness::Cached)
            .await
            .unwrap()
            .unwrap()
            .version
            .sequence,
        1
    );
    assert_eq!(
        store
            .get_with_profile(&b.entity, &cache, ReadFreshness::Authoritative)
            .await
            .unwrap()
            .unwrap()
            .version
            .sequence,
        2
    );
    assert!(store.delete(&b.entity, &b.version).await.unwrap());
    assert!(
        store
            .get_with_profile(&b.entity, &cache, ReadFreshness::Cached)
            .await
            .unwrap()
            .is_none()
    );
    // A scan exceeding capacity transparently uses durable discovery.
    let rows = store.scan_with_profile(&cache, None, 3).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|s| s.entity.entity_id.as_str())
            .collect::<Vec<_>>(),
        ["c", "a"]
    );
    assert!(cache.snapshot().records <= 2);
    let other = ProfiledStore::new(raw);
    assert!(other.scan_with_profile(&cache, None, 1).await.is_err());
}

#[tokio::test]
async fn age_scan_orders_and_paginates_without_changing_key_scans() {
    let raw = SqliteStore::memory().await.unwrap();
    raw.initialize(&commerce_configuration()).await.unwrap();
    for (id, age) in [("a", u64::MAX), ("b", 10), ("c", 10)] {
        raw.compare_and_set(None, &record(id, age)).await.unwrap();
    }
    let page = raw.scan_pending_by_age(None, 1).await.unwrap();
    assert_eq!(page[0].entity.entity_id, "b");
    let after = PendingAge::of(&page[0]).unwrap();
    let rest = raw.scan_pending_by_age(Some(&after), 5).await.unwrap();
    assert_eq!(
        rest.iter()
            .map(|s| s.entity.entity_id.as_str())
            .collect::<Vec<_>>(),
        ["c", "a"]
    );
    assert_eq!(
        raw.scan_pending(None, 1).await.unwrap()[0].entity.entity_id,
        "a"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_population_surfaces_uncached_older_record_despite_hits() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    let store = ProfiledStore::new(raw.clone());
    let cache = store
        .register(
            Arc::new(Oldest),
            CacheOptions {
                population_interval: Duration::from_millis(10),
                ..options(2)
            },
        )
        .unwrap();
    store
        .compare_and_set(None, &record("cached", 50))
        .await
        .unwrap();
    store.populate(&cache).await.unwrap();
    // Bypass the wrapper: only an independent population pass can see this.
    raw.compare_and_set(None, &record("older", 1))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let hit = store
                .get_with_profile(&record("cached", 0).entity, &cache, ReadFreshness::Cached)
                .await
                .unwrap();
            assert!(hit.is_some());
            if store.scan_with_profile(&cache, None, 1).await.unwrap()[0]
                .entity
                .entity_id
                == "older"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(cache.snapshot().population_passes >= 2);
}

#[tokio::test]
async fn population_visits_all_pages_and_enforces_byte_budget() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    for i in 0..300 {
        raw.compare_and_set(None, &record(&format!("{i:04}"), 400 - i))
            .await
            .unwrap();
    }
    let store = ProfiledStore::new(raw);
    let cache = store
        .register(
            Arc::new(Oldest),
            CacheOptions {
                max_bytes: 1200,
                ..options(5)
            },
        )
        .unwrap();
    store.populate(&cache).await.unwrap();
    assert_eq!(cache.snapshot().population_rows, 300);
    assert!(cache.snapshot().bytes <= 1200);
    assert!(cache.snapshot().records < 5);
    assert_eq!(
        store.scan_with_profile(&cache, None, 1).await.unwrap()[0]
            .entity
            .entity_id,
        "0299"
    );
}

struct DelayedRead {
    inner: Arc<SqliteStore>,
    gate: AtomicBool,
    gate_write: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
#[async_trait]
impl CoordinationStore for DelayedRead {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        let result = self.inner.get(e).await;
        if self.gate.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        result
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        let result = self.inner.compare_and_set(v, s).await;
        if self.gate_write.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        result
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
#[tokio::test]
async fn delayed_read_cannot_replace_newer_committed_cache_value() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let probe = Arc::new(DelayedRead {
        inner: raw,
        gate: AtomicBool::new(false),
        gate_write: AtomicBool::new(false),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let store = ProfiledStore::new(probe.clone());
    store.initialize(&commerce_configuration()).await.unwrap();
    let cache = store.register(Arc::new(Oldest), options(2)).unwrap();
    let mut state = record("a", 1);
    store.compare_and_set(None, &state).await.unwrap();
    probe.gate.store(true, Ordering::SeqCst);
    let read = tokio::spawn({
        let store = store.clone();
        let entity = state.entity.clone();
        async move { store.get(&entity).await.unwrap() }
    });
    probe.entered.acquire().await.unwrap().forget();
    let previous = state.version.clone();
    state.version.sequence += 1;
    state.refreshes.get_mut("s-product").unwrap().bounds = Some(Bounds::at(2));
    store
        .compare_and_set(Some(&previous), &state)
        .await
        .unwrap();
    probe.release.add_permits(1);
    assert_eq!(read.await.unwrap().unwrap().version.sequence, 1);
    assert_eq!(
        store
            .get_with_profile(&state.entity, &cache, ReadFreshness::Cached)
            .await
            .unwrap()
            .unwrap()
            .version
            .sequence,
        2
    );
}

async fn ready(handle: &CoordinatorHandle) -> TaskBatch {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(batch) = handle.take_ready().await.unwrap() {
                break batch;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_excludes_owned_slots_and_reconsiders_delayed_eligibility() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-product");
    config.projects[0].subscriptions[0].view.stability_period = 5;
    let owner = ConcurrentCoordinator::open_ephemeral(raw, config, ConcurrentOptions::default())
        .await
        .unwrap();
    let h = owner.handle();
    h.configure_ready_queue(
        10,
        ReadyQueueOptions {
            target: 1,
            max_inputs_per_task: 1,
            discovery_cache: Some(Default::default()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    h.ingest(Change {
        entity: record("a", 0).entity,
        changed_at: 1,
        metadata: Metadata::new(),
    })
    .await
    .unwrap();
    let first = ready(&h).await;
    h.ingest(Change {
        entity: record("b", 0).entity,
        changed_at: 2,
        metadata: Metadata::new(),
    })
    .await
    .unwrap();
    let second = ready(&h).await;
    assert_ne!(first.inputs[0].entity, second.inputs[0].entity);
    h.ingest(Change {
        entity: record("c", 0).entity,
        changed_at: 10,
        metadata: Metadata::new(),
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(h.take_ready().await.unwrap().is_none());
    h.set_ready_time(15).await.unwrap();
    assert_eq!(ready(&h).await.inputs[0].entity.entity_id, "c");
    // New demand for an owned slot remains hidden until its old task settles.
    h.ingest(Change {
        entity: first.inputs[0].entity.clone(),
        changed_at: 3,
        metadata: Metadata::new(),
    })
    .await
    .unwrap();
    h.apply_results(vec![TaskResult::Refresh {
        task_id: first.inputs[0].id.clone(),
        covered_through: 2,
    }])
    .await
    .unwrap();
    assert_eq!(ready(&h).await.inputs[0].entity, first.inputs[0].entity);
    assert!(
        h.snapshot()
            .await
            .unwrap()
            .ready_queue
            .unwrap()
            .discovery_cache
            .unwrap()
            .hits
            > 0
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn population_repairs_external_deletion_and_byte_limited_scans_fall_through() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    let store = ProfiledStore::new(raw.clone());
    let cache = store.register(Arc::new(Oldest), options(2)).unwrap();
    let state = record("a", 1);
    store.compare_and_set(None, &state).await.unwrap();
    store.populate(&cache).await.unwrap();
    raw.delete(&state.entity, &state.version).await.unwrap();
    store.populate(&cache).await.unwrap();
    assert_eq!(cache.snapshot().records, 0);
    raw.compare_and_set(None, &state).await.unwrap();
    let tiny = store
        .register(
            Arc::new(Oldest),
            CacheOptions {
                max_bytes: 1,
                ..options(2)
            },
        )
        .unwrap();
    assert_eq!(
        store.scan_with_profile(&tiny, None, 1).await.unwrap(),
        [state]
    );
    assert_eq!(tiny.snapshot().records, 0);
    assert!(tiny.snapshot().truncated);
}

struct AllRecords;
impl CacheProfile for AllRecords {
    fn retain(&self, _: &EntityState) -> bool {
        true
    }
    fn rank(&self, state: &EntityState) -> Option<u64> {
        Some(u64::MAX - state.version.sequence)
    }
}
#[tokio::test]
async fn independent_profiles_can_populate_nonpending_records() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    let mut state = record("settled", 1);
    state.refreshes.clear();
    raw.compare_and_set(None, &state).await.unwrap();
    let store = ProfiledStore::new(raw);
    let pending = store.register(Arc::new(Oldest), options(2)).unwrap();
    let all = store.register(Arc::new(AllRecords), options(2)).unwrap();
    assert!(
        store
            .scan_with_profile(&pending, None, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.scan_with_profile(&all, None, 1).await.unwrap(),
        [state]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn coordinator_population_wakes_sparse_refill_for_external_demand() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-product");
    config.projects[0].subscriptions[0].view.stability_period = 0;
    let owner =
        ConcurrentCoordinator::open_ephemeral(raw.clone(), config, ConcurrentOptions::default())
            .await
            .unwrap();
    let h = owner.handle();
    h.configure_ready_queue(
        10,
        ReadyQueueOptions {
            target: 1,
            retry_interval: Duration::from_secs(60),
            discovery_cache: Some(Default::default()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let q = h.snapshot().await.unwrap().ready_queue.unwrap();
            if q.refill_calls > 0 && !q.refilling {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    raw.compare_and_set(None, &record("external", 1))
        .await
        .unwrap();
    assert_eq!(ready(&h).await.inputs[0].entity.entity_id, "external");
    owner.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_of_one_slot_does_not_hide_another_slot_on_the_same_record() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-product");
    config.projects[0].subscriptions[0].view.stability_period = 0;
    let mut sibling = config.projects[0].subscriptions[0].clone();
    sibling.id = "s-product-copy".into();
    sibling.view.id = "product-copy".into();
    config.projects[0].subscriptions.push(sibling);
    let owner = ConcurrentCoordinator::open_ephemeral(raw, config, ConcurrentOptions::default())
        .await
        .unwrap();
    let h = owner.handle();
    h.configure_ready_queue(
        10,
        ReadyQueueOptions {
            target: 1,
            max_inputs_per_task: 1,
            discovery_cache: Some(Default::default()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    h.ingest(Change {
        entity: record("two-slots", 1).entity,
        changed_at: 1,
        metadata: Metadata::new(),
    })
    .await
    .unwrap();
    let first = ready(&h).await;
    let second = ready(&h).await;
    assert_eq!(first.inputs[0].entity, second.inputs[0].entity);
    assert_ne!(first.inputs[0].kind, second.inputs[0].kind);
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn delayed_commit_acknowledgement_cannot_resurrect_settled_cached_demand() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let probe = Arc::new(DelayedRead {
        inner: raw,
        gate: AtomicBool::new(false),
        gate_write: AtomicBool::new(false),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let store = ProfiledStore::new(probe.clone());
    store.initialize(&commerce_configuration()).await.unwrap();
    let cache = store.register(Arc::new(Oldest), options(2)).unwrap();
    let mut state = record("a", 1);
    store.compare_and_set(None, &state).await.unwrap();
    let previous = state.version.clone();
    state.version.sequence += 1;
    probe.gate_write.store(true, Ordering::SeqCst);
    let delayed = tokio::spawn({
        let store = store.clone();
        let state = state.clone();
        async move {
            store
                .compare_and_set(Some(&previous), &state)
                .await
                .unwrap()
        }
    });
    probe.entered.acquire().await.unwrap().forget();
    let previous = state.version.clone();
    state.version.sequence += 1;
    state.refreshes.clear();
    store
        .compare_and_set(Some(&previous), &state)
        .await
        .unwrap();
    assert_eq!(cache.snapshot().records, 0);
    probe.release.add_permits(1);
    assert!(delayed.await.unwrap());
    assert_eq!(cache.snapshot().records, 0);
}

#[tokio::test]
async fn delayed_old_lifetime_read_cannot_replace_recreated_record() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    let probe = Arc::new(DelayedRead {
        inner: raw,
        gate: AtomicBool::new(false),
        gate_write: AtomicBool::new(false),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let store = ProfiledStore::new(probe.clone());
    store.initialize(&commerce_configuration()).await.unwrap();
    let cache = store.register(Arc::new(Oldest), options(2)).unwrap();
    let mut state = record("a", 1);
    store.compare_and_set(None, &state).await.unwrap();
    probe.gate.store(true, Ordering::SeqCst);
    let delayed = tokio::spawn({
        let store = store.clone();
        let entity = state.entity.clone();
        async move { store.get(&entity).await.unwrap() }
    });
    probe.entered.acquire().await.unwrap().forget();
    store.delete(&state.entity, &state.version).await.unwrap();
    state.version.lifetime = "new-lifetime".into();
    store.compare_and_set(None, &state).await.unwrap();
    probe.release.add_permits(1);
    assert_ne!(
        delayed.await.unwrap().unwrap().version.lifetime,
        state.version.lifetime
    );
    assert_eq!(
        store
            .get_with_profile(&state.entity, &cache, ReadFreshness::Cached)
            .await
            .unwrap(),
        Some(state)
    );
}

struct GrowingStore {
    inner: Arc<SqliteStore>,
    sequence: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl CoordinationStore for GrowingStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        self.inner.compare_and_set(v, s).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.inner.delete(e, v).await
    }
    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        self.inner.scan_upper_bound().await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        let page = self.inner.scan(a, n).await?;
        let sequence = self.sequence.fetch_add(1, Ordering::SeqCst);
        self.inner
            .compare_and_set(None, &record(&format!("zz{sequence:08}"), 1000))
            .await?;
        Ok(page)
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(a, n).await
    }
}
#[tokio::test]
async fn finite_population_fence_prevents_an_arriving_greater_key_tail_from_hiding_work() {
    let raw = Arc::new(SqliteStore::memory().await.unwrap());
    raw.initialize(&commerce_configuration()).await.unwrap();
    for i in 0..300 {
        raw.compare_and_set(None, &record(&format!("{i:04}"), 400 - i))
            .await
            .unwrap();
    }
    let growing = Arc::new(GrowingStore {
        inner: raw,
        sequence: std::sync::atomic::AtomicUsize::new(0),
    });
    let store = ProfiledStore::new(growing.clone());
    let cache = store.register(Arc::new(Oldest), options(4)).unwrap();
    tokio::time::timeout(Duration::from_secs(1), store.populate(&cache))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(growing.sequence.load(Ordering::SeqCst), 2);
    assert_eq!(cache.snapshot().population_rows, 300);
    assert_eq!(
        store.scan_with_profile(&cache, None, 1).await.unwrap()[0]
            .entity
            .entity_id,
        "0299"
    );
}

#[tokio::test]
async fn optional_cache_preserves_authoritative_idle_ownership_and_reconciliation() {
    assert!(ReadyQueueOptions::default().discovery_cache.is_none());
    for enabled in [false, true] {
        let raw = Arc::new(SqliteStore::memory().await.unwrap());
        let mut config = commerce_configuration();
        config.rules.clear();
        config.projects[0]
            .subscriptions
            .retain(|s| s.id == "s-product");
        config.projects[0].subscriptions[0].view.stability_period = 0;
        let mut engine = Engine::open_ephemeral(raw.clone(), config).await.unwrap();
        engine
            .configure_discovery_cache(enabled.then(CacheOptions::default))
            .unwrap();
        assert!(engine.is_idle().await.unwrap());
        // Authoritative idle detection must see work that bypassed cache updates.
        let state = record("optional", 1);
        raw.compare_and_set(None, &state).await.unwrap();
        assert!(!engine.is_idle().await.unwrap());
        let first = engine.schedule(u64::MAX, 1).await.unwrap().remove(0);
        assert!(engine.configure_discovery_cache(None).is_err());
        engine
            .ingest(Change {
                entity: state.entity.clone(),
                changed_at: 2,
                metadata: Metadata::new(),
            })
            .await
            .unwrap();
        assert!(engine.schedule(u64::MAX, 1).await.unwrap().is_empty());
        assert_eq!(first.bounds.latest, 1);
        engine
            .apply_results(&[TaskResult::Refresh {
                task_id: first.id,
                covered_through: 2,
            }])
            .await
            .unwrap();
        assert!(!engine.is_idle().await.unwrap());
        let second = engine.schedule(u64::MAX, 1).await.unwrap().remove(0);
        assert_eq!(second.bounds.latest, 2);
        engine
            .apply_results(&[TaskResult::Refresh {
                task_id: second.id,
                covered_through: 3,
            }])
            .await
            .unwrap();
        assert!(engine.is_idle().await.unwrap());
        engine.configure_discovery_cache(None).unwrap();
        assert!(engine.is_idle().await.unwrap());
    }
}
