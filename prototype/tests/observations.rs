//! Deterministic observation accounting against real admission/queue behavior.
use async_trait::async_trait;
use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions},
    observations::{self, Context},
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

struct MissingValidation {
    inner: Arc<SqliteStore>,
    missing: AtomicBool,
    gate_scan: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
#[async_trait]
impl CoordinationStore for MissingValidation {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(e).await
    }
    async fn multi_get(&self, e: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        if self.missing.load(Ordering::Relaxed) {
            Ok(vec![None; e.len()])
        } else {
            self.inner.multi_get(e).await
        }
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
#[tokio::test]
async fn scan_filters_validation_and_refill_ids_reconcile_with_installed_queue_inputs() {
    assert!(observations::enable(1));
    let o = observations::active().unwrap();
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-product");
    config.projects[0].subscriptions[0].view.stability_period = 100;
    let store = Arc::new(MissingValidation {
        inner: Arc::new(SqliteStore::memory().await.unwrap()),
        missing: AtomicBool::new(false),
        gate_scan: AtomicBool::new(false),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut engine = Engine::open_ephemeral(store.clone(), config.clone())
        .await
        .unwrap();
    engine
        .ingest(Change {
            entity: commerce_entity("Product", "0"),
            changed_at: 10,
            metadata: Metadata::new(),
        })
        .await
        .unwrap();
    // Ineligible snapshot, then a selected row disappearing at validation.
    assert!(
        observations::scope(
            Context {
                refill: 11,
                ..Default::default()
            },
            engine.schedule_batches(10, 1, 1, 4096)
        )
        .await
        .unwrap()
        .is_empty()
    );
    store.missing.store(true, Ordering::Relaxed);
    assert!(
        observations::scope(
            Context {
                refill: 12,
                ..Default::default()
            },
            engine.schedule_batches(u64::MAX, 1, 1, 4096)
        )
        .await
        .unwrap()
        .is_empty()
    );
    store.missing.store(false, Ordering::Relaxed);
    let batch = observations::scope(
        Context {
            refill: 13,
            ..Default::default()
        },
        engine.schedule_batches(u64::MAX, 1, 1, 4096),
    )
    .await
    .unwrap();
    assert_eq!(batch.len(), 1);
    assert!(
        observations::scope(
            Context {
                refill: 14,
                ..Default::default()
            },
            engine.schedule_batches(u64::MAX, 1, 1, 4096)
        )
        .await
        .unwrap()
        .is_empty()
    );
    let counters = o.snapshot()["counters"].clone();
    for prefix in ["discovery", "validation"] {
        let n = |suffix: &str| counters[format!("{prefix}_{suffix}")].as_u64().unwrap_or(0);
        assert_eq!(
            n("slots"),
            n("ineligible") + n("occupied") + n("candidates")
        );
    }
    assert_eq!(counters["discovery_ineligible"], 1);
    assert!(counters["discovery_occupied"].as_u64().unwrap() > 0);
    assert_eq!(counters["validation_stale_or_missing"], 1);
    assert_eq!(counters["validation_read_items"], 2);
    let scans: Vec<_> = o
        .take_events()
        .into_iter()
        .filter(|e| e["kind"] == "scan")
        .collect();
    for id in [11, 12, 13, 14] {
        assert!(scans.iter().any(|s| s["data"]["context"]["refill"] == id));
    }
    assert_eq!(
        scans
            .iter()
            .filter(|s| s["data"]["context"]["refill"] == 12)
            .count(),
        2,
        "cursor wrap groups both scans"
    );
    drop(engine); // Ephemeral responsibility is rediscovered by the owner.
    store.gate_scan.store(true, Ordering::SeqCst);
    let owner =
        ConcurrentCoordinator::open_ephemeral(store.clone(), config, ConcurrentOptions::default())
            .await
            .unwrap();
    let h = owner.handle();
    let before = o.snapshot();
    h.configure_ready_queue(
        u64::MAX,
        ReadyQueueOptions {
            target: 1,
            max_inputs_per_task: 1,
            retry_interval: Duration::from_secs(60),
            discovery_cache: None,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    store.entered.acquire().await.unwrap().forget();
    h.set_ready_time(u64::MAX).await.unwrap();
    h.set_ready_time(u64::MAX).await.unwrap();
    assert_eq!(
        h.snapshot()
            .await
            .unwrap()
            .ready_queue
            .unwrap()
            .refill_calls,
        1,
        "multiple in-flight wake causes must not count as additional refills"
    );
    store.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let q = h.snapshot().await.unwrap().ready_queue.unwrap();
            if !q.refilling && q.prepared_inputs == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let q = h.snapshot().await.unwrap().ready_queue.unwrap();
    let after = o.snapshot();
    assert_eq!(
        after["counters"]["installed_inputs"].as_u64().unwrap()
            - before["counters"]["installed_inputs"].as_u64().unwrap_or(0),
        q.prepared_inputs
    );
    assert_eq!(q.refill_calls, 1);
    // Multiple causes coalesce in the pending reason set, while generation
    // requests retain their original scheduling behavior.
    h.set_ready_time(u64::MAX).await.unwrap();
    h.set_ready_time(u64::MAX).await.unwrap();
    let final_q = h.snapshot().await.unwrap().ready_queue.unwrap();
    assert_eq!(
        final_q.refill_calls, 1,
        "full queue must not refill on duplicate wakes"
    );
    assert_eq!(o.snapshot()["counters"]["wake_logical_time"], 4);
    assert_eq!(o.snapshot()["counters"]["wake_during_refill"], 1);
    owner.shutdown().await.unwrap();
}
