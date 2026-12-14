use async_trait::async_trait;
use ripple_views::{
    batching::{
        BatchLimits, BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions,
        ReadBatchLimits,
    },
    model::{
        Bounds, EntityRef, RefreshDemand, RefreshTiming, SourceEntityState, ViewEntityRef,
        ViewEntityState,
    },
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, SourceEntityStore,
        StoreError, StoreErrorKind, StoreRevision, Versioned, WriteOutcome,
    },
};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};
use tokio::sync::Notify;

type ReadResults = ReadManyOutcome<EntityRef, SourceEntityState>;
type Write = ConditionalWrite<EntityRef, SourceEntityState>;

const LIMITS: BatchLimits = BatchLimits {
    queue_capacity: 8,
    max_items: 8,
    max_in_flight: 1,
    max_deferred: 16,
};

const READ_LIMITS: ReadBatchLimits = ReadBatchLimits {
    queue_capacity: 8,
    max_items: 8,
    max_in_flight: 1,
    max_deferred: 16,
    direct_threshold: 8,
};

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn hold(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

#[derive(Default)]
struct Probe {
    reads: Mutex<Vec<Vec<String>>>,
    writes: Mutex<Vec<Vec<String>>>,
    read_gate: Gate,
    write_gate: Gate,
}

fn key(id: &str) -> EntityRef {
    EntityRef {
        project_id: "test".into(),
        entity_type: "Product".into(),
        entity_id: id.into(),
    }
}

fn state(id: &str) -> SourceEntityState {
    SourceEntityState {
        entity: key(id),
        generation: "generation".into(),
        metadata: Default::default(),
        impacts: Default::default(),
        settled_at: None,
    }
}

fn insert(id: &str) -> Write {
    ConditionalWrite::Put {
        expected: None,
        state: state(id),
    }
}

fn write_key(request: &Write) -> &EntityRef {
    match request {
        ConditionalWrite::Put { state, .. } => &state.entity,
        ConditionalWrite::Delete { entity, .. } => entity,
    }
}

fn record(key: &EntityRef) -> Option<Versioned<SourceEntityState>> {
    (key.entity_id == "present").then(|| Versioned {
        state: state("present"),
        revision: StoreRevision::new(vec![1]),
    })
}

#[async_trait]
impl EntityStateStore<EntityRef, SourceEntityState> for Probe {
    async fn read(
        &self,
        key: &EntityRef,
    ) -> Result<Option<Versioned<SourceEntityState>>, StoreError> {
        self.reads.lock().unwrap().push(vec![key.entity_id.clone()]);
        if key.entity_id == "hold" {
            self.read_gate.hold().await;
        }
        if key.entity_id == "bad" {
            return Err(StoreError::corrupt_record("bad read"));
        }
        if key.entity_id == "backend-fail" {
            return Err(StoreError::new("backend unavailable"));
        }
        Ok(record(key))
    }

    async fn read_many(&self, keys: &[EntityRef]) -> Result<ReadResults, StoreError> {
        self.reads
            .lock()
            .unwrap()
            .push(keys.iter().map(|key| key.entity_id.clone()).collect());
        if keys.iter().any(|key| key.entity_id == "bad") {
            return Err(StoreError::corrupt_record("bad read"));
        }
        if keys.iter().any(|key| key.entity_id == "backend-fail") {
            return Err(StoreError::new("backend unavailable"));
        }

        Ok(keys
            .iter()
            .rev()
            .map(|key| (key.clone(), record(key)))
            .collect())
    }

    async fn write(&self, request: &Write) -> Result<WriteOutcome, StoreError> {
        let key = write_key(request);
        self.writes
            .lock()
            .unwrap()
            .push(vec![key.entity_id.clone()]);
        if key.entity_id == "hold" {
            self.write_gate.hold().await;
        }
        Ok(WriteOutcome::Success(StoreRevision::initial()))
    }

    async fn scan_settled(
        &self,
        _cutoff: ripple_views::model::WallTime,
        _limit: usize,
    ) -> Result<Vec<(EntityRef, ripple_views::store::StoreRevision)>, StoreError> {
        Ok(Vec::new())
    }

    async fn scan_pending(
        &self,
        _after: Option<&ripple_views::store::PendingEntry<EntityRef>>,
        _limit: usize,
    ) -> Result<Vec<ripple_views::store::PendingEntry<EntityRef>>, StoreError> {
        Ok(Vec::new())
    }

    async fn write_many(
        &self,
        requests: &[Write],
    ) -> Result<BulkWriteOutcome<EntityRef>, StoreError> {
        self.writes.lock().unwrap().push(
            requests
                .iter()
                .map(|request| write_key(request).entity_id.clone())
                .collect(),
        );
        if requests
            .iter()
            .any(|request| write_key(request).entity_id == "outer")
        {
            return Err(StoreError::new("batch never attempted"));
        }

        let mut result = BulkWriteOutcome {
            successes: Vec::new(),
            conflicts: Vec::new(),
            store_errors: Vec::new(),
        };
        for key in requests.iter().rev().map(write_key) {
            match key.entity_id.as_str() {
                "conflict" => result.conflicts.push(key.clone()),
                "uncertain" => result
                    .store_errors
                    .push((key.clone(), StoreError::new("uncertain commit"))),
                "missing-outcome" => {}
                _ => result
                    .successes
                    .push((key.clone(), StoreRevision::initial())),
            }
        }
        Ok(result)
    }
}

impl SourceEntityStore for Probe {}

async fn enqueue<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn writes_combine_disjoint_requests_defer_overlaps_and_drain_cancelled_callers() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: None,
            writes: Some(LIMITS),
        },
    )
    .unwrap();

    let hold = insert("hold");
    let mut held = Box::pin(store.write(&hold));
    enqueue(held.as_mut()).await;
    probe.write_gate.entered.notified().await;

    let first = [insert("a"), insert("b")];
    let repeated = [
        ConditionalWrite::Delete {
            entity: key("b"),
            expected: StoreRevision::new(vec![1]),
        },
        insert("d"),
    ];
    let middle = insert("c");
    let mut first_reply = Box::pin(store.write_many(&first));
    let mut repeated_reply = Box::pin(store.write_many(&repeated));
    let mut middle_reply = Box::pin(store.write(&middle));
    enqueue(first_reply.as_mut()).await;
    enqueue(repeated_reply.as_mut()).await;
    enqueue(middle_reply.as_mut()).await;
    drop(middle_reply);

    let mut shutdown = Box::pin(store.shutdown());
    enqueue(shutdown.as_mut()).await;
    assert!(store.write(&insert("closed")).await.is_err());
    probe.write_gate.release.notify_one();
    assert!(held.await.unwrap().is_success());
    let first = first_reply.await.unwrap();
    assert!(first.is_success());
    let first_keys: Vec<_> = first.successes.into_iter().map(|(k, _)| k).collect();
    assert_eq!(first_keys, [key("b"), key("a")]);
    assert!(repeated_reply.await.unwrap().is_success());
    shutdown.await.unwrap();

    // `repeated` overlaps `b` so it is deferred, allowing `c` to join the first
    // combined batch while `repeated` runs in the next batch.
    assert_eq!(
        *probe.writes.lock().unwrap(),
        [vec!["hold"], vec!["a", "b", "c"], vec!["b", "d"]]
    );
}

#[tokio::test]
async fn oversized_write_many_bypasses_the_pipeline_directly() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: None,
            writes: Some(BatchLimits::new(8, 2)),
        },
    )
    .unwrap();

    let hold = insert("hold");
    let mut held = Box::pin(store.write(&hold));
    enqueue(held.as_mut()).await;
    probe.write_gate.entered.notified().await;

    // Larger than max_items (2): must go directly to the backend without waiting
    // on the held pipeline executor.
    let oversized = [insert("x"), insert("y"), insert("z")];
    let outcome = store.write_many(&oversized).await.unwrap();
    assert!(outcome.is_success());
    assert_eq!(outcome.successes.len(), 3);

    probe.write_gate.release.notify_one();
    assert!(held.await.unwrap().is_success());
    store.shutdown().await.unwrap();

    assert_eq!(
        *probe.writes.lock().unwrap(),
        [vec!["hold"], vec!["x", "y", "z"]]
    );
}

#[tokio::test]
async fn writes_support_multiple_in_flight_batches() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: None,
            writes: Some(BatchLimits::new(8, 4).with_max_in_flight(2)),
        },
    )
    .unwrap();

    let hold = insert("hold");
    let mut held = Box::pin(store.write(&hold));
    enqueue(held.as_mut()).await;
    probe.write_gate.entered.notified().await;

    // Second executor is free, so this write completes while the first is held.
    assert!(
        store
            .write(&insert("concurrent"))
            .await
            .unwrap()
            .is_success()
    );

    probe.write_gate.release.notify_one();
    assert!(held.await.unwrap().is_success());
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn writes_route_grouped_errors_and_preserve_the_outer_error_boundary() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: None,
            writes: Some(BatchLimits {
                max_items: 3,
                ..LIMITS
            }),
        },
    )
    .unwrap();

    let hold = insert("hold");
    let mut held = Box::pin(store.write(&hold));
    enqueue(held.as_mut()).await;
    probe.write_gate.entered.notified().await;

    let good = [insert("good"), insert("conflict")];
    let bad = [insert("uncertain")];
    let outer = [insert("outer"), insert("other")];
    let other = [insert("sibling")];
    let mut good_reply = Box::pin(store.write_many(&good));
    let mut bad_reply = Box::pin(store.write_many(&bad));
    let mut outer_reply = Box::pin(store.write_many(&outer));
    let mut sibling_reply = Box::pin(store.write_many(&other));
    enqueue(good_reply.as_mut()).await;
    enqueue(bad_reply.as_mut()).await;
    enqueue(outer_reply.as_mut()).await;
    enqueue(sibling_reply.as_mut()).await;
    probe.write_gate.release.notify_one();
    assert!(held.await.unwrap().is_success());

    let good = good_reply.await.unwrap();
    let good_keys: Vec<_> = good.successes.into_iter().map(|(k, _)| k).collect();
    assert_eq!(good_keys, [key("good")]);
    assert_eq!(good.conflicts, [key("conflict")]);
    let bad = bad_reply.await.unwrap();
    assert_eq!(bad.store_errors.len(), 1);
    assert_eq!(bad.store_errors[0].0, key("uncertain"));
    assert!(
        bad.store_errors[0]
            .1
            .to_string()
            .contains("uncertain commit")
    );
    assert!(outer_reply.await.is_err());
    assert!(sibling_reply.await.is_err());

    let malformed = store
        .write_many(&[insert("missing-outcome")])
        .await
        .unwrap();
    assert_eq!(malformed.store_errors.len(), 1);
    assert_eq!(malformed.store_errors[0].0, key("missing-outcome"));
    assert!(
        store
            .write_many(&[insert("duplicate"), insert("duplicate")])
            .await
            .is_err()
    );
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn reads_route_unordered_duplicates_and_split_failed_caller_groups() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(READ_LIMITS),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    let keys = [key("present"), key("present"), key("missing")];
    let bad = key("bad");
    let missing = key("missing");
    let mut many = Box::pin(store.read_many(&keys));
    let mut rejected = Box::pin(store.read(&bad));
    let mut sibling = Box::pin(store.read(&missing));
    enqueue(many.as_mut()).await;
    enqueue(rejected.as_mut()).await;
    enqueue(sibling.as_mut()).await;

    assert!(store.write(&insert("direct")).await.unwrap().is_success());
    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    let results = many.await.unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(
        results
            .iter()
            .filter(|(k, v)| k == &key("missing") && v.is_none())
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|(k, v)| k == &key("present") && record(k) == *v && v.is_some())
            .count(),
        2
    );
    assert!(rejected.await.is_err());
    assert!(sibling.await.unwrap().is_none());
    assert_eq!(
        probe.reads.lock().unwrap()[1],
        ["present", "missing", "bad"]
    );
    assert_ne!(
        probe.reads.lock().unwrap()[2],
        ["present", "missing", "bad"]
    );
    store.shutdown().await.unwrap();
    assert!(store.write(&insert("closed")).await.is_err());
}

#[tokio::test]
async fn reads_fail_fast_on_backend_errors_without_bisection() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(READ_LIMITS),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    let k1 = key("present");
    let k2 = key("missing");
    let k3 = key("backend-fail");
    let k4 = key("other");
    let mut r1 = Box::pin(store.read(&k1));
    let mut r2 = Box::pin(store.read(&k2));
    let mut r3 = Box::pin(store.read(&k3));
    let mut r4 = Box::pin(store.read(&k4));
    enqueue(r1.as_mut()).await;
    enqueue(r2.as_mut()).await;
    enqueue(r3.as_mut()).await;
    enqueue(r4.as_mut()).await;

    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    for res in [r1.await, r2.await, r3.await, r4.await] {
        let err = res.unwrap_err();
        assert_eq!(err.kind(), StoreErrorKind::Backend);
    }
    store.shutdown().await.unwrap();

    let reads = probe.reads.lock().unwrap();
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[0], ["hold"]);
    assert_eq!(reads[1], ["present", "missing", "backend-fail", "other"]);
}

#[tokio::test]
async fn oversized_read_many_bypasses_the_pipeline_directly() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(
                ReadBatchLimits::new(8, 4)
                    .with_direct_threshold(2)
                    .with_max_in_flight(1),
            ),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    // Larger than direct_threshold (2): must go directly to the backend without
    // waiting on the held pipeline executor.
    let oversized = [key("present"), key("missing"), key("other")];
    let results = store.read_many(&oversized).await.unwrap();
    assert_eq!(results.len(), 3);

    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    store.shutdown().await.unwrap();

    assert_eq!(
        *probe.reads.lock().unwrap(),
        [vec!["hold"], vec!["present", "missing", "other"]]
    );
}

#[tokio::test]
async fn zero_direct_threshold_bypasses_all_read_many_while_batching_point_reads() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(
                ReadBatchLimits::new(8, 4)
                    .with_direct_threshold(0)
                    .with_max_in_flight(1),
            ),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    // direct_threshold = 0 bypasses all non-empty read_many calls.
    let direct = store.read_many(&[key("present")]).await.unwrap();
    assert_eq!(direct.len(), 1);

    // Point reads still enter the pipeline and coalesce while the executor is busy.
    let present = key("present");
    let missing = key("missing");
    let mut p1 = Box::pin(store.read(&present));
    let mut p2 = Box::pin(store.read(&missing));
    enqueue(p1.as_mut()).await;
    enqueue(p2.as_mut()).await;

    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    assert!(p1.await.unwrap().is_some());
    assert!(p2.await.unwrap().is_none());
    store.shutdown().await.unwrap();

    assert_eq!(
        *probe.reads.lock().unwrap(),
        [vec!["hold"], vec!["present"], vec!["present", "missing"]]
    );
}

#[tokio::test]
async fn reads_support_multiple_in_flight_batches() {
    let default_reads = ReadBatchLimits::new(8, 4);
    assert_eq!(
        default_reads.max_in_flight,
        ReadBatchLimits::DEFAULT_MAX_IN_FLIGHT
    );
    assert_eq!(
        BatchLimits::new(8, 4).max_in_flight,
        BatchLimits::DEFAULT_MAX_IN_FLIGHT
    );

    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(default_reads),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    // Second executor is free, so this read completes while the first is held.
    assert!(store.read(&key("present")).await.unwrap().is_some());

    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_read_direct_threshold_is_rejected() {
    let probe = Arc::new(Probe::default());
    let result = BatchedSourceEntityStore::new(
        probe,
        BatchingOptions {
            reads: Some(ReadBatchLimits::new(8, 2).with_direct_threshold(3)),
            writes: None,
        },
    );
    assert!(result.is_err());
}

#[tokio::test]
async fn reads_deduplicate_keys_across_concurrent_callers() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: Some(ReadBatchLimits::new(8, 4).with_max_in_flight(1)),
            writes: None,
        },
    )
    .unwrap();

    let hold = key("hold");
    let mut held = Box::pin(store.read(&hold));
    enqueue(held.as_mut()).await;
    probe.read_gate.entered.notified().await;

    let present = key("present");
    let missing = key("missing");
    let both = [key("present"), key("missing")];
    let mut r1 = Box::pin(store.read(&present));
    let mut r2 = Box::pin(store.read_many(&both));
    let mut r3 = Box::pin(store.read(&missing));
    enqueue(r1.as_mut()).await;
    enqueue(r2.as_mut()).await;
    enqueue(r3.as_mut()).await;

    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    assert!(r1.await.unwrap().is_some());
    let r2_res = r2.await.unwrap();
    assert_eq!(r2_res.len(), 2);
    assert!(r3.await.unwrap().is_none());
    store.shutdown().await.unwrap();

    assert_eq!(
        *probe.reads.lock().unwrap(),
        [vec!["hold"], vec!["present", "missing"]]
    );
}

#[tokio::test]
async fn batched_view_store_preserves_sqlite_cas_across_both_lanes() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let views = BatchedViewEntityStore::new(
        Arc::new(views),
        BatchingOptions {
            reads: Some(READ_LIMITS),
            writes: Some(LIMITS),
        },
    )
    .unwrap();

    let state = ViewEntityState {
        entity: ViewEntityRef {
            project_id: "test".into(),
            view_id: "products".into(),
            instance_id: "main".into(),
            incarnation: "c1".into(),
            entity_id: "one".into(),
        },
        generation: "view".into(),
        status: ripple_views::model::ViewStatus::Pending {
            demand: RefreshDemand::new(
                Bounds::at(10),
                Default::default(),
                &RefreshTiming {
                    stability_period: 0,
                    max_latency: 0,
                },
            ),
            coverage: None,
        },
    };
    let put = ConditionalWrite::Put {
        expected: None,
        state: state.clone(),
    };
    assert!(views.write(&put).await.unwrap().is_success());
    assert_eq!(views.write(&put).await.unwrap(), WriteOutcome::Conflict);
    let current = views
        .read_many(std::slice::from_ref(&state.entity))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .1
        .unwrap();
    assert_eq!(current.state, state);
    let delete = ConditionalWrite::Delete {
        entity: state.entity.clone(),
        expected: current.revision,
    };
    assert!(views.write_many(&[delete]).await.unwrap().is_success());
    assert!(views.read(&state.entity).await.unwrap().is_none());
    views.shutdown().await.unwrap();
    assert!(views.read_many(&[]).await.is_err());
    assert!(views.write_many(&[]).await.is_err());
}
