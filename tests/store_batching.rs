use async_trait::async_trait;
use ripple_views::{
    batching::{BatchLimits, BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions},
    model::{Bounds, EntityRef, RefreshDemand, SourceEntityState, ViewEntityRef, ViewEntityState},
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, SourceEntityStore,
        StoreError, StoreRevision, Versioned, WriteOutcome,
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
            return Err(StoreError::new("bad read"));
        }
        Ok(record(key))
    }

    async fn read_many(&self, keys: &[EntityRef]) -> Result<ReadResults, StoreError> {
        self.reads
            .lock()
            .unwrap()
            .push(keys.iter().map(|key| key.entity_id.clone()).collect());
        if keys.iter().any(|key| key.entity_id == "bad") {
            return Err(StoreError::new("bad read"));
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
        Ok(WriteOutcome::Success)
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
                _ => result.successes.push(key.clone()),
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
async fn writes_combine_disjoint_requests_and_drain_cancelled_callers_in_fifo_order() {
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
    let middle = insert("c");
    let repeated = [
        ConditionalWrite::Delete {
            entity: key("b"),
            expected: StoreRevision::new(vec![1]),
        },
        insert("d"),
    ];
    let mut first_reply = Box::pin(store.write_many(&first));
    let mut middle_reply = Box::pin(store.write(&middle));
    let mut repeated_reply = Box::pin(store.write_many(&repeated));
    enqueue(first_reply.as_mut()).await;
    enqueue(middle_reply.as_mut()).await;
    enqueue(repeated_reply.as_mut()).await;
    drop(middle_reply);

    let mut shutdown = Box::pin(store.shutdown());
    enqueue(shutdown.as_mut()).await;
    assert!(store.write(&insert("closed")).await.is_err());
    probe.write_gate.release.notify_one();
    assert_eq!(held.await.unwrap(), WriteOutcome::Success);
    let first = first_reply.await.unwrap();
    assert!(first.is_success());
    assert_eq!(first.successes, [key("b"), key("a")]);
    assert!(repeated_reply.await.unwrap().is_success());
    shutdown.await.unwrap();

    assert_eq!(
        *probe.writes.lock().unwrap(),
        [vec!["hold"], vec!["a", "b", "c"], vec!["b", "d"],]
    );
}

#[tokio::test]
async fn writes_route_grouped_errors_and_preserve_the_outer_error_boundary() {
    let probe = Arc::new(Probe::default());
    let store = BatchedSourceEntityStore::new(
        probe.clone(),
        BatchingOptions {
            reads: None,
            writes: Some(BatchLimits {
                max_items: 4,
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
    assert_eq!(held.await.unwrap(), WriteOutcome::Success);

    let good = good_reply.await.unwrap();
    assert_eq!(good.successes, [key("good")]);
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
            reads: Some(LIMITS),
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

    assert_eq!(
        store.write(&insert("direct")).await.unwrap(),
        WriteOutcome::Success
    );
    probe.read_gate.release.notify_one();
    assert!(held.await.unwrap().is_none());
    let results = many.await.unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], (key("missing"), None));
    assert!(
        results[1..]
            .iter()
            .all(|(key, value)| record(key) == *value && value.is_some())
    );
    assert!(rejected.await.is_err());
    assert!(sibling.await.unwrap().is_none());
    assert_eq!(
        probe.reads.lock().unwrap()[1],
        ["present", "present", "missing", "bad", "missing"]
    );
    store.shutdown().await.unwrap();
    assert!(store.write(&insert("closed")).await.is_err());
}

#[tokio::test]
async fn batched_view_store_preserves_sqlite_cas_across_both_lanes() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let views = BatchedViewEntityStore::new(
        Arc::new(views),
        BatchingOptions {
            reads: Some(LIMITS),
            writes: Some(LIMITS),
        },
    )
    .unwrap();

    let state = ViewEntityState {
        entity: ViewEntityRef {
            project_id: "test".into(),
            view_id: "products".into(),
            entity_id: "one".into(),
        },
        generation: "view".into(),
        metadata: Default::default(),
        refresh: RefreshDemand {
            bounds: Bounds::at(10),
        },
    };
    let put = ConditionalWrite::Put {
        expected: None,
        state: state.clone(),
    };
    assert_eq!(views.write(&put).await.unwrap(), WriteOutcome::Success);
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
