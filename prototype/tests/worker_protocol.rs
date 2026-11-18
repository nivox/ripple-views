//! Protocol tests deliberately use only worker assignments/receipts for decisions.
//! Backend reads below are independent test oracles, never worker inputs.
use async_trait::async_trait;
use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions, WorkerHandle},
    engine::TaskResult,
    journal::MemoryJournal,
    ready::ReadyQueueOptions,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    worker::*,
    *,
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

fn wire<T: Serialize + DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}
fn refresh_config() -> Configuration {
    let mut c = commerce_configuration();
    c.rules.clear();
    c.projects[0].subscriptions.retain(|s| s.id == "s-product");
    c.projects[0].subscriptions[0].view.stability_period = 0;
    c
}
fn change(id: &str) -> Change {
    Change {
        entity: commerce_entity("Product", id),
        changed_at: 10,
        metadata: Metadata::new(),
    }
}
fn request(limit: usize) -> WorkRequest {
    WorkRequest::Batches {
        now: u64::MAX,
        limit,
        max_inputs: 256,
        max_bytes: 1024 * 1024,
    }
}
fn refresh(input: &AssignedInput) -> TaskResult {
    TaskResult::Refresh {
        task_id: input.task.id.clone(),
        covered_through: 11,
    }
}
async fn work(worker: &WorkerHandle) -> Assignment {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let offer: WorkOffer = wire(&worker.request_work(wire(&request(1))).await.unwrap());
            if let Some(assignment) = offer.assignments.into_iter().next() {
                return assignment;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
struct FaultStore {
    inner: Arc<SqliteStore>,
    fail_clear: AtomicBool,
    gate_clear: AtomicBool,
    gate_scan: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
}
impl FaultStore {
    async fn new() -> Self {
        Self {
            inner: Arc::new(SqliteStore::memory().await.unwrap()),
            fail_clear: AtomicBool::new(false),
            gate_clear: AtomicBool::new(false),
            gate_scan: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}
#[async_trait]
impl CoordinationStore for FaultStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(e).await
    }
    async fn multi_get(&self, e: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        self.inner.multi_get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        if s.refreshes
            .get("s-product")
            .is_some_and(|d| d.bounds.is_none())
        {
            if self.gate_clear.swap(false, Ordering::SeqCst) {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            if self.fail_clear.load(Ordering::SeqCst) {
                return Err(Error::Backend("injected source settlement failure".into()));
            }
        }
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
async fn owner(store: Arc<dyn CoordinationStore>) -> ConcurrentCoordinator {
    ConcurrentCoordinator::open_ephemeral(
        store,
        refresh_config(),
        ConcurrentOptions {
            max_operations: 4,
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn deferred_result_settles_elsewhere_and_worker_receives_explicit_completion() {
    let store = Arc::new(FaultStore::new().await);
    let server = owner(store.clone()).await;
    let handle = server.handle();
    let worker = handle.worker();
    handle.ingest(change("one")).await.unwrap();
    let assignment = work(&worker).await;
    store.fail_clear.store(true, Ordering::SeqCst);
    let results = wire(&vec![refresh(&assignment.inputs[0])]);
    let status: SubmissionStatus =
        wire(&worker.submit_results("submission", results).await.unwrap());
    assert_eq!(status.inputs[0].state, InputAck::Pending);
    assert!(worker.acknowledge_submission("submission").await.is_err());
    store.fail_clear.store(false, Ordering::SeqCst);
    handle.reconcile().await.unwrap(); // server maintenance, invisible to worker
    let status: SubmissionStatus = wire(&worker.retry_submission("submission").await.unwrap());
    assert_eq!(status.inputs[0].state, InputAck::Complete);
    assert_eq!(
        worker.retry_submission("submission").await.unwrap(),
        status,
        "receipt remains until explicit acknowledgement"
    );
    assert!(worker.retry_submission("unknown").await.is_err());
    worker.acknowledge_submission("submission").await.unwrap();
    assert!(worker.retry_submission("submission").await.is_err());
    assert!(
        worker
            .submit_results("stale", vec![refresh(&assignment.inputs[0])])
            .await
            .is_err()
    );
    let state = store.get(&change("one").entity).await.unwrap().unwrap();
    assert_eq!(state.refreshes["s-product"].covered_through, Some(11));
    assert!(!state.has_pending());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_result_response_can_be_retried_by_submission_identity_after_commit() {
    let store = Arc::new(FaultStore::new().await);
    let server = owner(store.clone()).await;
    let handle = server.handle();
    let worker = handle.worker();
    handle.ingest(change("lost-response")).await.unwrap();
    let assignment = work(&worker).await;
    let result = refresh(&assignment.inputs[0]);
    store.gate_clear.store(true, Ordering::SeqCst);
    let client = worker.clone();
    let input = result.clone();
    let submitting = tokio::spawn(async move { client.submit_results("lost", vec![input]).await });
    store.entered.acquire().await.unwrap().forget();
    assert!(matches!(
        worker.retry_submission("lost").await,
        Err(Error::WorkerBusy)
    ));
    assert!(
        store
            .get(&change("lost-response").entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
    submitting.abort();
    let _ = submitting.await;
    store.release.add_permits(1);
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match worker.submit_results("lost", vec![result.clone()]).await {
                Err(Error::WorkerBusy) => tokio::task::yield_now().await,
                other => break other.unwrap(),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(status.inputs[0].state, InputAck::Complete);
    let mut changed = result;
    let TaskResult::Refresh {
        covered_through, ..
    } = &mut changed
    else {
        unreachable!()
    };
    *covered_through = 12;
    assert!(
        worker.submit_results("lost", vec![changed]).await.is_err(),
        "same ID cannot name a different answer"
    );
    worker.acknowledge_submission("lost").await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_assignment_reply_leaves_frozen_work_available_for_dispatch() {
    let store = Arc::new(FaultStore::new().await);
    let server = owner(store.clone()).await;
    let handle = server.handle();
    let worker = handle.worker();
    handle.ingest(change("cancelled")).await.unwrap();
    store.gate_scan.store(true, Ordering::SeqCst);
    let client = worker.clone();
    let assigning = tokio::spawn(async move { client.request_work(request(1)).await });
    store.entered.acquire().await.unwrap().forget();
    assigning.abort();
    let _ = assigning.await;
    store.release.add_permits(1);
    let assignment = work(&worker).await;
    assert!(
        worker
            .request_work(request(1))
            .await
            .unwrap()
            .assignments
            .is_empty(),
        "one assignment per live input"
    );
    assert!(
        worker
            .submit_results("finish", vec![refresh(&assignment.inputs[0])])
            .await
            .unwrap()
            .is_complete()
    );
    worker.acknowledge_submission("finish").await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ready_queue_workers_submit_only_their_assigned_inputs() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let server = owner(store.clone()).await;
    let handle = server.handle();
    let worker = handle.worker();
    handle.ingest(change("ready")).await.unwrap();
    handle
        .configure_ready_queue(u64::MAX, ReadyQueueOptions::default())
        .await
        .unwrap();
    let assignment = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(a) = worker.take_ready().await.unwrap() {
                break wire(&a);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(assignment.inputs.iter().all(|i| i.continuation.is_none()));
    let mut unknown = refresh(&assignment.inputs[0]);
    let TaskResult::Refresh { task_id, .. } = &mut unknown else {
        unreachable!()
    };
    *task_id = "unassigned".into();
    assert!(
        worker
            .submit_results("invalid", vec![unknown])
            .await
            .is_err()
    );
    assert!(
        worker
            .submit_results("ready-result", vec![refresh(&assignment.inputs[0])])
            .await
            .unwrap()
            .is_complete()
    );
    worker.acknowledge_submission("ready-result").await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn page_acknowledgements_and_recovered_assignments_carry_continuations() {
    for checkpointed in [false, true] {
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let journal = Arc::new(MemoryJournal::default());
        let mut config = commerce_configuration();
        config.projects[0]
            .subscriptions
            .retain(|s| s.id == "s-product");
        let mut engine = if checkpointed {
            Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
                .await
                .unwrap()
        } else {
            Engine::open_ephemeral(store.clone(), config.clone())
                .await
                .unwrap()
        };
        let source = commerce_entity("Price", "source");
        engine
            .ingest(Change {
                entity: source.clone(),
                changed_at: 10,
                metadata: Metadata::new(),
            })
            .await
            .unwrap();
        let assignment: Assignment = wire(
            &engine
                .request_work(wire(&request(1)))
                .await
                .unwrap()
                .assignments
                .remove(0),
        );
        let input = &assignment.inputs[0];
        assert!(input.continuation.is_none());
        let first = TaskResult::Resolution {
            task_id: input.task.id.clone(),
            page: ResolutionPage {
                targets: vec![Target {
                    entity: commerce_entity("Variant", "first"),
                    metadata: Metadata::new(),
                }],
                continuation: Some("page-2".into()),
            },
        };
        let ack: SubmissionStatus = wire(
            &engine
                .submit_worker_results("page-one", &wire(&vec![first]))
                .await
                .unwrap(),
        );
        assert_eq!(
            ack.inputs[0].state,
            InputAck::Continue {
                continuation: "page-2".into()
            }
        );
        engine.acknowledge_submission("page-one").unwrap();
        let other = engine.request_work(request(4)).await.unwrap();
        assert!(
            other
                .assignments
                .iter()
                .flat_map(|a| &a.inputs)
                .all(|i| i.task.id != input.task.id),
            "unfinished source remains assigned"
        );
        drop(engine);
        let mut engine = if checkpointed {
            Engine::open_checkpointed(store.clone(), journal.clone(), config)
                .await
                .unwrap()
        } else {
            Engine::open_ephemeral(store.clone(), config).await.unwrap()
        };
        let assignments = engine.request_work(request(16)).await.unwrap().assignments;
        let resumed = assignments
            .into_iter()
            .flat_map(|a| a.inputs)
            .find(|i| i.task.entity == source)
            .unwrap();
        if checkpointed {
            assert_eq!(resumed.task.id, input.task.id);
            assert_eq!(resumed.continuation.as_deref(), Some("page-2"));
        } else {
            assert_ne!(resumed.task.id, input.task.id);
            assert!(resumed.continuation.is_none());
        }
        let final_page = TaskResult::Resolution {
            task_id: resumed.task.id.clone(),
            page: ResolutionPage {
                targets: vec![Target {
                    entity: commerce_entity("Variant", "last"),
                    metadata: Metadata::new(),
                }],
                continuation: None,
            },
        };
        let ack: SubmissionStatus = wire(
            &engine
                .submit_worker_results("final-page", &[final_page])
                .await
                .unwrap(),
        );
        assert_eq!(ack.inputs[0].state, InputAck::Complete);
        engine.acknowledge_submission("final-page").unwrap();
        let state = store.get(&source).await.unwrap().unwrap();
        assert!(state.impacts["price-variant"].bounds.is_none());
        assert!(
            store
                .get(&commerce_entity("Variant", "last"))
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn receipt_capacity_rejects_before_effects_and_explicit_acknowledgement_releases_it() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut engine = Engine::open_ephemeral(store.clone(), refresh_config())
        .await
        .unwrap();
    for i in 0..1024 {
        engine.ingest(change(&format!("{i:04}"))).await.unwrap();
    }
    let mut sequence = 0;
    // Discovery windows can produce fewer than 256 inputs; keep every completed
    // receipt unacknowledged until the documented 1024-input capacity is held.
    let mut completed = 0;
    while completed < 1024 {
        let offer = engine.request_work(request(4)).await.unwrap();
        for a in offer.assignments {
            let results: Vec<_> = a.inputs.iter().map(refresh).collect();
            completed += results.len();
            assert!(
                engine
                    .submit_worker_results(&format!("receipt-{sequence}"), &results)
                    .await
                    .unwrap()
                    .is_complete()
            );
            sequence += 1;
        }
    }
    engine.ingest(change("overflow")).await.unwrap();
    let assignment = engine
        .request_work(request(1))
        .await
        .unwrap()
        .assignments
        .remove(0);
    let results = vec![refresh(&assignment.inputs[0])];
    assert!(
        engine
            .submit_worker_results("overflow", &results)
            .await
            .is_err()
    );
    assert!(
        store
            .get(&change("overflow").entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
    engine.acknowledge_submission("receipt-0").unwrap();
    assert!(
        engine
            .submit_worker_results("overflow", &results)
            .await
            .unwrap()
            .is_complete()
    );
    engine.acknowledge_submission("overflow").unwrap();
}

#[tokio::test]
async fn shutdown_discards_volatile_receipts_and_reopen_redispatches_durable_demand() {
    let store = Arc::new(FaultStore::new().await);
    let server = owner(store.clone()).await;
    let handle = server.handle();
    let worker = handle.worker();
    handle.ingest(change("recovery")).await.unwrap();
    let assignment = work(&worker).await;
    let old_input = assignment.inputs[0].task.id.clone();
    store.fail_clear.store(true, Ordering::SeqCst);
    assert_eq!(
        worker
            .submit_results("old-session", vec![refresh(&assignment.inputs[0])])
            .await
            .unwrap()
            .inputs[0]
            .state,
        InputAck::Pending
    );
    server.shutdown().await.unwrap();
    store.fail_clear.store(false, Ordering::SeqCst);
    let server = owner(store.clone()).await;
    let worker = server.handle().worker();
    assert!(worker.retry_submission("old-session").await.is_err());
    let assignment = work(&worker).await;
    assert_ne!(assignment.inputs[0].task.id, old_input);
    assert!(
        worker
            .submit_results("new-session", vec![refresh(&assignment.inputs[0])])
            .await
            .unwrap()
            .is_complete()
    );
    worker.acknowledge_submission("new-session").await.unwrap();
    server.shutdown().await.unwrap();
    assert!(
        !store
            .get(&change("recovery").entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
}

#[tokio::test]
async fn checkpointed_actor_resumes_a_page_through_worker_assignment_messages() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let mut config = commerce_configuration();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-product");
    let server = ConcurrentCoordinator::open_checkpointed(
        store.clone(),
        journal.clone(),
        config.clone(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let handle = server.handle();
    let worker = handle.worker();
    let source = commerce_entity("Price", "paged");
    handle
        .ingest(Change {
            entity: source.clone(),
            changed_at: 10,
            metadata: Metadata::new(),
        })
        .await
        .unwrap();
    let assignment = work(&worker).await;
    let original = &assignment.inputs[0];
    let result = TaskResult::Resolution {
        task_id: original.task.id.clone(),
        page: ResolutionPage {
            targets: vec![],
            continuation: Some("resume-token".into()),
        },
    };
    let status: SubmissionStatus = wire(
        &worker
            .submit_results("checkpoint", wire(&vec![result]))
            .await
            .unwrap(),
    );
    assert_eq!(
        status.inputs[0].state,
        InputAck::Continue {
            continuation: "resume-token".into()
        }
    );
    worker.acknowledge_submission("checkpoint").await.unwrap();
    server.shutdown().await.unwrap();
    let server = ConcurrentCoordinator::open_checkpointed(
        store.clone(),
        journal,
        config,
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let worker = server.handle().worker();
    let assignment = work(&worker).await;
    let resumed = &assignment.inputs[0];
    assert_eq!(resumed.task.id, original.task.id);
    assert_eq!(resumed.continuation.as_deref(), Some("resume-token"));
    let result = TaskResult::Resolution {
        task_id: resumed.task.id.clone(),
        page: ResolutionPage {
            targets: vec![],
            continuation: None,
        },
    };
    assert!(
        worker
            .submit_results("finish-resume", vec![result])
            .await
            .unwrap()
            .is_complete()
    );
    worker
        .acknowledge_submission("finish-resume")
        .await
        .unwrap();
    server.shutdown().await.unwrap();
    assert!(
        store.get(&source).await.unwrap().unwrap().impacts["price-variant"]
            .bounds
            .is_none()
    );
}
