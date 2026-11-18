use async_trait::async_trait;
use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions},
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

struct UnusedJournal;
#[async_trait]
impl Journal for UnusedJournal {
    async fn append(&self, _: &JournalEntry) -> Result<u64> {
        panic!("ephemeral execution used the journal")
    }
    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        panic!("ephemeral execution read the journal")
    }
    async fn len(&self) -> Result<u64> {
        panic!("ephemeral execution inspected the journal")
    }
    async fn read(&self, _: u64, _: usize) -> Result<JournalPage> {
        panic!("ephemeral execution read the journal")
    }
}

fn change(kind: &str, time: u64) -> Change {
    Change {
        entity: commerce_entity(kind, "one"),
        changed_at: time,
        metadata: Metadata::new(),
    }
}

#[tokio::test]
async fn default_and_explicit_ephemeral_execution_never_access_a_journal() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut engine = Engine::open(
        store.clone(),
        Arc::new(UnusedJournal),
        commerce_configuration(),
    )
    .await
    .unwrap();
    assert_eq!(engine.execution_mode(), ExecutionMode::Ephemeral);
    engine.ingest(change("Price", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: Some("next".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(engine.continuation(&task.id).as_deref(), Some("next"));
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    assert!(
        store.get(&task.entity).await.unwrap().unwrap().impacts["price-variant"]
            .bounds
            .is_none()
    );
    drop(engine);
    let mut reopened = Engine::open_ephemeral(store.clone(), commerce_configuration())
        .await
        .unwrap();
    assert!(reopened.tasks().is_empty());
    assert!(
        reopened
            .apply_results(&[TaskResult::Resolution {
                task_id: task.id,
                page: ResolutionPage {
                    targets: vec![],
                    continuation: None
                }
            }])
            .await
            .is_err()
    );

    let coordinator = ConcurrentCoordinator::open(
        store,
        Arc::new(UnusedJournal),
        commerce_configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let handle = coordinator.handle();
    handle.ingest(change("Product", 10)).await.unwrap();
    let batches = handle
        .schedule_batches(100, 1, 32, 1024 * 1024)
        .await
        .unwrap();
    let answers = batches[0]
        .inputs
        .iter()
        .map(|t| TaskResult::Refresh {
            task_id: t.id.clone(),
            covered_through: 11,
        })
        .collect();
    assert!(
        handle
            .apply_results(answers)
            .await
            .unwrap()
            .iter()
            .all(|r| matches!(r, ApplyResult::Applied { finished: true }))
    );
    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn ephemeral_crash_after_partial_propagation_rediscovers_current_demand() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let mut engine = Engine::open_ephemeral(store.clone(), commerce_configuration())
        .await
        .unwrap();
    engine.ingest(change("Price", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let target = commerce_entity("Variant", "target");
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![Target {
                    entity: target.clone(),
                    metadata: Metadata::new(),
                }],
                continuation: Some("page-two".into()),
            },
        )
        .await
        .unwrap();
    engine.ingest(change("Price", 20)).await.unwrap();
    drop(engine);
    let mut reopened = Engine::open_ephemeral(store.clone(), commerce_configuration())
        .await
        .unwrap();
    let tasks = reopened.schedule(100, 16).await.unwrap();
    let fresh = tasks.iter().find(|t| t.entity == task.entity).unwrap();
    assert_ne!(fresh.id, task.id);
    assert_eq!(
        fresh.bounds,
        Bounds {
            earliest: 10,
            latest: 20
        }
    );
    assert_eq!(reopened.continuation(&fresh.id), None);
    assert!(store.get(&target).await.unwrap().unwrap().has_pending());
    let WorkKind::Resolve { revision, .. } = &fresh.kind else {
        panic!("resolver")
    };
    assert_eq!(*revision, 2);
}

struct FailReconciliation {
    store: Arc<SqliteStore>,
    armed: AtomicBool,
}
#[async_trait]
impl CoordinationStore for FailReconciliation {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.store.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        if self.armed.load(Ordering::SeqCst) {
            return Err(Error::Backend("reconciliation unavailable".into()));
        }
        self.store.get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        self.store.compare_and_set(v, s).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.store.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.store.scan(a, n).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.store.scan_pending(a, n).await
    }
}

#[tokio::test]
async fn ephemeral_refresh_is_not_accepted_before_durable_reconciliation() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let fault = Arc::new(FailReconciliation {
        store: store.clone(),
        armed: AtomicBool::new(false),
    });
    let mut engine = Engine::open_ephemeral(fault.clone(), commerce_configuration())
        .await
        .unwrap();
    engine.ingest(change("Product", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    fault.armed.store(true, Ordering::SeqCst);
    let result = engine
        .apply_results(&[TaskResult::Refresh {
            task_id: task.id.clone(),
            covered_through: 11,
        }])
        .await
        .unwrap();
    assert!(matches!(&result[0], ApplyResult::Deferred { .. }));
    assert!(engine.has_task(&task.id));
    drop(engine);
    fault.armed.store(false, Ordering::SeqCst);
    let mut reopened = Engine::open_ephemeral(store.clone(), commerce_configuration())
        .await
        .unwrap();
    let fresh = reopened.schedule(100, 1).await.unwrap().remove(0);
    assert_ne!(fresh.id, task.id);
    reopened.complete_refresh(&fresh.id, 11).await.unwrap();
    assert!(
        !store
            .get(&fresh.entity)
            .await
            .unwrap()
            .unwrap()
            .has_pending()
    );
    drop(reopened);
    let reopened = Engine::open_ephemeral(store, commerce_configuration())
        .await
        .unwrap();
    assert!(reopened.tasks().is_empty());
}

#[tokio::test]
async fn checkpointed_mode_restores_acknowledged_continuation() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
            .await
            .unwrap();
    assert_eq!(engine.execution_mode(), ExecutionMode::Checkpointed);
    engine.ingest(change("Price", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    let target = commerce_entity("Variant", "target");
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![Target {
                    entity: target.clone(),
                    metadata: Metadata::new(),
                }],
                continuation: Some("page-two".into()),
            },
        )
        .await
        .unwrap();
    drop(engine);
    let mut reopened =
        Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
            .await
            .unwrap();
    assert_eq!(reopened.continuation(&task.id).as_deref(), Some("page-two"));
    assert!(store.get(&target).await.unwrap().unwrap().has_pending());
    reopened
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    drop(reopened);
    let reopened = Engine::open_checkpointed(store, journal, commerce_configuration())
        .await
        .unwrap();
    assert!(!reopened.has_task(&task.id));
}

#[tokio::test]
async fn ephemeral_actor_preserves_concurrent_ingress_and_retries_an_unsettled_result() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let fault = Arc::new(FailReconciliation {
        store: store.clone(),
        armed: AtomicBool::new(false),
    });
    let owner = ConcurrentCoordinator::open_ephemeral(
        fault.clone(),
        commerce_configuration(),
        ConcurrentOptions::default(),
    )
    .await
    .unwrap();
    let mut jobs = tokio::task::JoinSet::new();
    for time in 1..=32 {
        let handle = owner.handle();
        jobs.spawn(async move {
            handle.ingest(change("Price", time)).await.unwrap();
        });
    }
    while let Some(result) = jobs.join_next().await {
        result.unwrap();
    }
    let handle = owner.handle();
    let task = handle.schedule(100, 1).await.unwrap().remove(0);
    assert_eq!(
        task.bounds,
        Bounds {
            earliest: 1,
            latest: 32
        }
    );
    fault.armed.store(true, Ordering::SeqCst);
    let answer = TaskResult::Resolution {
        task_id: task.id.clone(),
        page: ResolutionPage {
            targets: vec![],
            continuation: None,
        },
    };
    assert!(matches!(
        &handle.apply_results(vec![answer.clone()]).await.unwrap()[0],
        ApplyResult::Deferred { .. }
    ));
    assert!(
        handle
            .snapshot()
            .await
            .unwrap()
            .active_task_ids
            .contains(&task.id)
    );
    fault.armed.store(false, Ordering::SeqCst);
    // Newer demand arrives while the original outcome awaits reconciliation.
    handle.ingest(change("Price", 33)).await.unwrap();
    assert!(matches!(
        &handle.apply_results(vec![answer]).await.unwrap()[0],
        ApplyResult::Applied { finished: true }
    ));
    let current = store.get(&task.entity).await.unwrap().unwrap();
    assert_eq!(current.impacts["price-variant"].bounds.unwrap().latest, 33);
    let fresh = handle.schedule(100, 1).await.unwrap().remove(0);
    assert_ne!(fresh.id, task.id);
    owner.shutdown().await.unwrap();
}

struct UncertainProgress {
    inner: Arc<MemoryJournal>,
    fail: AtomicBool,
}
#[async_trait]
impl Journal for UncertainProgress {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let offset = self.inner.append(entry).await?;
        if matches!(entry.event, JournalEvent::InputProgress { .. })
            && self.fail.swap(false, Ordering::SeqCst)
        {
            return Err(Error::Backend("lost checkpoint acknowledgement".into()));
        }
        Ok(offset)
    }
    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        self.inner.replay().await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
    async fn read(&self, offset: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(offset, limit).await
    }
}

#[tokio::test]
async fn uncertain_checkpoint_fences_until_replay_recovers_the_durable_cursor() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(UncertainProgress {
        inner: Arc::new(MemoryJournal::default()),
        fail: AtomicBool::new(true),
    });
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
            .await
            .unwrap();
    engine.ingest(change("Price", 10)).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    assert!(
        engine
            .apply_resolution_page(
                &task.id,
                ResolutionPage {
                    targets: vec![],
                    continuation: Some("page-two".into())
                }
            )
            .await
            .is_err()
    );
    assert!(engine.ingest(change("Price", 20)).await.is_err());
    drop(engine);
    let reopened =
        Engine::open_checkpointed(store, journal.inner.clone(), commerce_configuration())
            .await
            .unwrap();
    assert_eq!(reopened.continuation(&task.id).as_deref(), Some("page-two"));
}

#[tokio::test]
async fn checkpoint_replay_rejects_invalid_progress_transitions() {
    for invalid in [
        "empty",
        "oversize",
        "repeated",
        "completed",
        "unknown",
        "refresh",
    ] {
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let journal = Arc::new(MemoryJournal::default());
        let mut engine =
            Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
                .await
                .unwrap();
        engine
            .ingest(change(
                if invalid == "refresh" {
                    "Product"
                } else {
                    "Price"
                },
                10,
            ))
            .await
            .unwrap();
        let task = engine.schedule(100, 1).await.unwrap().remove(0);
        if invalid == "repeated" {
            engine
                .apply_resolution_page(
                    &task.id,
                    ResolutionPage {
                        targets: vec![],
                        continuation: Some("next".into()),
                    },
                )
                .await
                .unwrap();
        }
        if invalid == "completed" {
            journal
                .append(&JournalEntry {
                    id: "completion".into(),
                    event: JournalEvent::InputCompleted {
                        task_id: task.id.clone(),
                        outcome: Outcome::Resolved,
                    },
                })
                .await
                .unwrap();
        }
        let continuation = match invalid {
            "empty" => String::new(),
            "oversize" => "x".repeat(64 * 1024 + 1),
            _ => "next".into(),
        };
        journal
            .append(&JournalEntry {
                id: "invalid-progress".into(),
                event: JournalEvent::InputProgress {
                    task_id: if invalid == "unknown" {
                        "missing".into()
                    } else {
                        task.id
                    },
                    continuation,
                },
            })
            .await
            .unwrap();
        drop(engine);
        assert!(
            Engine::open_checkpointed(store, journal, commerce_configuration())
                .await
                .is_err(),
            "{invalid}"
        );
    }
}
