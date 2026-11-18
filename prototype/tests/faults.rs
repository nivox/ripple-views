use async_trait::async_trait;
use ripple_views::{
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Notify;

/// An actual backend error after the first target has durably committed.
struct FailSecondTarget {
    inner: Arc<SqliteStore>,
    armed: AtomicBool,
}

#[async_trait]
impl CoordinationStore for FailSecondTarget {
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
        if state.entity.entity_type == "Variant"
            && state.entity.entity_id == "v2"
            && self.armed.swap(false, Ordering::SeqCst)
        {
            return Err(Error::Backend(
                "injected second-target write failure".into(),
            ));
        }
        self.inner.compare_and_set(expected, state).await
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

fn event() -> Change {
    Change {
        entity: commerce_entity("Price", "price"),
        changed_at: 10,
        metadata: [("sku".into(), ["sku-1".into()].into())].into(),
    }
}

async fn partial_page_retries_without_skipping_targets(final_page: bool) {
    let inner = Arc::new(SqliteStore::memory().await.unwrap());
    let store = Arc::new(FailSecondTarget {
        inner: inner.clone(),
        armed: AtomicBool::new(true),
    });
    let journal = Arc::new(MemoryJournal::default());
    let mut engine = Engine::open_checkpointed(store, journal.clone(), commerce_configuration())
        .await
        .unwrap();
    engine.ingest(event()).await.unwrap();
    let task = engine.schedule(100, 1).await.unwrap().remove(0);
    assert!(matches!(task.kind, WorkKind::Resolve { .. }));
    // Establish a previous successful page so failure must preserve its cursor.
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: Some("page-2".into()),
            },
        )
        .await
        .unwrap();
    let variants = [
        commerce_entity("Variant", "v1"),
        commerce_entity("Variant", "v2"),
    ];
    let page = ResolutionPage {
        targets: variants
            .iter()
            .map(|entity| Target {
                entity: entity.clone(),
                metadata: Metadata::new(),
            })
            .collect(),
        continuation: if final_page {
            None
        } else {
            Some("page-3".into())
        },
    };

    let failure = engine
        .apply_resolution_page(&task.id, page.clone())
        .await
        .unwrap_err();
    assert!(matches!(failure, Error::Backend(_)));
    assert_eq!(engine.continuation(&task.id).as_deref(), Some("page-2"));
    assert!(engine.tasks().iter().any(|active| active.id == task.id));
    let first_target = inner.get(&variants[0]).await.unwrap().unwrap();
    assert_eq!(
        first_target.impacts["variant-product"].bounds,
        Some(Bounds::at(10))
    );
    assert!(inner.get(&variants[1]).await.unwrap().is_none());
    assert_eq!(
        inner.get(&task.entity).await.unwrap().unwrap().impacts["price-variant"].bounds,
        Some(Bounds::at(10))
    );
    assert!(!journal.replay().await.unwrap().iter().any(|entry| {
        matches!(&entry.event, JournalEvent::InputCompleted { task_id, .. } if task_id == &task.id)
    }));

    // The full page is retried; its already-committed first target is a duplicate.
    engine.apply_resolution_page(&task.id, page).await.unwrap();
    assert_eq!(
        inner.get(&variants[0]).await.unwrap().unwrap(),
        first_target
    );
    for variant in &variants {
        let state = inner.get(variant).await.unwrap().unwrap();
        assert_eq!(
            state.impacts["variant-product"].bounds,
            Some(Bounds::at(10))
        );
    }
    if !final_page {
        assert_eq!(engine.continuation(&task.id).as_deref(), Some("page-3"));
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
    }
    assert!(
        inner.get(&task.entity).await.unwrap().unwrap().impacts["price-variant"]
            .bounds
            .is_none()
    );

    // Finish both independent branches all the way through ordered coverage.
    for _ in 0..10 {
        engine.schedule(100, 10).await.unwrap();
        for task in engine.tasks() {
            match task.kind {
                WorkKind::Resolve { .. } => {
                    assert_eq!(task.entity.entity_type, "Variant");
                    assert_eq!(task.bounds, Bounds::at(10));
                    let product = commerce_entity("Product", &task.entity.entity_id);
                    engine
                        .apply_resolution_page(
                            &task.id,
                            ResolutionPage {
                                targets: vec![Target {
                                    entity: product,
                                    metadata: Metadata::new(),
                                }],
                                continuation: None,
                            },
                        )
                        .await
                        .unwrap();
                }
                WorkKind::Refresh { .. } => {
                    assert_eq!(task.bounds, Bounds::at(10));
                    engine.complete_refresh(&task.id, 20).await.unwrap();
                }
            }
        }
        if engine.is_idle().await.unwrap() {
            break;
        }
    }
    assert!(engine.is_idle().await.unwrap());
    for id in ["v1", "v2"] {
        let product = inner
            .get(&commerce_entity("Product", id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(product.refreshes["s-product"].covered_through, Some(20));
        assert!(product.refreshes["s-product"].bounds.is_none());
    }
}

#[tokio::test]
async fn failed_nonfinal_page_preserves_cursor_and_retries_every_target() {
    partial_page_retries_without_skipping_targets(false).await;
}

#[tokio::test]
async fn failed_final_page_does_not_complete_source_until_every_target_is_durable() {
    partial_page_retries_without_skipping_targets(true).await;
}

/// Commit first, then suspend the acknowledgement indefinitely until cancelled.
struct SuspendCreationAcknowledgement {
    inner: MemoryJournal,
    armed: AtomicBool,
    committed: Notify,
    release: Notify,
}

#[async_trait]
impl Journal for SuspendCreationAcknowledgement {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let position = self.inner.append(entry).await?;
        if matches!(entry.event, JournalEvent::TaskCreated(_))
            && self.armed.swap(false, Ordering::SeqCst)
        {
            self.committed.notify_one();
            self.release.notified().await;
        }
        Ok(position)
    }

    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        self.inner.replay().await
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }

    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

#[tokio::test]
async fn cancelled_creation_append_stops_mutations_until_replay_restores_frozen_task() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(SuspendCreationAcknowledgement {
        inner: MemoryJournal::default(),
        armed: AtomicBool::new(true),
        committed: Notify::new(),
        release: Notify::new(),
    });
    let configuration = commerce_configuration();
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), configuration.clone())
            .await
            .unwrap();
    engine.ingest(event()).await.unwrap();
    {
        let pending_schedule = engine.schedule(100, 1);
        tokio::pin!(pending_schedule);
        tokio::select! {
            result = &mut pending_schedule => panic!("append acknowledgement should be suspended: {result:?}"),
            () = journal.committed.notified() => {},
            () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("creation did not commit"),
        }
        // Dropping the pending future cancels it after durable TaskCreated but
        // before the engine has installed the task in its execution index.
    }
    let frozen = journal
        .replay()
        .await
        .unwrap()
        .into_iter()
        .find_map(|entry| {
            if let JournalEvent::TaskCreated(task) = entry.event {
                Some(task)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(frozen.entity, event().entity);
    assert_eq!(frozen.metadata, event().metadata);
    assert_eq!(frozen.bounds, Bounds::at(10));
    assert!(engine.tasks().is_empty());
    assert!(engine.ingest(event()).await.is_err());
    assert!(engine.schedule(100, 1).await.is_err());
    assert!(engine.reconcile().await.is_err());
    assert!(engine.is_idle().await.is_err());
    drop(engine);

    let mut recovered = Engine::open_checkpointed(store.clone(), journal, configuration)
        .await
        .unwrap();
    assert_eq!(recovered.tasks(), vec![frozen.clone()]);
    let newly_scheduled = recovered.schedule(100, 10).await.unwrap();
    assert!(
        newly_scheduled
            .iter()
            .all(|task| matches!(task.kind, WorkKind::Refresh { .. }))
    );
    recovered
        .apply_resolution_page(
            &frozen.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    for task in recovered.tasks() {
        recovered.complete_refresh(&task.id, 20).await.unwrap();
    }
    assert!(recovered.is_idle().await.unwrap());
    assert_eq!(
        store.get(&frozen.entity).await.unwrap().unwrap().refreshes["s-price"].covered_through,
        Some(20)
    );
}
