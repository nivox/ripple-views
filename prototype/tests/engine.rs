use async_trait::async_trait;
use ripple_views::{
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

async fn setup() -> (Engine, Arc<SqliteStore>, Arc<MemoryJournal>) {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), commerce_configuration())
            .await
            .unwrap();
    (engine, store, journal)
}

fn change(metadata: Metadata) -> Change {
    Change {
        entity: commerce_entity("Price", "p"),
        changed_at: 10,
        metadata,
    }
}

fn metadata(value: &str) -> Metadata {
    [("sku".into(), [value.into()].into())].into()
}

#[tokio::test]
async fn routing_changes_at_equal_time_and_reopened_demand_keep_distinct_revisions() {
    let (mut engine, store, _) = setup().await;
    let event = change(metadata("old"));
    engine.ingest(event.clone()).await.unwrap();
    engine.ingest(event.clone()).await.unwrap();
    assert_eq!(
        store.get(&event.entity).await.unwrap().unwrap().impacts["price-variant"].revision,
        1
    );
    engine.ingest(change(metadata("new"))).await.unwrap();
    let tasks = engine.schedule(100, 10).await.unwrap();
    let resolver = tasks
        .iter()
        .find(|t| matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    assert!(matches!(
        resolver.kind,
        WorkKind::Resolve { revision: 2, .. }
    ));
    engine.ingest(change(metadata("later"))).await.unwrap();
    engine
        .apply_resolution_page(
            &resolver.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    let state = store.get(&event.entity).await.unwrap().unwrap();
    assert_eq!(state.impacts["price-variant"].revision, 3);
    assert!(state.impacts["price-variant"].bounds.is_some());
    assert_eq!(state.metadata["sku"].len(), 3);

    let mut next = None;
    for _ in 0..3 {
        for task in engine.schedule(100, 10).await.unwrap() {
            if matches!(task.kind, WorkKind::Resolve { .. }) {
                next = Some(task);
            }
        }
    }
    engine
        .apply_resolution_page(
            &next.unwrap().id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    engine.ingest(event.clone()).await.unwrap();
    let state = store.get(&event.entity).await.unwrap().unwrap();
    assert_eq!(state.impacts["price-variant"].revision, 4);
    assert!(state.impacts["price-variant"].bounds.is_some());
}

#[tokio::test]
async fn page_scope_is_validated_before_any_target_is_written() {
    let (mut engine, store, _) = setup().await;
    engine.ingest(change(Metadata::new())).await.unwrap();
    let task = engine
        .schedule(100, 10)
        .await
        .unwrap()
        .into_iter()
        .find(|t| matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    let valid = commerce_entity("Variant", "valid");
    let mut foreign = commerce_entity("Variant", "foreign");
    foreign.project_id = "another-project".into();
    let page = ResolutionPage {
        targets: vec![
            Target {
                entity: valid.clone(),
                metadata: Metadata::new(),
            },
            Target {
                entity: foreign,
                metadata: Metadata::new(),
            },
        ],
        continuation: None,
    };
    assert!(engine.apply_resolution_page(&task.id, page).await.is_err());
    assert!(store.get(&valid).await.unwrap().is_none());
    assert!(engine.tasks().iter().any(|t| t.id == task.id));
}

struct AmbiguousCompletion {
    inner: MemoryJournal,
    fail: AtomicBool,
}

#[async_trait]
impl Journal for AmbiguousCompletion {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let position = self.inner.append(entry).await?;
        if matches!(entry.event, JournalEvent::InputCompleted { .. })
            && self.fail.swap(false, Ordering::SeqCst)
        {
            return Err(Error::Backend(
                "injected lost append acknowledgement".into(),
            ));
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
async fn ambiguous_durable_completion_stops_decisions_and_recovers_without_reexecuting() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(AmbiguousCompletion {
        inner: MemoryJournal::default(),
        fail: AtomicBool::new(true),
    });
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-price");
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    let event = change(Metadata::new());
    engine.ingest(event.clone()).await.unwrap();
    let task = engine.schedule(100, 10).await.unwrap().remove(0);
    assert!(engine.complete_refresh(&task.id, 20).await.is_err());
    assert!(engine.schedule(100, 10).await.is_err());
    assert!(engine.ingest(event.clone()).await.is_err());
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store.clone(), journal, config)
        .await
        .unwrap();
    assert!(recovered.tasks().is_empty());
    assert!(recovered.is_idle().await.unwrap());
    let state = store.get(&event.entity).await.unwrap().unwrap();
    assert_eq!(state.refreshes["s-price"].covered_through, Some(20));
    assert!(state.refreshes["s-price"].bounds.is_none());
}

#[tokio::test]
async fn recovery_rejects_database_pairing_and_configuration_changes() {
    let (engine, store, journal) = setup().await;
    drop(engine);
    let different_store = Arc::new(SqliteStore::memory().await.unwrap());
    assert!(
        Engine::open_checkpointed(different_store, journal.clone(), commerce_configuration())
            .await
            .is_err()
    );
    let mut changed = commerce_configuration();
    changed.rules[0].contract = "v2".into();
    assert!(
        Engine::open_checkpointed(store, journal, changed)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn recovery_rejects_a_semantically_invalid_committed_transition() {
    let (engine, store, journal) = setup().await;
    drop(engine);
    journal
        .append(&JournalEntry {
            id: "invalid-completion".into(),
            event: JournalEvent::InputCompleted {
                task_id: "never-created".into(),
                outcome: Outcome::Resolved,
            },
        })
        .await
        .unwrap();
    assert!(
        Engine::open_checkpointed(store, journal, commerce_configuration())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn old_completion_does_not_mutate_recreated_record() {
    let (mut engine, store, _) = setup().await;
    let event = change(Metadata::new());
    engine.ingest(event.clone()).await.unwrap();
    let task = engine
        .schedule(100, 10)
        .await
        .unwrap()
        .into_iter()
        .find(|t| matches!(t.kind, WorkKind::Resolve { .. }))
        .unwrap();
    let old = store.get(&event.entity).await.unwrap().unwrap();
    assert!(store.delete(&event.entity, &old.version).await.unwrap());
    engine.ingest(event.clone()).await.unwrap();
    let recreated = store.get(&event.entity).await.unwrap().unwrap();
    assert_ne!(old.version.lifetime, recreated.version.lifetime);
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
    assert_eq!(store.get(&event.entity).await.unwrap().unwrap(), recreated);
}

struct InterruptedCreation {
    inner: MemoryJournal,
    interrupt: AtomicBool,
}

#[async_trait]
impl Journal for InterruptedCreation {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let position = self.inner.append(entry).await?;
        if matches!(entry.event, JournalEvent::TaskCreated(_))
            && self.interrupt.swap(false, Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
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
async fn canceled_creation_future_requires_reopen_and_recovers_the_committed_task() {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(InterruptedCreation {
        inner: MemoryJournal::default(),
        interrupt: AtomicBool::new(true),
    });
    let mut config = commerce_configuration();
    config.rules.clear();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-price");
    let mut engine = Engine::open_checkpointed(store.clone(), journal.clone(), config.clone())
        .await
        .unwrap();
    engine.ingest(change(Metadata::new())).await.unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(20),
            engine.schedule(100, 10)
        )
        .await
        .is_err()
    );
    assert!(engine.tasks().is_empty());
    assert!(engine.schedule(100, 10).await.is_err());
    drop(engine);
    let mut recovered = Engine::open_checkpointed(store, journal, config)
        .await
        .unwrap();
    assert_eq!(recovered.tasks().len(), 1);
    assert!(recovered.schedule(100, 10).await.unwrap().is_empty());
    let task = recovered.tasks().remove(0);
    recovered.complete_refresh(&task.id, 20).await.unwrap();
    assert!(recovered.is_idle().await.unwrap());
}

struct PagedRecoveryJournal {
    inner: Arc<MemoryJournal>,
    reads: AtomicUsize,
    largest_request: AtomicUsize,
}

#[async_trait]
impl Journal for PagedRecoveryJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        self.inner.append(entry).await
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        assert!(limit <= 64, "recovery requested an unbounded page");
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.largest_request.fetch_max(limit, Ordering::SeqCst);
        self.inner.read(from, limit).await
    }

    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }

    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        Err(Error::Backend(
            "full-history replay collector must not be used".into(),
        ))
    }
}

/// The runtime must use pending-demand discovery even when many settled records
/// are retained. General entity scans remain diagnostic operations only.
struct PendingOnlyStore {
    inner: Arc<SqliteStore>,
}

#[async_trait]
impl CoordinationStore for PendingOnlyStore {
    async fn initialize(&self, config: &Configuration) -> Result<String> {
        self.inner.initialize(config).await
    }
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(entity).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        self.inner.compare_and_set(expected, state).await
    }
    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        self.inner.delete(entity, expected).await
    }
    async fn scan(&self, _: Option<&str>, _: usize) -> Result<Vec<EntityState>> {
        Err(Error::Backend(
            "general scans must not be used by the engine".into(),
        ))
    }
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(after, limit).await
    }
}

async fn completed_history(
    count: usize,
) -> (Arc<SqliteStore>, Arc<MemoryJournal>, Configuration, Task) {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let mut configuration = commerce_configuration();
    configuration.rules.clear();
    configuration.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-price");
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), configuration.clone())
            .await
            .unwrap();
    let mut first = None;
    for index in 0..count {
        engine
            .ingest(Change {
                entity: commerce_entity("Price", format!("history-{index:04}")),
                changed_at: 10,
                metadata: Metadata::new(),
            })
            .await
            .unwrap();
        let task = engine.schedule(100, 1).await.unwrap().remove(0);
        if first.is_none() {
            first = Some(task.clone());
        }
        engine.complete_refresh(&task.id, 20).await.unwrap();
    }
    (
        store,
        journal,
        configuration,
        first.expect("history must be nonempty"),
    )
}

#[tokio::test]
async fn recovery_streams_history_pages_and_retains_only_live_inputs() {
    let (store, journal, configuration, _) = completed_history(80).await;
    let mut engine =
        Engine::open_checkpointed(store.clone(), journal.clone(), configuration.clone())
            .await
            .unwrap();
    for index in 0..3 {
        engine
            .ingest(Change {
                entity: commerce_entity("Price", format!("unfinished-{index}")),
                changed_at: 10,
                metadata: Metadata::new(),
            })
            .await
            .unwrap();
    }
    let tasks = engine.schedule(100, 10).await.unwrap();
    assert_eq!(tasks.len(), 3);
    // Reproduce a completion committed immediately before process loss. Recovery
    // must reconcile this input before exposing its two unfinished siblings.
    journal
        .append(&JournalEntry {
            id: "completion-before-crash".into(),
            event: JournalEvent::InputCompleted {
                task_id: tasks[0].id.clone(),
                outcome: Outcome::Refreshed {
                    covered_through: 20,
                },
            },
        })
        .await
        .unwrap();
    drop(engine);
    let bounded = Arc::new(PagedRecoveryJournal {
        inner: journal,
        reads: AtomicUsize::new(0),
        largest_request: AtomicUsize::new(0),
    });
    let pending_only = Arc::new(PendingOnlyStore {
        inner: store.clone(),
    });
    let mut recovered = Engine::open_checkpointed(pending_only, bounded.clone(), configuration)
        .await
        .unwrap();
    assert!(bounded.reads.load(Ordering::SeqCst) > 2);
    assert_eq!(bounded.largest_request.load(Ordering::SeqCst), 64);
    assert_eq!(recovered.tasks().len(), 2);
    assert!(recovered.tasks().iter().all(|task| task.id != tasks[0].id));
    let completed = store.get(&tasks[0].entity).await.unwrap().unwrap();
    assert_eq!(completed.refreshes["s-price"].covered_through, Some(20));
    assert!(completed.refreshes["s-price"].bounds.is_none());
    assert!(recovered.schedule(100, 10).await.unwrap().is_empty());
    for task in recovered.tasks() {
        recovered.complete_refresh(&task.id, 20).await.unwrap();
    }
    assert!(recovered.is_idle().await.unwrap());
}

#[tokio::test]
async fn recovery_rejects_duplicate_live_task_id_across_pages() {
    let (store, journal, configuration, first_task) = completed_history(80).await;
    assert!(journal.len().await.unwrap() > 2 * 64);
    let mut live_task = first_task.clone();
    live_task.id = "live-task".into();
    live_task.entity.entity_id = "live-entity".into();
    journal
        .append(&JournalEntry {
            id: "live-created".into(),
            event: JournalEvent::TaskCreated(live_task.clone()),
        })
        .await
        .unwrap();
    // Keep this task live while enough independent tasks settle to cross pages.
    for index in 0..40 {
        let mut task = first_task.clone();
        task.id = format!("intermediate-task-{index}");
        task.entity.entity_id = format!("intermediate-entity-{index}");
        for (suffix, event) in [
            ("created", JournalEvent::TaskCreated(task.clone())),
            (
                "completed",
                JournalEvent::InputCompleted {
                    task_id: task.id.clone(),
                    outcome: Outcome::Refreshed {
                        covered_through: 20,
                    },
                },
            ),
            ("reconciled", JournalEvent::Reconciled { task_id: task.id }),
        ] {
            journal
                .append(&JournalEntry {
                    id: format!("intermediate-{index}-{suffix}"),
                    event,
                })
                .await
                .unwrap();
        }
    }
    // A different entity avoids a slot collision; the live ID itself must fail.
    live_task.entity.entity_id = "different-entity-same-live-id".into();
    journal
        .append(&JournalEntry {
            id: "duplicate-live-id".into(),
            event: JournalEvent::TaskCreated(live_task),
        })
        .await
        .unwrap();
    let bounded = Arc::new(PagedRecoveryJournal {
        inner: journal,
        reads: AtomicUsize::new(0),
        largest_request: AtomicUsize::new(0),
    });
    let error = match Engine::open_checkpointed(store, bounded.clone(), configuration).await {
        Ok(_) => panic!("live task identity reuse must fail recovery"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("duplicate live task identity"));
    assert!(bounded.reads.load(Ordering::SeqCst) > 2);
}
