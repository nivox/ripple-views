use async_trait::async_trait;
use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore, ProjectStore,
    },
    entities::{
        CoalescerConfig, EntityManager, EntityManagerDeps, ResolutionCompletion,
        ResolutionTargetPage,
    },
    model::{
        Bounds, Change, ChangeMetadata, EntityRef, ImpactContinuation, Project, ProjectViewConfig,
        SourceEntityState, SourceEntityType, SourceRelationship, ViewDefinition,
        ViewDependencyBuilder, ViewEntityRef, ViewEntityState, ViewInstanceState, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::{Barrier, Notify};

struct BarrieredSourceStore {
    inner: Arc<dyn SourceEntityStore>,
    read_calls: AtomicUsize,
    put_calls: AtomicUsize,
    conflicts: AtomicUsize,
    /// When `Some`, the first `write_many` call waits on `entered` + `release`.
    write_gate: tokio::sync::Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

impl BarrieredSourceStore {
    fn new(inner: Arc<dyn SourceEntityStore>) -> Self {
        Self {
            inner,
            read_calls: AtomicUsize::new(0),
            put_calls: AtomicUsize::new(0),
            conflicts: AtomicUsize::new(0),
            write_gate: tokio::sync::Mutex::new(None),
        }
    }

    async fn arm_write_gate(&self) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.write_gate.lock().await = Some((entered.clone(), release.clone()));
        (entered, release)
    }

    fn reset_counts(&self) {
        self.read_calls.store(0, Ordering::SeqCst);
        self.put_calls.store(0, Ordering::SeqCst);
        self.conflicts.store(0, Ordering::SeqCst);
    }
}

#[async_trait]
impl EntityStateStore<EntityRef, SourceEntityState> for BarrieredSourceStore {
    async fn read(
        &self,
        entity: &EntityRef,
    ) -> Result<Option<Versioned<SourceEntityState>>, StoreError> {
        self.inner.read(entity).await
    }

    async fn read_many(
        &self,
        entities: &[EntityRef],
    ) -> Result<ReadManyOutcome<EntityRef, SourceEntityState>, StoreError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.read_many(entities).await
    }

    async fn write(
        &self,
        mutation: &ConditionalWrite<EntityRef, SourceEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        self.inner.write(mutation).await
    }

    async fn write_many(
        &self,
        mutations: &[ConditionalWrite<EntityRef, SourceEntityState>],
    ) -> Result<BulkWriteOutcome<EntityRef>, StoreError> {
        self.put_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.write_gate.lock().await.take();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        let outcome = self.inner.write_many(mutations).await?;
        self.conflicts
            .fetch_add(outcome.conflicts.len(), Ordering::SeqCst);
        Ok(outcome)
    }

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(EntityRef, StoreRevision)>, StoreError> {
        self.inner.scan_settled(cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<EntityRef>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<EntityRef>>, StoreError> {
        self.inner.scan_pending(after, limit).await
    }
}

impl SourceEntityStore for BarrieredSourceStore {}

struct CountingProjectStore {
    inner: InMemoryProjectStore,
    calls: AtomicUsize,
}

impl CountingProjectStore {
    fn new(projects: Vec<Project>) -> Self {
        Self {
            inner: InMemoryProjectStore::new(projects),
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ProjectStore for CountingProjectStore {
    async fn get_project(
        &self,
        project_id: &str,
    ) -> Result<Option<Project>, ripple_views::config::ConfigStoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_project(project_id).await
    }

    async fn get_projects(
        &self,
        project_ids: &[&str],
    ) -> Result<HashMap<Arc<str>, Project>, ripple_views::config::ConfigStoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_projects(project_ids).await
    }
}

async fn setup_test_engine(
    coalescing: CoalescerConfig,
) -> (
    Arc<EntityManager>,
    Arc<BarrieredSourceStore>,
    Arc<dyn ViewEntityStore>,
    Arc<CountingProjectStore>,
    CatalogManager,
) {
    let db = SqliteEntityStore::memory().await.unwrap();
    let raw_sources: Arc<dyn SourceEntityStore> =
        Arc::new(db.source_builder().build().await.unwrap());
    let sources = Arc::new(BarrieredSourceStore::new(raw_sources));
    let views: Arc<dyn ViewEntityStore> = Arc::new(db.view_builder().build().await.unwrap());

    let source_types = vec![
        SourceEntityType {
            id: "Product".into(),
        },
        SourceEntityType { id: "Price".into() },
    ];
    let rels = vec![SourceRelationship {
        id: "product-prices".into(),
        owner_type: "Product".into(),
        related_type: "Price".into(),
        recursive: false,
    }];
    let deps_builder = ViewDependencyBuilder::new("Product", &rels)
        .unwrap()
        .depends_on("Price", "price-dep", ["product-prices"])
        .unwrap()
        .build();
    let view_defs = vec![ViewDefinition {
        id: "product-view".into(),
        root_entity_type: "Product".into(),
        dependencies: deps_builder,
        stability_period: 5,
        max_latency: 50,
    }];
    let catalog = CatalogManager::new(CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new(source_types)),
        relationships: Arc::new(InMemoryRelationshipStore::new(rels)),
        views: Arc::new(InMemoryViewDefinitionStore::new(view_defs)),
    })
    .await
    .unwrap();

    let mut instances = BTreeMap::new();
    instances.insert(
        "default".into(),
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: "inc-1".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-inc-1".into(),
                },
            },
        },
    );
    let mut project_views = BTreeMap::new();
    project_views.insert("product-view".into(), ProjectViewConfig { instances });
    let projects = Arc::new(CountingProjectStore::new(vec![Project {
        id: "proj-1".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: project_views,
    }]));

    let mut engine_deps = EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    );
    engine_deps.coalescing = coalescing;
    let engine = Arc::new(EntityManager::new(engine_deps));

    (engine, sources, views, projects, catalog)
}

#[tokio::test]
async fn barriered_32_followers_coalesce_into_single_read_and_put() {
    let (engine, sources, _views, projects, _catalog) =
        setup_test_engine(CoalescerConfig::default()).await;

    let entity = EntityRef {
        project_id: "proj-1".into(),
        entity_type: "Price".into(),
        entity_id: "price-hot".into(),
    };

    // Arm write gate on Wave 1 (leader).
    let (entered, release) = sources.arm_write_gate().await;

    let leader_engine = engine.clone();
    let leader_entity = entity.clone();
    let leader = tokio::spawn(async move {
        leader_engine
            .ingest_change(&Change {
                entity: leader_entity,
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            })
            .await
    });

    entered.notified().await;
    // Reset counters so we measure only the 32 followers' Wave 2.
    sources.reset_counts();
    let proj_before = projects.calls();

    let mut followers = Vec::new();
    for i in 0..32u64 {
        let eng = engine.clone();
        let ent = entity.clone();
        followers.push(tokio::spawn(async move {
            eng.ingest_change(&Change {
                entity: ent,
                changed_at: 20 + i,
                metadata: ChangeMetadata::new(),
            })
            .await
        }));
    }
    // Give follower tasks a chance to submit into Layer 1 pending while Wave 1 is in-flight.
    tokio::task::yield_now().await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    release.notify_one();
    leader.await.unwrap().unwrap();
    for f in followers {
        f.await.unwrap().unwrap();
    }

    assert_eq!(sources.read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sources.put_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sources.conflicts.load(Ordering::SeqCst), 0);
    // ProjectStore was queried only once for the entire 32-follower wave.
    assert_eq!(projects.calls() - proj_before, 1);

    let stored = sources.read(&entity).await.unwrap().unwrap();
    let bounds = stored.state.impacts["product-prices"].pending[&ImpactContinuation {
        view_id: "product-view".into(),
        view_dependency_id: "price-dep".into(),
    }];
    assert_eq!(
        bounds,
        Bounds {
            earliest: 10,
            latest: 51
        }
    );
}

#[tokio::test]
async fn unbarriered_32_callers_on_cold_key_have_zero_conflicts() {
    let (engine, sources, _views, _projects, _catalog) =
        setup_test_engine(CoalescerConfig::default()).await;

    let entity = EntityRef {
        project_id: "proj-1".into(),
        entity_type: "Price".into(),
        entity_id: "price-race".into(),
    };

    let barrier = Arc::new(Barrier::new(32));
    let mut tasks = Vec::new();
    for i in 0..32u64 {
        let eng = engine.clone();
        let ent = entity.clone();
        let b = barrier.clone();
        tasks.push(tokio::spawn(async move {
            b.wait().await;
            eng.ingest_change(&Change {
                entity: ent,
                changed_at: 100 + i,
                metadata: ChangeMetadata::new(),
            })
            .await
        }));
    }

    for t in tasks {
        t.await.unwrap().unwrap();
    }

    assert_eq!(sources.conflicts.load(Ordering::SeqCst), 0);
    assert!(sources.put_calls.load(Ordering::SeqCst) <= 2);
}

#[tokio::test]
async fn propagation_fan_in_coalesces_targets_with_zero_conflicts() {
    let (engine, _sources, views, _projects, _catalog) =
        setup_test_engine(CoalescerConfig::default()).await;

    let barrier = Arc::new(Barrier::new(16));
    let mut tasks = Vec::new();
    for i in 0..16u64 {
        let eng = engine.clone();
        let b = barrier.clone();
        tasks.push(tokio::spawn(async move {
            b.wait().await;
            let mut continuations = BTreeMap::new();
            continuations.insert(
                ImpactContinuation {
                    view_id: "product-view".into(),
                    view_dependency_id: "price-dep".into(),
                },
                Bounds::at(10 + i),
            );
            eng.apply_resolution_target_page(&ResolutionTargetPage {
                source: EntityRef {
                    project_id: "proj-1".into(),
                    entity_type: "Price".into(),
                    entity_id: format!("price-{i}"),
                },
                relationship_id: "product-prices".into(),
                continuations,
                target_entity_ids: vec!["prod-celebrity".into()],
            })
            .await
        }));
    }

    for t in tasks {
        t.await.unwrap().unwrap();
    }

    let view_key = ViewEntityRef {
        project_id: "proj-1".into(),
        view_id: "product-view".into(),
        instance_id: "default".into(),
        incarnation: "inc-1".into(),
        entity_id: "prod-celebrity".into(),
    };
    let view_state: ViewEntityState = views.read(&view_key).await.unwrap().unwrap().state;
    let demand = view_state.pending_demand().unwrap();
    assert_eq!(
        demand.bounds,
        Bounds {
            earliest: 10,
            latest: 25
        }
    );
}

#[tokio::test]
async fn backpressure_chunks_oversized_batch_without_deadlock() {
    let cfg = CoalescerConfig {
        enabled: true,
        max_tracked_keys: 4,
        max_wave_keys: 2,
    };
    let (engine, sources, _views, _projects, _catalog) = setup_test_engine(cfg).await;

    let mut changes = Vec::new();
    for i in 0..20u64 {
        changes.push(Change {
            entity: EntityRef {
                project_id: "proj-1".into(),
                entity_type: "Price".into(),
                entity_id: format!("price-bp-{i}"),
            },
            changed_at: 50 + i,
            metadata: ChangeMetadata::new(),
        });
    }

    engine.ingest_changes(&changes).await.unwrap();

    for i in 0..20 {
        let ent = EntityRef {
            project_id: "proj-1".into(),
            entity_type: "Price".into(),
            entity_id: format!("price-bp-{i}"),
        };
        assert!(sources.read(&ent).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn caller_cancellation_does_not_affect_co_waiter() {
    let (engine, sources, _views, _projects, _catalog) =
        setup_test_engine(CoalescerConfig::default()).await;

    let entity = EntityRef {
        project_id: "proj-1".into(),
        entity_type: "Price".into(),
        entity_id: "price-cancel".into(),
    };

    let (entered, release) = sources.arm_write_gate().await;

    let eng1 = engine.clone();
    let ent1 = entity.clone();
    let mut fut1 = Box::pin(async move {
        eng1.ingest_change(&Change {
            entity: ent1,
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
    });

    // Poll fut1 until it enters the write gate.
    tokio::select! {
        _ = &mut fut1 => panic!("fut1 should be gated"),
        _ = entered.notified() => {}
    }

    // Drop fut1 mid-await while spawning a co-waiter on the same key.
    drop(fut1);

    let eng2 = engine.clone();
    let ent2 = entity.clone();
    let waiter2 = tokio::spawn(async move {
        eng2.ingest_change(&Change {
            entity: ent2,
            changed_at: 20,
            metadata: ChangeMetadata::new(),
        })
        .await
    });

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    release.notify_one();
    waiter2.await.unwrap().unwrap();

    let stored = sources.read(&entity).await.unwrap().unwrap();
    assert!(stored.state.has_pending());
}

#[tokio::test]
async fn settlement_race_resolves_via_cas_conflict_and_clamps_covered_demand() {
    let (engine, sources, _views, _projects, _catalog) =
        setup_test_engine(CoalescerConfig::default()).await;

    let entity = EntityRef {
        project_id: "proj-1".into(),
        entity_type: "Price".into(),
        entity_id: "price-settle-race".into(),
    };

    // Seed initial demand at t=10.
    engine
        .ingest_change(&Change {
            entity: entity.clone(),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let generation = sources
        .read(&entity)
        .await
        .unwrap()
        .unwrap()
        .state
        .generation;

    // Gate the next demand write (at t=20) right before write_many.
    let (entered, release) = sources.arm_write_gate().await;
    let eng = engine.clone();
    let ent = entity.clone();
    let demand_task = tokio::spawn(async move {
        eng.ingest_change(&Change {
            entity: ent,
            changed_at: 20,
            metadata: ChangeMetadata::new(),
        })
        .await
    });

    entered.notified().await;

    // While demand_task is paused with stale revision, settle through t=50!
    engine
        .settle_resolution(&ResolutionCompletion {
            entity: entity.clone(),
            captured_generation: generation,
            relationship_id: "product-prices".into(),
            continuations: vec![ImpactContinuation {
                view_id: "product-view".into(),
                view_dependency_id: "price-dep".into(),
            }],
            covered_through: 50,
        })
        .await
        .unwrap();

    release.notify_one();
    demand_task.await.unwrap().unwrap();

    // Demand at t=20 < covered_through=50 should be suppressed on reread.
    let final_state = sources.read(&entity).await.unwrap().unwrap().state;
    assert!(!final_state.has_pending());
    assert_eq!(sources.conflicts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn disabled_coalescing_works_cleanly() {
    let (engine, sources, _views, _projects, _catalog) =
        setup_test_engine(CoalescerConfig::disabled()).await;

    let entity = EntityRef {
        project_id: "proj-1".into(),
        entity_type: "Price".into(),
        entity_id: "price-disabled".into(),
    };

    engine
        .ingest_change(&Change {
            entity: entity.clone(),
            changed_at: 42,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    assert!(
        sources
            .read(&entity)
            .await
            .unwrap()
            .unwrap()
            .state
            .has_pending()
    );
}
