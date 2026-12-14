use async_trait::async_trait;
use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore, ProjectViewError,
    },
    entities::{
        ChangeIngestor, DemandObserver, EntityDiagnostic, EntityDiagnosticReporter, EntityManager,
        EntityManagerDeps, GenerationGenerator, IngestError, RelationshipDemandUpdate,
        SourceDemandUpdate, ViewDemandUpdate, ViewPendingSchedule,
    },
    model::{
        Bounds, Change, ChangeMetadata, EntityRef, ImpactContinuation, MetadataLimits, Project,
        ProjectViewConfig, SourceEntityState, SourceEntityType, SourceRelationship, ViewCoverage,
        ViewDefinition, ViewDependencyBuilder, ViewEntityRef, ViewEntityState, ViewInstanceState,
        ViewStatus, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, SourceEntityStore,
        StoreError, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Default)]
struct RecordingObserver {
    sources: Mutex<Vec<SourceDemandUpdate>>,
    views: Mutex<Vec<ViewDemandUpdate>>,
}

impl RecordingObserver {
    fn take_sources(&self) -> Vec<SourceDemandUpdate> {
        std::mem::take(&mut *self.sources.lock().unwrap())
    }

    fn take_views(&self) -> Vec<ViewDemandUpdate> {
        std::mem::take(&mut *self.views.lock().unwrap())
    }
}

impl DemandObserver for RecordingObserver {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]) {
        self.sources.lock().unwrap().extend(updates.iter().cloned());
    }

    fn on_views_updated(&self, updates: &[ViewDemandUpdate]) {
        self.views.lock().unwrap().extend(updates.iter().cloned());
    }
}

#[derive(Default)]
struct RecordingProjectErrorObserver {
    errors: Mutex<Vec<ProjectViewError>>,
}

impl RecordingProjectErrorObserver {
    fn take(&self) -> Vec<ProjectViewError> {
        std::mem::take(&mut *self.errors.lock().unwrap())
    }
}

impl EntityDiagnosticReporter for RecordingProjectErrorObserver {
    fn report(&self, diagnostics: &[EntityDiagnostic]) {
        let mut guard = self.errors.lock().unwrap();
        for diag in diagnostics {
            if let EntityDiagnostic::ProjectView(err) = diag {
                guard.push(err.clone());
            }
        }
    }
}

struct SeqGenerationGenerator {
    next: AtomicUsize,
}

impl SeqGenerationGenerator {
    fn new() -> Self {
        Self {
            next: AtomicUsize::new(1),
        }
    }
}

impl GenerationGenerator for SeqGenerationGenerator {
    fn next_generation(&self) -> String {
        format!("gen-{}", self.next.fetch_add(1, Ordering::Relaxed))
    }
}

async fn setup_catalog() -> CatalogManager {
    let source_types = InMemorySourceTypeStore::new([
        SourceEntityType {
            id: "Product".into(),
        },
        SourceEntityType {
            id: "Variant".into(),
        },
        SourceEntityType { id: "Price".into() },
        SourceEntityType { id: "Store".into() },
        SourceEntityType {
            id: "Unrouted".into(),
        },
    ]);

    let rels = vec![
        SourceRelationship {
            id: "product-variants".into(),
            owner_type: "Product".into(),
            related_type: "Variant".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "variant-prices".into(),
            owner_type: "Variant".into(),
            related_type: "Price".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "product-selling-store".into(),
            owner_type: "Product".into(),
            related_type: "Store".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "product-fulfillment-store".into(),
            owner_type: "Product".into(),
            related_type: "Store".into(),
            recursive: false,
        },
    ];
    let relationships = InMemoryRelationshipStore::new(rels.clone());

    let everything = ViewDefinition {
        id: "products-everything".into(),
        root_entity_type: "Product".into(),
        dependencies: ViewDependencyBuilder::new("Product", &rels)
            .unwrap()
            .depends_on("Price", "prices", ["variant-prices", "product-variants"])
            .unwrap()
            .depends_on("Store", "selling-store", ["product-selling-store"])
            .unwrap()
            .depends_on("Store", "fulfillment-store", ["product-fulfillment-store"])
            .unwrap()
            .build(),
        stability_period: 2,
        max_latency: 30,
    };

    let price_only = ViewDefinition {
        id: "products-price".into(),
        root_entity_type: "Product".into(),
        dependencies: ViewDependencyBuilder::new("Product", &rels)
            .unwrap()
            .depends_on("Price", "prices", ["variant-prices", "product-variants"])
            .unwrap()
            .build(),
        stability_period: 5,
        max_latency: 20,
    };

    let views = InMemoryViewDefinitionStore::new([everything, price_only]);

    CatalogManager::new(CatalogStores {
        source_types: Arc::new(source_types),
        relationships: Arc::new(relationships),
        views: Arc::new(views),
    })
    .await
    .unwrap()
}

fn default_project() -> Project {
    Project {
        id: "shop".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([
            (
                "products-everything".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "inc-1".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-inc-1".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
            (
                "products-price".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "inc-p1".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-inc-p1".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
        ]),
    }
}

fn entity(kind: &str, id: &str) -> EntityRef {
    EntityRef {
        project_id: "shop".into(),
        entity_type: kind.into(),
        entity_id: id.into(),
    }
}

#[tokio::test]
async fn end_to_end_routing_shared_price_multi_role_store_and_direct_product() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));
    let observer = Arc::new(RecordingObserver::default());

    let mut deps =
        EntityManagerDeps::new(catalog.handle(), projects, sources.clone(), views.clone());
    deps.observer = observer.clone();
    deps.generations = Arc::new(SeqGenerationGenerator::new());
    let engine = EntityManager::new(deps);

    engine
        .ingest_changes(&[
            Change {
                entity: entity("Price", "price-1"),
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: entity("Store", "store-1"),
                changed_at: 15,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: entity("Product", "prod-1"),
                changed_at: 20,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    // Price routes to shared `variant-prices` for both views
    let price_state = sources
        .read(&entity("Price", "price-1"))
        .await
        .unwrap()
        .unwrap()
        .state;
    let vp = &price_state.impacts["variant-prices"];
    assert_eq!(vp.pending.len(), 2);
    assert_eq!(
        vp.pending[&ImpactContinuation {
            view_id: "products-everything".into(),
            view_dependency_id: "prices".into(),
        }],
        Bounds::at(10)
    );
    assert_eq!(
        vp.pending[&ImpactContinuation {
            view_id: "products-price".into(),
            view_dependency_id: "prices".into(),
        }],
        Bounds::at(10)
    );

    // Store routes to both distinct roles
    let store_state = sources
        .read(&entity("Store", "store-1"))
        .await
        .unwrap()
        .unwrap()
        .state;
    assert!(store_state.impacts.contains_key("product-selling-store"));
    assert!(
        store_state
            .impacts
            .contains_key("product-fulfillment-store")
    );

    // Product creates direct view refresh demand for both active views
    let prod_everything = views
        .read(&ViewEntityRef {
            project_id: "shop".into(),
            view_id: "products-everything".into(),
            instance_id: "main".into(),
            incarnation: "inc-1".into(),
            entity_id: "prod-1".into(),
        })
        .await
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(
        prod_everything.pending_demand().unwrap().eligible_at,
        22 // min(20 + 2, 20 + 30)
    );

    let prod_price = views
        .read(&ViewEntityRef {
            project_id: "shop".into(),
            view_id: "products-price".into(),
            instance_id: "main".into(),
            incarnation: "inc-p1".into(),
            entity_id: "prod-1".into(),
        })
        .await
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(
        prod_price.pending_demand().unwrap().eligible_at,
        25 // min(20 + 5, 20 + 20)
    );

    // Observer received 2 source updates and 2 view updates
    let src_updates = observer.take_sources();
    assert_eq!(src_updates.len(), 2);
    let view_updates = observer.take_views();
    assert_eq!(view_updates.len(), 2);
}

#[tokio::test]
async fn lifecycle_states_migration_dual_tracking_and_disabled_views() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;

    let project = Project {
        id: "shop".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([
            (
                "products-everything".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([
                        (
                            "main".into(),
                            ViewInstanceState::Migrating {
                                current: ripple_views::model::IncarnationState {
                                    incarnation: "inc-old".into(),
                                    phase: ripple_views::model::IncarnationPhase::Ready {
                                        destination: "dest-old".into(),
                                    },
                                },
                                target: ripple_views::model::IncarnationState {
                                    incarnation: "inc-new".into(),
                                    phase: ripple_views::model::IncarnationPhase::Refreshing {
                                        destination: "dest-new".into(),
                                    },
                                },
                            },
                        ),
                        (
                            "init".into(),
                            ViewInstanceState::Active {
                                current: ripple_views::model::IncarnationState {
                                    incarnation: "inc-init".into(),
                                    phase: ripple_views::model::IncarnationPhase::Initializing,
                                },
                            },
                        ),
                        ("off".into(), ViewInstanceState::Disabled),
                    ]),
                },
            ),
            (
                "products-price".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([("off".into(), ViewInstanceState::Disabled)]),
                },
            ),
        ]),
    };

    let engine = EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        Arc::new(InMemoryProjectStore::new([project])),
        sources.clone(),
        views.clone(),
    ));

    engine
        .ingest_change(&Change {
            entity: entity("Product", "prod-1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    for inc in ["inc-old", "inc-new"] {
        assert!(
            views
                .read(&ViewEntityRef {
                    project_id: "shop".into(),
                    view_id: "products-everything".into(),
                    instance_id: "main".into(),
                    incarnation: inc.into(),
                    entity_id: "prod-1".into(),
                })
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(
        views
            .read(&ViewEntityRef {
                project_id: "shop".into(),
                view_id: "products-everything".into(),
                instance_id: "init".into(),
                incarnation: "inc-init".into(),
                entity_id: "prod-1".into(),
            })
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn batch_coalescing_out_of_order_and_metadata_limits() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let observer = Arc::new(RecordingObserver::default());

    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        Arc::new(InMemoryProjectStore::new([default_project()])),
        sources.clone(),
        views,
    );
    deps.observer = observer.clone();
    deps.metadata_limits = MetadataLimits {
        max_entries_per_key: 2,
        max_total_entries: 2,
    };
    let engine = EntityManager::new(deps);

    engine
        .ingest_changes(&[
            Change {
                entity: entity("Price", "p1"),
                changed_at: 30,
                metadata: ChangeMetadata::from([("k".into(), json!("v30"))]),
            },
            Change {
                entity: entity("Price", "p1"),
                changed_at: 10,
                metadata: ChangeMetadata::from([("k".into(), json!("v10"))]),
            },
            Change {
                entity: entity("Price", "p1"),
                changed_at: 20,
                metadata: ChangeMetadata::from([("k".into(), json!("v20"))]),
            },
        ])
        .await
        .unwrap();

    let state = sources
        .read(&entity("Price", "p1"))
        .await
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(
        state.impacts["variant-prices"].pending[&ImpactContinuation {
            view_id: "products-everything".into(),
            view_dependency_id: "prices".into(),
        }],
        Bounds {
            earliest: 10,
            latest: 30
        }
    );
    assert_eq!(state.metadata.len(), 2);

    let updates = observer.take_sources();
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0].pending,
        Some(ViewPendingSchedule {
            eligible_at: 10,
            pending_since: 10,
        })
    );
    assert_eq!(
        updates[0].relationships,
        vec![RelationshipDemandUpdate {
            relationship_id: "variant-prices".into(),
            pending: Some(ViewPendingSchedule {
                eligible_at: 10,
                pending_since: 10,
            }),
        }]
    );
}

#[tokio::test]
async fn coverage_suppression_strict_inequality_and_noop_dedup() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let observer = Arc::new(RecordingObserver::default());

    let view_key = ViewEntityRef {
        project_id: "shop".into(),
        view_id: "products-everything".into(),
        instance_id: "main".into(),
        incarnation: "inc-1".into(),
        entity_id: "prod-1".into(),
    };

    // Pre-populate settled view with covered_through = 15
    views
        .write(&ConditionalWrite::Put {
            expected: None,
            state: ViewEntityState {
                entity: view_key.clone(),
                generation: "gen-0".into(),
                status: ViewStatus::Settled {
                    coverage: ViewCoverage {
                        covered_through: 15,
                    },
                    settled_at: WallTime(100),
                },
            },
        })
        .await
        .unwrap();

    let mut project = default_project();
    project.views.remove("products-price");
    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        Arc::new(InMemoryProjectStore::new([project])),
        sources,
        views.clone(),
    );
    deps.observer = observer.clone();
    let engine = EntityManager::new(deps);

    // t = 10 < 15 -> suppressed, zero writes, zero observer notifications
    engine
        .ingest_change(&Change {
            entity: entity("Product", "prod-1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    assert!(observer.take_views().is_empty());
    assert!(
        !views
            .read(&view_key)
            .await
            .unwrap()
            .unwrap()
            .state
            .has_pending()
    );

    // t = 15 -> NOT suppressed because coverage is strictly exclusive (15 > 15 is false)
    engine
        .ingest_change(&Change {
            entity: entity("Product", "prod-1"),
            changed_at: 15,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let views = observer.take_views();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].entity, view_key);
    assert_eq!(
        views[0].pending,
        Some(ViewPendingSchedule {
            eligible_at: 17,
            pending_since: 15,
        })
    );

    // Duplicate t = 15 -> no-op, zero observer notifications
    engine
        .ingest_change(&Change {
            entity: entity("Product", "prod-1"),
            changed_at: 15,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    assert!(observer.take_views().is_empty());
}

#[tokio::test]
async fn unknown_project_and_unrouted_type_are_ignored_cleanly() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let observer = Arc::new(RecordingObserver::default());

    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        Arc::new(InMemoryProjectStore::new([default_project()])),
        sources.clone(),
        views,
    );
    deps.observer = observer.clone();
    let engine = EntityManager::new(deps);

    engine
        .ingest_changes(&[
            Change {
                entity: EntityRef {
                    project_id: "missing-project".into(),
                    entity_type: "Price".into(),
                    entity_id: "p1".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: entity("Unrouted", "u1"),
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    assert!(observer.take_sources().is_empty());
    assert!(observer.take_views().is_empty());
    assert!(
        sources
            .read(&entity("Unrouted", "u1"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn project_view_errors_are_routed_to_diagnostic_observer_without_failing_caller() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let err_observer = Arc::new(RecordingProjectErrorObserver::default());

    let mut project = default_project();
    project.views.insert(
        "nonexistent-view".into(),
        ProjectViewConfig {
            instances: BTreeMap::from([(
                "main".into(),
                ViewInstanceState::Active {
                    current: ripple_views::model::IncarnationState {
                        incarnation: "inc-x".into(),
                        phase: ripple_views::model::IncarnationPhase::Ready {
                            destination: "dest-inc-x".into(),
                        },
                    },
                },
            )]),
        },
    );

    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        Arc::new(InMemoryProjectStore::new([project])),
        sources.clone(),
        views,
    );
    deps.diagnostics = err_observer.clone();
    let engine = EntityManager::new(deps);

    engine
        .ingest_change(&Change {
            entity: entity("Price", "p1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let reported = err_observer.take();
    assert_eq!(
        reported,
        vec![ProjectViewError::UnknownView {
            project_id: "shop".into(),
            view_id: "nonexistent-view".into(),
        }]
    );
    assert!(
        sources
            .read(&entity("Price", "p1"))
            .await
            .unwrap()
            .is_some()
    );
}

struct ConflictInjectingSourceStore {
    inner: Arc<dyn SourceEntityStore>,
    remaining_conflicts: AtomicUsize,
}

#[async_trait]
impl EntityStateStore<EntityRef, SourceEntityState> for ConflictInjectingSourceStore {
    async fn read(
        &self,
        key: &EntityRef,
    ) -> Result<Option<Versioned<SourceEntityState>>, StoreError> {
        self.inner.read(key).await
    }

    async fn read_many(
        &self,
        keys: &[EntityRef],
    ) -> Result<ReadManyOutcome<EntityRef, SourceEntityState>, StoreError> {
        self.inner.read_many(keys).await
    }

    async fn write(
        &self,
        request: &ConditionalWrite<EntityRef, SourceEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        self.inner.write(request).await
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<EntityRef, SourceEntityState>],
    ) -> Result<BulkWriteOutcome<EntityRef>, StoreError> {
        if self.remaining_conflicts.load(Ordering::Relaxed) > 0 {
            self.remaining_conflicts.fetch_sub(1, Ordering::Relaxed);
            let conflicts = requests
                .iter()
                .map(|r| match r {
                    ConditionalWrite::Put { state, .. } => state.entity.clone(),
                    ConditionalWrite::Delete { entity, .. } => entity.clone(),
                })
                .collect();
            return Ok(BulkWriteOutcome {
                successes: Vec::new(),
                conflicts,
                store_errors: Vec::new(),
            });
        }
        self.inner.write_many(requests).await
    }

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(EntityRef, ripple_views::store::StoreRevision)>, StoreError> {
        self.inner.scan_settled(cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&ripple_views::store::PendingEntry<EntityRef>>,
        limit: usize,
    ) -> Result<Vec<ripple_views::store::PendingEntry<EntityRef>>, StoreError> {
        self.inner.scan_pending(after, limit).await
    }
}

impl SourceEntityStore for ConflictInjectingSourceStore {}

#[tokio::test]
async fn cas_conflict_retries_and_exhaustion() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let base_sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    // 1 conflict -> succeeds on retry
    let conflict_once = Arc::new(ConflictInjectingSourceStore {
        inner: base_sources.clone(),
        remaining_conflicts: AtomicUsize::new(1),
    });
    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        conflict_once,
        views.clone(),
    );
    deps.max_cas_retries = 2;
    let engine = EntityManager::new(deps);

    engine
        .ingest_change(&Change {
            entity: entity("Price", "p1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    assert!(
        base_sources
            .read(&entity("Price", "p1"))
            .await
            .unwrap()
            .is_some()
    );

    // More conflicts than max_cas_retries -> returns Err(IngestError::SourceStore)
    let always_conflict = Arc::new(ConflictInjectingSourceStore {
        inner: base_sources,
        remaining_conflicts: AtomicUsize::new(10),
    });
    let mut deps2 = EntityManagerDeps::new(catalog.handle(), projects, always_conflict, views);
    deps2.max_cas_retries = 2;
    let engine2 = EntityManager::new(deps2);

    let err = engine2
        .ingest_change(&Change {
            entity: entity("Price", "p2"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, IngestError::SourceStore(_)));
}

struct FailingViewStore;

#[async_trait]
impl EntityStateStore<ViewEntityRef, ViewEntityState> for FailingViewStore {
    async fn read(
        &self,
        _key: &ViewEntityRef,
    ) -> Result<Option<Versioned<ViewEntityState>>, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }

    async fn read_many(
        &self,
        _keys: &[ViewEntityRef],
    ) -> Result<ReadManyOutcome<ViewEntityRef, ViewEntityState>, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }

    async fn write(
        &self,
        _request: &ConditionalWrite<ViewEntityRef, ViewEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }

    async fn write_many(
        &self,
        _requests: &[ConditionalWrite<ViewEntityRef, ViewEntityState>],
    ) -> Result<BulkWriteOutcome<ViewEntityRef>, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }

    async fn scan_settled(
        &self,
        _cutoff: WallTime,
        _limit: usize,
    ) -> Result<Vec<(ViewEntityRef, ripple_views::store::StoreRevision)>, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }

    async fn scan_pending(
        &self,
        _after: Option<&ripple_views::store::PendingEntry<ViewEntityRef>>,
        _limit: usize,
    ) -> Result<Vec<ripple_views::store::PendingEntry<ViewEntityRef>>, StoreError> {
        Err(StoreError::new("view store unavailable"))
    }
}

impl ViewEntityStore for FailingViewStore {}

#[tokio::test]
async fn partial_failure_notifies_confirmed_source_and_allows_idempotent_retry() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));
    let observer = Arc::new(RecordingObserver::default());

    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        Arc::new(FailingViewStore),
    );
    deps.observer = observer.clone();
    let failing_engine = EntityManager::new(deps);

    let batch = [
        Change {
            entity: entity("Price", "p1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        },
        Change {
            entity: entity("Product", "prod-1"),
            changed_at: 20,
            metadata: ChangeMetadata::new(),
        },
    ];

    let err = failing_engine.ingest_changes(&batch).await.unwrap_err();
    assert!(matches!(err, IngestError::ViewStore(_)));
    // Source write succeeded and notified observer
    assert_eq!(observer.take_sources().len(), 1);
    assert!(
        sources
            .read(&entity("Price", "p1"))
            .await
            .unwrap()
            .is_some()
    );

    // Retry against healthy view store: source is a no-op, view succeeds
    let mut healthy_deps =
        EntityManagerDeps::new(catalog.handle(), projects, sources, views.clone());
    healthy_deps.observer = observer.clone();
    let healthy_engine = EntityManager::new(healthy_deps);
    healthy_engine.ingest_changes(&batch).await.unwrap();

    assert!(observer.take_sources().is_empty());
    assert_eq!(observer.take_views().len(), 2);
}

struct CustomIngestor(AtomicUsize);

#[async_trait]
impl ChangeIngestor for CustomIngestor {
    async fn ingest_changes(&self, changes: &[Change]) -> Result<(), IngestError> {
        self.0.fetch_add(changes.len(), Ordering::Relaxed);
        Ok(())
    }
}

#[tokio::test]
async fn engine_builder_supports_custom_ingestor_override() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let custom = Arc::new(CustomIngestor(AtomicUsize::new(0)));
    let deps = EntityManagerDeps::new(catalog.handle(), projects, sources, views);
    let engine = EntityManager::builder(deps)
        .with_ingestor(custom.clone())
        .build();

    engine
        .ingest_change(&Change {
            entity: entity("Price", "p1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    assert_eq!(custom.0.load(Ordering::Relaxed), 1);
}
