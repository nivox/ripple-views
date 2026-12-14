use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore,
    },
    entities::{
        DemandObserver, EntityDiagnostic, EntityDiagnosticReporter, EntityManager,
        EntityManagerDeps, GcConfig, ResolutionCompletion, ResolutionSettleOutcome,
        ResolutionTargetPage, SourceDemandUpdate, ViewDemandUpdate, ViewRefreshCompletion,
        ViewRefreshSettleOutcome,
    },
    model::{
        Bounds, Change, ChangeMetadata, EntityRef, ImpactContinuation, Project, ProjectViewConfig,
        SourceEntityType, SourceRelationship, ViewDefinition, ViewDependencyBuilder, ViewEntityRef,
        ViewInstanceState, ViewStatus, WallClock, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{SourceEntityStore, ViewEntityStore},
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    fn new(initial: u64) -> Self {
        Self(Arc::new(AtomicU64::new(initial)))
    }

    fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl WallClock for ManualClock {
    fn now(&self) -> WallTime {
        WallTime(self.0.load(Ordering::SeqCst))
    }
}

#[derive(Clone, Default)]
struct RecordingObserver {
    sources: Arc<Mutex<Vec<SourceDemandUpdate>>>,
    views: Arc<Mutex<Vec<ViewDemandUpdate>>>,
}

impl RecordingObserver {
    fn take_sources(&self) -> Vec<SourceDemandUpdate> {
        std::mem::take(&mut *self.sources.lock().unwrap())
    }
}

impl DemandObserver for RecordingObserver {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]) {
        self.sources.lock().unwrap().extend_from_slice(updates);
    }

    fn on_views_updated(&self, updates: &[ViewDemandUpdate]) {
        self.views.lock().unwrap().extend_from_slice(updates);
    }
}

#[derive(Clone, Default)]
struct RecordingDiagnostics(Arc<Mutex<Vec<EntityDiagnostic>>>);

impl RecordingDiagnostics {
    fn take(&self) -> Vec<EntityDiagnostic> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl EntityDiagnosticReporter for RecordingDiagnostics {
    fn report(&self, diagnostics: &[EntityDiagnostic]) {
        self.0.lock().unwrap().extend_from_slice(diagnostics);
    }
}

struct TestHarness {
    engine: EntityManager,
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    projects: Arc<InMemoryProjectStore>,
    observer: RecordingObserver,
    diagnostics: RecordingDiagnostics,
    clock: ManualClock,
}

async fn build_harness(
    source_types: Vec<SourceEntityType>,
    relationships: Vec<SourceRelationship>,
    views: Vec<ViewDefinition>,
    projects: Vec<Project>,
) -> TestHarness {
    let db = SqliteEntityStore::memory().await.unwrap();
    let source_store: Arc<dyn SourceEntityStore> =
        Arc::new(db.source_builder().build().await.unwrap());
    let view_store: Arc<dyn ViewEntityStore> = Arc::new(db.view_builder().build().await.unwrap());

    let project_store = Arc::new(InMemoryProjectStore::new(projects));
    let catalog_stores = CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new(source_types)),
        relationships: Arc::new(InMemoryRelationshipStore::new(relationships)),
        views: Arc::new(InMemoryViewDefinitionStore::new(views)),
    };
    let manager = CatalogManager::new(catalog_stores).await.unwrap();
    let observer = RecordingObserver::default();
    let diagnostics = RecordingDiagnostics::default();
    let clock = ManualClock::new(1_000);

    let mut deps = EntityManagerDeps::new(
        manager.handle(),
        project_store.clone(),
        source_store.clone(),
        view_store.clone(),
    );
    deps.observer = Arc::new(observer.clone());
    deps.diagnostics = Arc::new(diagnostics.clone());
    deps.clock = Arc::new(clock.clone());

    TestHarness {
        engine: EntityManager::new(deps),
        sources: source_store,
        views: view_store,
        projects: project_store,
        observer,
        diagnostics,
        clock,
    }
}

fn active_project(id: &str, view_ids: &[&str]) -> Project {
    let mut views = BTreeMap::new();
    for view_id in view_ids {
        let mut instances = BTreeMap::new();
        instances.insert(
            Arc::from("main"),
            ViewInstanceState::Active {
                current: ripple_views::model::IncarnationState {
                    incarnation: Arc::from("inc-1"),
                    phase: ripple_views::model::IncarnationPhase::Ready {
                        destination: Arc::from("dest-inc-1"),
                    },
                },
            },
        );
        views.insert(Arc::from(*view_id), ProjectViewConfig { instances });
    }
    Project {
        id: Arc::from(id),
        status: ripple_views::model::ProjectStatus::Active,
        views,
    }
}

fn src_ref(project: &str, ty: &str, id: &str) -> EntityRef {
    EntityRef {
        project_id: Arc::from(project),
        entity_type: Arc::from(ty),
        entity_id: id.to_string(),
    }
}

fn view_ref(project: &str, view: &str, id: &str) -> ViewEntityRef {
    ViewEntityRef {
        project_id: Arc::from(project),
        view_id: Arc::from(view),
        instance_id: Arc::from("main"),
        incarnation: Arc::from("inc-1"),
        entity_id: id.to_string(),
    }
}

fn commerce_catalog() -> (
    Vec<SourceEntityType>,
    Vec<SourceRelationship>,
    Vec<ViewDefinition>,
) {
    let source_types = ["Price", "Variant", "Product", "Store"]
        .into_iter()
        .map(|id| SourceEntityType { id: Arc::from(id) })
        .collect();
    let relationships = vec![
        SourceRelationship {
            id: Arc::from("product-variants"),
            owner_type: Arc::from("Product"),
            related_type: Arc::from("Variant"),
            recursive: false,
        },
        SourceRelationship {
            id: Arc::from("variant-prices"),
            owner_type: Arc::from("Variant"),
            related_type: Arc::from("Price"),
            recursive: false,
        },
        SourceRelationship {
            id: Arc::from("product-selling-store"),
            owner_type: Arc::from("Product"),
            related_type: Arc::from("Store"),
            recursive: false,
        },
    ];
    let everything_deps = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .depends_on("Store", "selling-store", ["product-selling-store"])
        .unwrap()
        .build();
    let price_deps = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .build();

    let views = vec![
        ViewDefinition {
            id: Arc::from("products-everything"),
            root_entity_type: Arc::from("Product"),
            dependencies: everything_deps,
            stability_period: 2,
            max_latency: 30,
        },
        ViewDefinition {
            id: Arc::from("products-price"),
            root_entity_type: Arc::from("Product"),
            dependencies: price_deps,
            stability_period: 2,
            max_latency: 30,
        },
    ];
    (source_types, relationships, views)
}

#[tokio::test]
async fn price_variant_product_and_store_independent_bounds() {
    let (st, rels, views) = commerce_catalog();
    let h = build_harness(
        st,
        rels,
        views,
        vec![active_project(
            "shop",
            &["products-everything", "products-price"],
        )],
    )
    .await;

    let price_key = src_ref("shop", "Price", "p7");
    h.engine
        .ingest_change(&Change {
            entity: price_key.clone(),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let src_updates = h.observer.take_sources();
    assert_eq!(src_updates.len(), 1);
    assert_eq!(
        src_updates[0].pending,
        Some(ripple_views::entities::PendingSchedule {
            eligible_at: 10,
            pending_since: 10,
        })
    );

    let price_state = h.sources.read(&price_key).await.unwrap().unwrap().state;
    let vp_continuations = price_state.impacts["variant-prices"].pending.clone();
    assert_eq!(vp_continuations.len(), 2);

    // Price -> Variant
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: price_key.clone(),
            relationship_id: Arc::from("variant-prices"),
            continuations: vp_continuations.clone(),
            target_entity_ids: vec!["v3".into()],
        })
        .await
        .unwrap();

    // Settle Price with covered_through = 11 (> 10)
    let settle_res = h
        .engine
        .settle_resolution(&ResolutionCompletion {
            entity: price_key.clone(),
            captured_generation: price_state.generation,
            relationship_id: Arc::from("variant-prices"),
            continuations: vp_continuations.keys().cloned().collect(),
            covered_through: 11,
        })
        .await
        .unwrap();
    assert_eq!(settle_res, ResolutionSettleOutcome::Settled);

    // Variant -> Product
    let variant_key = src_ref("shop", "Variant", "v3");
    let variant_state = h.sources.read(&variant_key).await.unwrap().unwrap().state;
    let pv_continuations = variant_state.impacts["product-variants"].pending.clone();

    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: variant_key.clone(),
            relationship_id: Arc::from("product-variants"),
            continuations: pv_continuations.clone(),
            target_entity_ids: vec!["prod42".into()],
        })
        .await
        .unwrap();

    // Also ingest a Store change at T = 14 affecting only products-everything
    let store_key = src_ref("shop", "Store", "s1");
    h.engine
        .ingest_change(&Change {
            entity: store_key.clone(),
            changed_at: 14,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let store_state = h.sources.read(&store_key).await.unwrap().unwrap().state;
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: store_key,
            relationship_id: Arc::from("product-selling-store"),
            continuations: store_state.impacts["product-selling-store"].pending.clone(),
            target_entity_ids: vec!["prod42".into()],
        })
        .await
        .unwrap();

    let v_everything = h
        .views
        .read(&view_ref("shop", "products-everything", "prod42"))
        .await
        .unwrap()
        .unwrap()
        .state;
    let v_price = h
        .views
        .read(&view_ref("shop", "products-price", "prod42"))
        .await
        .unwrap()
        .unwrap()
        .state;

    assert_eq!(
        v_everything.pending_demand().unwrap().bounds,
        Bounds {
            earliest: 10,
            latest: 14
        }
    );
    assert_eq!(v_price.pending_demand().unwrap().bounds, Bounds::at(10));
}

#[tokio::test]
async fn coarse_timestamp_race_and_crash_retry_idempotency() {
    let (st, rels, views) = commerce_catalog();
    let h = build_harness(
        st,
        rels,
        views,
        vec![active_project("shop", &["products-price"])],
    )
    .await;

    let price_key = src_ref("shop", "Price", "p1");
    h.engine
        .ingest_change(&Change {
            entity: price_key.clone(),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let price_state = h.sources.read(&price_key).await.unwrap().unwrap().state;
    let conts = price_state.impacts["variant-prices"].pending.clone();
    let page = ResolutionTargetPage {
        source: price_key.clone(),
        relationship_id: Arc::from("variant-prices"),
        continuations: conts.clone(),
        target_entity_ids: vec!["v1".into()],
    };

    // Crash/retry idempotency: apply target page twice before settling source
    h.engine.apply_resolution_target_page(&page).await.unwrap();
    h.engine.apply_resolution_target_page(&page).await.unwrap();

    // Coarse-timestamp race: covered_through == 10 does NOT settle [10, 10]
    let partial = h
        .engine
        .settle_resolution(&ResolutionCompletion {
            entity: price_key.clone(),
            captured_generation: price_state.generation.clone(),
            relationship_id: Arc::from("variant-prices"),
            continuations: conts.keys().cloned().collect(),
            covered_through: 10,
        })
        .await
        .unwrap();
    assert_eq!(
        partial,
        ResolutionSettleOutcome::PartiallyCovered {
            remaining_pending_since: 10
        }
    );

    // covered_through == 11 settles [10, 10]
    let settled = h
        .engine
        .settle_resolution(&ResolutionCompletion {
            entity: price_key,
            captured_generation: price_state.generation,
            relationship_id: Arc::from("variant-prices"),
            continuations: conts.keys().cloned().collect(),
            covered_through: 11,
        })
        .await
        .unwrap();
    assert_eq!(settled, ResolutionSettleOutcome::Settled);
}

#[tokio::test]
async fn diamond_convergence_and_deletion_settlement() {
    let (st, rels, views) = commerce_catalog();
    let h = build_harness(
        st,
        rels,
        views,
        vec![active_project("shop", &["products-price"])],
    )
    .await;

    // Direct root Product change at T = 10
    let prod_src = src_ref("shop", "Product", "prod1");
    h.engine
        .ingest_change(&Change {
            entity: prod_src,
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let prod_view_key = view_ref("shop", "products-price", "prod1");
    let prod_view = h.views.read(&prod_view_key).await.unwrap().unwrap().state;

    // Materializer refreshes with covered_through = 12 (e.g. confirmed deletion or write)
    let res = h
        .engine
        .settle_view_refresh(&ViewRefreshCompletion {
            entity: prod_view_key.clone(),
            captured_generation: prod_view.generation.clone(),
            covered_through: 12,
        })
        .await
        .unwrap();
    assert_eq!(res, ViewRefreshSettleOutcome::Settled);

    // Slower 2-hop path arrives with [10, 10] -> suppressed by covered_through = 12
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: src_ref("shop", "Variant", "v1"),
            relationship_id: Arc::from("product-variants"),
            continuations: BTreeMap::from([(
                ImpactContinuation {
                    view_id: Arc::from("products-price"),
                    view_dependency_id: Arc::from("prices"),
                },
                Bounds::at(10),
            )]),
            target_entity_ids: vec!["prod1".into()],
        })
        .await
        .unwrap();

    let after_slow = h.views.read(&prod_view_key).await.unwrap().unwrap().state;
    assert!(matches!(after_slow.status, ViewStatus::Settled { .. }));

    // Newer change at T = 12 re-activates the view
    h.engine
        .ingest_change(&Change {
            entity: src_ref("shop", "Product", "prod1"),
            changed_at: 12,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let reactivated = h.views.read(&prod_view_key).await.unwrap().unwrap().state;
    assert!(reactivated.has_pending());
}

#[tokio::test]
async fn recursive_cycle_terminates_and_accepts_newer_change() {
    let source_types = vec![SourceEntityType {
        id: Arc::from("Category"),
    }];
    let relationships = vec![SourceRelationship {
        id: Arc::from("category-children"),
        owner_type: Arc::from("Category"),
        related_type: Arc::from("Category"),
        recursive: true,
    }];
    let deps = ViewDependencyBuilder::new("Category", &relationships)
        .unwrap()
        .depends_on("Category", "descendants", ["category-children"])
        .unwrap()
        .build();
    let views = vec![ViewDefinition {
        id: Arc::from("categories"),
        root_entity_type: Arc::from("Category"),
        dependencies: deps,
        stability_period: 1,
        max_latency: 10,
    }];

    let h = build_harness(
        source_types,
        relationships,
        views,
        vec![active_project("shop", &["categories"])],
    )
    .await;

    let cat_a = src_ref("shop", "Category", "A");
    let cat_b = src_ref("shop", "Category", "B");

    h.engine
        .ingest_change(&Change {
            entity: cat_a.clone(),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let a_state = h.sources.read(&cat_a).await.unwrap().unwrap().state;
    let a_conts = a_state.impacts["category-children"].pending.clone();

    // A -> B
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: cat_a.clone(),
            relationship_id: Arc::from("category-children"),
            continuations: a_conts.clone(),
            target_entity_ids: vec!["B".into()],
        })
        .await
        .unwrap();
    h.engine
        .settle_resolution(&ResolutionCompletion {
            entity: cat_a.clone(),
            captured_generation: a_state.generation,
            relationship_id: Arc::from("category-children"),
            continuations: a_conts.keys().cloned().collect(),
            covered_through: 11,
        })
        .await
        .unwrap();

    // B -> A (cycle back-edge at T = 10)
    let b_state = h.sources.read(&cat_b).await.unwrap().unwrap().state;
    let b_conts = b_state.impacts["category-children"].pending.clone();
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: cat_b,
            relationship_id: Arc::from("category-children"),
            continuations: b_conts,
            target_entity_ids: vec!["A".into()],
        })
        .await
        .unwrap();

    // A remains settled (cycle terminated!)
    let a_after_cycle = h.sources.read(&cat_a).await.unwrap().unwrap().state;
    assert!(!a_after_cycle.has_pending());

    // Newer change at T = 12 still propagates
    h.engine
        .ingest_change(&Change {
            entity: cat_a.clone(),
            changed_at: 12,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let a_newer = h.sources.read(&cat_a).await.unwrap().unwrap().state;
    assert_eq!(a_newer.pending_since(), Some(12));
}

#[tokio::test]
async fn generation_fencing_and_gc_ttl_eviction() {
    let (st, rels, views) = commerce_catalog();
    let h = build_harness(
        st,
        rels,
        views,
        vec![active_project("shop", &["products-price"])],
    )
    .await;

    let prod_view_key = view_ref("shop", "products-price", "prod1");
    h.engine
        .ingest_change(&Change {
            entity: src_ref("shop", "Product", "prod1"),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let v1 = h.views.read(&prod_view_key).await.unwrap().unwrap().state;
    h.clock.set(5_000);
    h.engine
        .settle_view_refresh(&ViewRefreshCompletion {
            entity: prod_view_key.clone(),
            captured_generation: v1.generation.clone(),
            covered_through: 11,
        })
        .await
        .unwrap();

    // Not expired at cutoff 4_000
    let not_expired = h
        .engine
        .sweep_settled_views(WallTime(4_000), 100)
        .await
        .unwrap();
    assert_eq!(not_expired.evicted, 0);

    // Expired at cutoff 5_000
    let expired = h
        .engine
        .sweep_settled_views(WallTime(5_000), 100)
        .await
        .unwrap();
    assert_eq!(expired.evicted, 1);
    assert!(h.views.read(&prod_view_key).await.unwrap().is_none());

    // Recreate record (gets new generation)
    h.engine
        .ingest_change(&Change {
            entity: src_ref("shop", "Product", "prod1"),
            changed_at: 20,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    // Stale completion with old generation is rejected
    let stale = h
        .engine
        .settle_view_refresh(&ViewRefreshCompletion {
            entity: prod_view_key.clone(),
            captured_generation: v1.generation,
            covered_through: 21,
        })
        .await
        .unwrap();
    assert_eq!(stale, ViewRefreshSettleOutcome::StaleGeneration);
    assert!(
        h.views
            .read(&prod_view_key)
            .await
            .unwrap()
            .unwrap()
            .state
            .has_pending()
    );
}

#[tokio::test]
async fn diagnostics_reactive_gc_candidates_and_background_loop() {
    let (st, rels, views) = commerce_catalog();
    let h = build_harness(
        st,
        rels,
        views,
        vec![active_project("shop", &["products-price"])],
    )
    .await;

    // 1. Unknown relationship in apply_resolution_targets -> diagnostic + GC candidate
    let unknown_rel_src = src_ref("shop", "Price", "p-unknown");
    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: unknown_rel_src.clone(),
            relationship_id: Arc::from("non-existent-rel"),
            continuations: BTreeMap::new(),
            target_entity_ids: vec!["x".into()],
        })
        .await
        .unwrap();

    let diags = h.diagnostics.take();
    assert!(matches!(
        diags.as_slice(),
        [EntityDiagnostic::UnknownRelationshipInResolution { .. }]
    ));

    // 2. Unknown view in settle_view_refreshes -> RetiredView + diagnostic + GC candidate
    let retired_view_key = view_ref("shop", "retired-view", "e1");
    let res = h
        .engine
        .settle_view_refresh(&ViewRefreshCompletion {
            entity: retired_view_key,
            captured_generation: "g1".into(),
            covered_through: 10,
        })
        .await
        .unwrap();
    assert_eq!(res, ViewRefreshSettleOutcome::RetiredView);
    let diags = h.diagnostics.take();
    assert!(matches!(
        diags.as_slice(),
        [EntityDiagnostic::UnknownViewInRefreshSettlement { .. }]
    ));

    // 3. Disabled view in Project: ingest while active, then disable, then resolve -> GC cleans up
    let price_key = src_ref("shop", "Price", "p-disabled");
    h.engine
        .ingest_change(&Change {
            entity: price_key.clone(),
            changed_at: 10,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();
    let price_state = h.sources.read(&price_key).await.unwrap().unwrap().state;

    // Disable the view in ProjectStore
    let mut disabled_views = BTreeMap::new();
    disabled_views.insert(
        Arc::from("products-price"),
        ProjectViewConfig {
            instances: BTreeMap::from([(Arc::from("main"), ViewInstanceState::Disabled)]),
        },
    );
    h.projects.upsert(Project {
        id: Arc::from("shop"),
        status: ripple_views::model::ProjectStatus::Active,
        views: disabled_views,
    });

    h.engine
        .apply_resolution_target_page(&ResolutionTargetPage {
            source: price_key.clone(),
            relationship_id: Arc::from("variant-prices"),
            continuations: price_state.impacts["variant-prices"].pending.clone(),
            target_entity_ids: vec!["v1".into()],
        })
        .await
        .unwrap();

    // Drain candidates via prune_candidates: p-disabled should be evicted
    let (src_rep, _) = h.engine.prune_candidates(100).await.unwrap();
    assert_eq!(src_rep.evicted, 1);
    assert!(h.sources.read(&price_key).await.unwrap().is_none());

    // 4. Background GC loop starts and shuts down cleanly
    let gc_handle = h.engine.start_gc(GcConfig {
        retention_ttl: Duration::from_secs(60),
        interval: Duration::from_millis(50),
        batch_limit: 50,
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    gc_handle.shutdown().await;
}
