use async_trait::async_trait;
use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore,
    },
    entities::{EntityManager, EntityManagerDeps, ResolutionTargetPage},
    model::{
        Bounds, Change, ChangeMetadata, EntityRef, ManualSourceClock, ManualWallClock, Metadata,
        Project, ProjectViewConfig, SourceEntityState, SourceEntityType, SourceRelationship,
        TimestampUnit, ViewDefinition, ViewDependencyBuilder, ViewEntityRef, ViewEntityState,
        ViewInstanceState, ViewStatus, WallTime,
    },
    sqlite::{SqliteEntityStore, SqliteSourceEntityStore, SqliteViewEntityStore},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
    tasks::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, CircuitBreakerConfig,
        DemandTaskCoordinator, DemandTaskCoordinatorDeps, DemandTaskCoordinatorError,
        InMemoryLifecycleConfig, InMemoryLifecycleTaskCoordinator, LeaseFailure,
        LifecycleCapabilities, LifecycleError, LifecycleTask, LifecycleTaskCoordinator,
        LifecycleTaskLease, RefreshCapabilities, ResolutionCapabilities, RetryPolicy, SubmitPolicy,
    },
};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct CountingSourceStore {
    inner: SqliteSourceEntityStore,
    scan_pending_calls: AtomicUsize,
}

#[async_trait]
impl EntityStateStore<EntityRef, SourceEntityState> for CountingSourceStore {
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
        self.inner.write_many(requests).await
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
        self.scan_pending_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.scan_pending(after, limit).await
    }
}

impl SourceEntityStore for CountingSourceStore {}

struct CountingViewStore {
    inner: SqliteViewEntityStore,
    scan_pending_calls: AtomicUsize,
}

#[async_trait]
impl EntityStateStore<ViewEntityRef, ViewEntityState> for CountingViewStore {
    async fn read(
        &self,
        key: &ViewEntityRef,
    ) -> Result<Option<Versioned<ViewEntityState>>, StoreError> {
        self.inner.read(key).await
    }

    async fn read_many(
        &self,
        keys: &[ViewEntityRef],
    ) -> Result<ReadManyOutcome<ViewEntityRef, ViewEntityState>, StoreError> {
        self.inner.read_many(keys).await
    }

    async fn write(
        &self,
        request: &ConditionalWrite<ViewEntityRef, ViewEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        self.inner.write(request).await
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<ViewEntityRef, ViewEntityState>],
    ) -> Result<BulkWriteOutcome<ViewEntityRef>, StoreError> {
        self.inner.write_many(requests).await
    }

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(ViewEntityRef, StoreRevision)>, StoreError> {
        self.inner.scan_settled(cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<ViewEntityRef>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        self.scan_pending_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.scan_pending(after, limit).await
    }
}

impl ViewEntityStore for CountingViewStore {}

async fn setup_catalog() -> CatalogManager {
    let source_types = Arc::new(InMemorySourceTypeStore::new([
        SourceEntityType { id: "Price".into() },
        SourceEntityType {
            id: "Variant".into(),
        },
        SourceEntityType {
            id: "Product".into(),
        },
        SourceEntityType { id: "Store".into() },
    ]));
    let relationships = vec![
        SourceRelationship {
            id: "variant-prices".into(),
            owner_type: "Variant".into(),
            related_type: "Price".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "product-variants".into(),
            owner_type: "Product".into(),
            related_type: "Variant".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "store-a".into(),
            owner_type: "Product".into(),
            related_type: "Store".into(),
            recursive: false,
        },
        SourceRelationship {
            id: "store-b".into(),
            owner_type: "Product".into(),
            related_type: "Store".into(),
            recursive: false,
        },
    ];
    let rel_store = Arc::new(InMemoryRelationshipStore::new(relationships.clone()));

    let prod_deps = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "by-price", ["variant-prices", "product-variants"])
        .unwrap()
        .depends_on("Store", "by-store-a", ["store-a"])
        .unwrap()
        .depends_on("Store", "by-store-b", ["store-b"])
        .unwrap()
        .build();

    let views = Arc::new(InMemoryViewDefinitionStore::new([
        ViewDefinition {
            id: "ProductView".into(),
            root_entity_type: "Product".into(),
            stability_period: 5,
            max_latency: 20,
            dependencies: prod_deps,
        },
        ViewDefinition {
            id: "SecondaryView".into(),
            root_entity_type: "Variant".into(),
            stability_period: 0,
            max_latency: 0,
            dependencies: Vec::new(),
        },
    ]));

    let stores = CatalogStores {
        source_types,
        relationships: rel_store,
        views,
    };
    CatalogManager::new(stores).await.unwrap()
}

fn default_project() -> Project {
    Project {
        id: "p1".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([
            (
                "ProductView".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "inc1".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-inc1".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
            (
                "SecondaryView".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "inc1".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-inc1".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
        ]),
    }
}

fn source_entity(entity_type: &str, id: &str) -> EntityRef {
    EntityRef {
        project_id: "p1".into(),
        entity_type: entity_type.into(),
        entity_id: id.into(),
    }
}

#[tokio::test]
async fn steady_state_executes_zero_sqlite_scans() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let raw_sources = db.source_builder().build().await.unwrap();
    let raw_views = db.view_builder().build().await.unwrap();
    let sources = Arc::new(CountingSourceStore {
        inner: raw_sources,
        scan_pending_calls: AtomicUsize::new(0),
    });
    let views = Arc::new(CountingViewStore {
        inner: raw_views,
        scan_pending_calls: AtomicUsize::new(0),
    });
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));

    let config = BoundedHorizonConfig {
        periodic_reconcile_interval: None,
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps = DemandTaskCoordinatorDeps::new(
        engine.clone(),
        catalog.handle(),
        projects,
        sources.clone(),
        views.clone(),
    )
    .with_source_clock(clock.clone());

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    // Reset scan counters after startup population
    sources.scan_pending_calls.store(0, Ordering::Relaxed);
    views.scan_pending_calls.store(0, Ordering::Relaxed);

    // Ingest Price -> Variant -> Product
    engine
        .ingest_change(&Change {
            entity: source_entity("Price", "pr1"),
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let lease1 = coordinator
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    assert_eq!(lease1.relationship_id.as_ref(), "variant-prices");
    assert_eq!(lease1.items.len(), 1);
    lease1
        .apply_targets(&[ResolutionTargetPage {
            source: lease1.items[0].entity.clone(),
            relationship_id: lease1.relationship_id.clone(),
            continuations: lease1.items[0].continuations.clone(),
            target_entity_ids: vec!["v1".into()],
        }])
        .await
        .unwrap();
    lease1
        .complete(&[(source_entity("Price", "pr1"), 101)])
        .await
        .unwrap();

    let lease2 = coordinator
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    assert_eq!(lease2.relationship_id.as_ref(), "product-variants");
    lease2
        .apply_targets(&[ResolutionTargetPage {
            source: lease2.items[0].entity.clone(),
            relationship_id: lease2.relationship_id.clone(),
            continuations: lease2.items[0].continuations.clone(),
            target_entity_ids: vec!["prod1".into()],
        }])
        .await
        .unwrap();
    lease2
        .complete(&[(source_entity("Variant", "v1"), 101)])
        .await
        .unwrap();

    // Advance clock past stability_period (100 + 5 = 105)
    clock.set(105);
    coordinator.notify_clock_advanced();

    let refresh_lease = coordinator
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    assert_eq!(refresh_lease.view_id.as_ref(), "ProductView");
    assert_eq!(refresh_lease.items.len(), 1);
    let view_key = refresh_lease.items[0].entity.clone();
    refresh_lease.complete(&[(view_key, 101)]).await.unwrap();

    assert_eq!(sources.scan_pending_calls.load(Ordering::Relaxed), 0);
    assert_eq!(views.scan_pending_calls.load(Ordering::Relaxed), 0);

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn overload_preemption_head_to_fill_past_in_flight_and_ties() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let max_ready = 10;
    let total = 100usize;
    let timing = ripple_views::model::RefreshTiming {
        stability_period: 0,
        max_latency: 0,
    };
    let mut initial_views = Vec::with_capacity(total);
    for i in 0..total {
        let ts = 100 + (i / 15) as u64 * 10;
        initial_views.push(ConditionalWrite::Put {
            expected: None,
            state: ViewEntityState {
                entity: ViewEntityRef {
                    project_id: "p1".into(),
                    view_id: "ProductView".into(),
                    instance_id: "main".into(),
                    incarnation: "inc1".into(),
                    entity_id: format!("e-{i:03}"),
                },
                generation: "g1".into(),
                status: ViewStatus::Pending {
                    demand: ripple_views::model::RefreshDemand::new(
                        Bounds::at(ts),
                        Metadata::new(),
                        &timing,
                    ),
                    coverage: None,
                },
            },
        });
    }
    views.write_many(&initial_views).await.unwrap();

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        max_ready_views: max_ready,
        view_low_watermark: 3,
        refill_page_size: 7,
        periodic_reconcile_interval: None,
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(10_000, TimestampUnit::Millis));
    let tdeps = DemandTaskCoordinatorDeps::new(
        engine.clone(),
        catalog.handle(),
        projects,
        sources,
        views.clone(),
    )
    .with_source_clock(clock);

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    // Out-of-order older write (ts = 50 < H) must preempt newest Ready entry
    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "urgent-50"),
            changed_at: 50,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let held = coordinator
        .acquire_refresh(RefreshCapabilities {
            max_batch_size: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(held.items[0].entity.entity_id, "urgent-50");

    let mut seen: HashSet<String> = HashSet::new();
    let mut observed_ts: Vec<u64> = Vec::new();
    for item in &held.items {
        seen.insert(item.entity.entity_id.clone());
        observed_ts.push(item.demand.bounds.earliest);
    }

    while seen.len() < total + 1 {
        let lease = coordinator
            .acquire_refresh(RefreshCapabilities {
                max_batch_size: 4,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut completions = Vec::with_capacity(lease.items.len());
        for item in &lease.items {
            assert!(
                seen.insert(item.entity.entity_id.clone()),
                "duplicate dispatch for {}",
                item.entity.entity_id
            );
            observed_ts.push(item.demand.bounds.earliest);
            completions.push((item.entity.clone(), 10_001));
        }
        lease.complete(&completions).await.unwrap();
    }

    let held_completions: Vec<_> = held
        .items
        .iter()
        .map(|i| (i.entity.clone(), 10_001))
        .collect();
    held.complete(&held_completions).await.unwrap();

    assert_eq!(seen.len(), total + 1);
    assert!(observed_ts.windows(2).all(|w| w[0] <= w[1]));

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn observer_channel_full_triggers_needs_rescan_recovery() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        observer_channel_capacity: 1,
        periodic_reconcile_interval: None,
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(1000, TimestampUnit::Millis));
    let tdeps =
        DemandTaskCoordinatorDeps::new(engine.clone(), catalog.handle(), projects, sources, views)
            .with_source_clock(clock);

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    for i in 0..20 {
        engine
            .ingest_change(&Change {
                entity: source_entity("Product", &format!("burst-{i}")),
                changed_at: 100 + i as u64,
                metadata: ChangeMetadata::new(),
            })
            .await
            .unwrap();
    }

    let mut seen = HashSet::new();
    while seen.len() < 20 {
        let lease = coordinator
            .acquire_refresh(RefreshCapabilities {
                max_batch_size: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        let completions: Vec<_> = lease
            .items
            .iter()
            .map(|i| {
                seen.insert(i.entity.entity_id.clone());
                (i.entity.clone(), 1000)
            })
            .collect();
        lease.complete(&completions).await.unwrap();
    }
    assert_eq!(seen.len(), 20);

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn failure_state_cas_per_relationship_isolation_and_circuit_breaker() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let raw_sources = db.source_builder().build().await.unwrap();
    let sources = Arc::new(raw_sources.clone());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        periodic_reconcile_interval: None,
        retry_policy: RetryPolicy {
            base_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(500),
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 2,
            base_backoff: Duration::from_millis(40),
            max_backoff: Duration::from_millis(200),
        },
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps = DemandTaskCoordinatorDeps::new(
        engine.clone(),
        catalog.handle(),
        projects,
        sources.clone(),
        views,
    )
    .with_source_clock(clock.clone());

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    engine
        .ingest_change(&Change {
            entity: source_entity("Store", "st1"),
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    // Fail store-a (retry_after = 150)
    let l1 = coordinator
        .acquire_resolution(ResolutionCapabilities {
            relationship_ids: Some(HashSet::from(["store-a".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(l1.relationship_id.as_ref(), "store-a");
    l1.fail(&[LeaseFailure {
        entity: source_entity("Store", "st1"),
        last_error: Some("store-a timeout".into()),
    }])
    .await
    .unwrap();

    // Partial failure index sees st1
    let failed = raw_sources.scan_failed(Some("p1"), 10).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].key.entity_id, "st1");

    // Healthy store-b on the SAME entity is NOT blocked by store-a's FailureState
    let l2 = coordinator
        .acquire_resolution(ResolutionCapabilities {
            relationship_ids: Some(HashSet::from(["store-b".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(l2.relationship_id.as_ref(), "store-b");
    l2.complete(&[(source_entity("Store", "st1"), 101)])
        .await
        .unwrap();

    // Advance clock past retry_after (150) and fail twice consecutively to trip circuit breaker (threshold=2)
    clock.set(160);
    coordinator.notify_clock_advanced();

    let l3 = coordinator
        .acquire_resolution(ResolutionCapabilities {
            relationship_ids: Some(HashSet::from(["store-a".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    l3.fail(&[LeaseFailure {
        entity: source_entity("Store", "st1"),
        last_error: Some("store-a timeout 2".into()),
    }])
    .await
    .unwrap();

    clock.set(300);
    coordinator.notify_clock_advanced();
    let l3b = coordinator
        .acquire_resolution(ResolutionCapabilities {
            relationship_ids: Some(HashSet::from(["store-a".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    l3b.fail(&[LeaseFailure {
        entity: source_entity("Store", "st1"),
        last_error: Some("store-a timeout 3".into()),
    }])
    .await
    .unwrap();

    // Circuit breaker is now open for 40ms, then recovers and succeeds
    clock.set(600);
    coordinator.notify_clock_advanced();
    let l4 = tokio::time::timeout(
        Duration::from_secs(2),
        coordinator.acquire_resolution(ResolutionCapabilities {
            relationship_ids: Some(HashSet::from(["store-a".into()])),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    l4.complete(&[(source_entity("Store", "st1"), 601)])
        .await
        .unwrap();

    assert!(
        raw_sources
            .scan_failed(Some("p1"), 10)
            .await
            .unwrap()
            .is_empty()
    );

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn capabilities_and_lease_drop_cleanup() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        periodic_reconcile_interval: None,
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps =
        DemandTaskCoordinatorDeps::new(engine.clone(), catalog.handle(), projects, sources, views)
            .with_source_clock(clock);

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    engine
        .ingest_changes(&[
            Change {
                entity: source_entity("Product", "p-1"),
                changed_at: 100,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: source_entity("Variant", "v-1"),
                changed_at: 100,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    let sec_lease = coordinator
        .acquire_refresh(RefreshCapabilities {
            view_ids: Some(HashSet::from(["SecondaryView".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(sec_lease.view_id.as_ref(), "SecondaryView");

    drop(sec_lease);

    let reacquired = coordinator
        .acquire_refresh(RefreshCapabilities {
            view_ids: Some(HashSet::from(["SecondaryView".into()])),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(reacquired.items[0].entity.entity_id, "v-1");
    let view_key = reacquired.items[0].entity.clone();
    reacquired.complete(&[(view_key, 101)]).await.unwrap();

    coordinator.shutdown().await.unwrap();
}

#[test]
fn pending_index_mutated_during_refill_prevents_resurrection() {
    use ripple_views::{
        entities::PendingSchedule,
        tasks::{PendingIndex, SortKey},
    };

    let mut index: PendingIndex<u64, u64> = PendingIndex::new(10, 2);
    assert!(index.begin_refill());
    let r1 = StoreRevision::new(vec![1]);
    let r2 = StoreRevision::new(vec![2]);
    index.apply_update(1, 1, r1, None, &[]);
    index.apply_update(
        2,
        1,
        r2,
        Some(PendingSchedule {
            eligible_at: 50,
            pending_since: 50,
        }),
        &[],
    );

    let cont = index.merge_refill_page(
        vec![
            (
                1,
                1,
                SortKey {
                    eligible_at: 10,
                    pending_since: 10,
                },
            ),
            (
                2,
                1,
                SortKey {
                    eligible_at: 10,
                    pending_since: 10,
                },
            ),
            (
                3,
                1,
                SortKey {
                    eligible_at: 20,
                    pending_since: 20,
                },
            ),
        ],
        10,
    );
    assert!(!cont);
    assert!(!index.finish_refill());
    assert_eq!(index.ready_len(), 2);
    let (_, popped) = index
        .pop_compatible_batch(100, 10, |_| true, |_| true)
        .unwrap();
    assert_eq!(popped, vec![3, 2]);
}

#[test]
fn pending_index_in_flight_dirty_schedule_requeues_concurrent_demand() {
    use ripple_views::{
        entities::PendingSchedule,
        tasks::{PendingIndex, SortKey},
    };

    let mut index: PendingIndex<u64, u64> = PendingIndex::new(10, 2);
    index.apply_update(
        1,
        1,
        StoreRevision::new(vec![1]),
        Some(PendingSchedule {
            eligible_at: 100,
            pending_since: 100,
        }),
        &[],
    );
    let (_, popped) = index
        .pop_compatible_batch(100, 10, |_| true, |_| true)
        .unwrap();
    assert_eq!(popped, vec![1]);
    assert_eq!(index.in_flight_len(), 1);

    index.apply_update(
        1,
        1,
        StoreRevision::new(vec![2]),
        Some(PendingSchedule {
            eligible_at: 200,
            pending_since: 200,
        }),
        &[],
    );

    index.release_in_flight(&1, None);
    assert_eq!(index.ready_len(), 1);
    assert_eq!(index.in_flight_len(), 0);
    assert_eq!(index.next_eligible_at(|_| true), Some(200));
    let (_, repopped) = index
        .pop_compatible_batch(200, 10, |_| true, |_| true)
        .unwrap();
    assert_eq!(repopped, vec![1]);

    index.apply_update(1, 1, StoreRevision::new(vec![3]), None, &[]);
    index.release_in_flight(
        &1,
        Some((
            1,
            SortKey {
                eligible_at: 200,
                pending_since: 200,
            },
            None,
        )),
    );
    assert_eq!(index.ready_len(), 0);
    assert_eq!(index.in_flight_len(), 0);
}

#[tokio::test]
async fn concurrent_ingest_while_in_flight_is_not_stranded_without_reconcile() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        periodic_reconcile_interval: None,
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(110, TimestampUnit::Millis));
    let tdeps =
        DemandTaskCoordinatorDeps::new(engine.clone(), catalog.handle(), projects, sources, views)
            .with_source_clock(clock.clone());

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "p-race"),
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    let lease1 = coordinator
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    assert_eq!(lease1.items.len(), 1);
    let view_key = lease1.items[0].entity.clone();

    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "p-race"),
            changed_at: 120,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    lease1.complete(&[(view_key.clone(), 101)]).await.unwrap();

    clock.set(130);
    coordinator.notify_clock_advanced();
    let lease2 = tokio::time::timeout(
        Duration::from_secs(2),
        coordinator.acquire_refresh(RefreshCapabilities::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(lease2.items[0].entity, view_key);
    assert_eq!(lease2.items[0].demand.bounds.latest, 120);
    lease2.complete(&[(view_key, 121)]).await.unwrap();

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn abandoned_lease_does_not_reset_circuit_breaker() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let config = BoundedHorizonConfig {
        periodic_reconcile_interval: None,
        retry_policy: RetryPolicy {
            base_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 2,
            base_backoff: Duration::from_millis(150),
            max_backoff: Duration::from_millis(300),
        },
        ..Default::default()
    };
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps =
        DemandTaskCoordinatorDeps::new(engine.clone(), catalog.handle(), projects, sources, views)
            .with_source_clock(clock.clone());

    let coordinator = BoundedHorizonCoordinator::start(tdeps, config)
        .await
        .unwrap();

    engine
        .ingest_changes(&[
            Change {
                entity: source_entity("Price", "pr-ab"),
                changed_at: 100,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: source_entity("Product", "prod-ab"),
                changed_at: 100,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    // 1st failure (threshold = 2) on resolution
    let res1 = coordinator
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    res1.fail(&[LeaseFailure {
        entity: source_entity("Price", "pr-ab"),
        last_error: Some("err1".into()),
    }])
    .await
    .unwrap();

    clock.set(200);
    coordinator.notify_clock_advanced();

    // Acquire and drop (abandon) resolution lease -> must NOT reset circuit breaker
    let res_drop = coordinator
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    drop(res_drop);

    // 2nd failure -> must trip circuit breaker (open for 150ms)
    let res2 = coordinator
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    res2.fail(&[LeaseFailure {
        entity: source_entity("Price", "pr-ab"),
        last_error: Some("err2".into()),
    }])
    .await
    .unwrap();

    clock.set(400);
    coordinator.notify_clock_advanced();

    // Immediate acquire should remain parked while breaker is open
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            coordinator.acquire_resolution(ResolutionCapabilities::default()),
        )
        .await
        .is_err()
    );

    // Also verify abandoned refresh increments abandoned_refreshes
    let ref_drop = coordinator
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    drop(ref_drop);

    let ref_ok = coordinator
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    let vk = ref_ok.items[0].entity.clone();
    ref_ok.complete(&[(vk, 101)]).await.unwrap();

    let stats = coordinator.stats().await.unwrap();
    assert_eq!(stats.abandoned_resolutions, 1);
    assert_eq!(stats.failed_resolutions, 2);
    assert_eq!(stats.abandoned_refreshes, 1);
    assert_eq!(stats.completed_refreshes, 1);

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn demand_task_coordinator_trait_object_and_stats() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps =
        DemandTaskCoordinatorDeps::new(engine.clone(), catalog.handle(), projects, sources, views)
            .with_source_clock(clock.clone());

    let coordinator: Arc<dyn DemandTaskCoordinator> = Arc::new(
        BoundedHorizonCoordinator::start(
            tdeps,
            BoundedHorizonConfig {
                periodic_reconcile_interval: None,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );

    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "p-trait"),
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    clock.set(110);
    coordinator.notify_clock_advanced();

    let lease = coordinator
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    let mid_stats = coordinator.stats().await.unwrap();
    assert_eq!(mid_stats.in_flight_refreshes, 1);
    let vk = lease.items[0].entity.clone();
    lease.complete(&[(vk, 111)]).await.unwrap();

    let end_stats = coordinator.stats().await.unwrap();
    assert_eq!(end_stats.in_flight_refreshes, 0);
    assert_eq!(end_stats.completed_refreshes, 1);

    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn in_memory_lifecycle_coordinator_protocol() {
    let clock = Arc::new(ManualWallClock::new(WallTime(100)));
    let cfg = InMemoryLifecycleConfig {
        lease_ttl: Duration::from_secs(60),
        retry_policy: RetryPolicy {
            base_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(500),
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 2,
            base_backoff: Duration::from_millis(80),
            max_backoff: Duration::from_millis(200),
        },
    };
    let lc: Arc<dyn LifecycleTaskCoordinator> =
        Arc::new(InMemoryLifecycleTaskCoordinator::new(clock.clone(), cfg));

    let backfill = LifecycleTask::BackfillViewIncarnation {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: "inc2".into(),
        destination: "dest-inc2".into(),
    };
    let reclaim = LifecycleTask::ReclaimViewIncarnation {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: "inc1".into(),
        destination: "dest-inc1".into(),
    };

    // Deduplicate identical submissions
    lc.submit(backfill.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    lc.submit(backfill.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    lc.submit(reclaim.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();

    // Capability filtering: reclaim-only worker gets reclaim first
    let reclaim_lease = LifecycleTaskLease::acquire(
        lc.clone(),
        "w-reclaim".into(),
        LifecycleCapabilities::External {
            project_ids: None,
            view_ids: None,
            allow_initialize: false,
            allow_backfill: false,
            allow_reclaim: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(reclaim_lease.task(), &reclaim);
    reclaim_lease.complete(None).await.unwrap();

    // Fail backfill once (retry_after = 150)
    let bf1 =
        LifecycleTaskLease::acquire(lc.clone(), "w1".into(), LifecycleCapabilities::default())
            .await
            .unwrap();
    assert_eq!(bf1.task(), &backfill);
    assert_eq!(bf1.consecutive_failures(), 0);
    bf1.fail(Some("transient error".into()), None)
        .await
        .unwrap();

    clock.set(WallTime(160));
    lc.notify_clock_advanced();

    // Abandon (drop) must preserve breaker state and requeue
    let bf_drop =
        LifecycleTaskLease::acquire(lc.clone(), "w2".into(), LifecycleCapabilities::default())
            .await
            .unwrap();
    assert_eq!(bf_drop.consecutive_failures(), 1);
    drop(bf_drop);
    tokio::task::yield_now().await;

    // 2nd failure trips circuit breaker (threshold=2)
    let bf2 =
        LifecycleTaskLease::acquire(lc.clone(), "w3".into(), LifecycleCapabilities::default())
            .await
            .unwrap();
    bf2.fail(Some("second error".into()), None).await.unwrap();

    clock.set(WallTime(500));
    lc.notify_clock_advanced();

    // Wait for breaker recovery, then complete
    let bf3 = tokio::time::timeout(
        Duration::from_secs(2),
        LifecycleTaskLease::acquire(lc.clone(), "w4".into(), LifecycleCapabilities::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(bf3.consecutive_failures(), 2);
    bf3.complete(None).await.unwrap();

    let stats = lc.stats().await.unwrap();
    assert_eq!(stats.in_flight_tasks, 0);
    assert_eq!(stats.completed_tasks, 2);
    assert_eq!(stats.failed_tasks, 2);
    assert_eq!(stats.abandoned_tasks, 1);

    // Shutdown wakes parked acquire with LifecycleError::Shutdown
    let lc_wait = lc.clone();
    let waiter = tokio::spawn(async move {
        lc_wait
            .acquire("w-wait".into(), LifecycleCapabilities::default())
            .await
    });
    tokio::task::yield_now().await;
    lc.shutdown().await.unwrap();
    let err = waiter.await.unwrap().err().unwrap();
    assert!(matches!(err, LifecycleError::Shutdown));
}

#[tokio::test]
async fn view_migration_dual_tracking_and_lifecycle_coexistence() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;

    let project_migrating = Project {
        id: "p1".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Migrating {
                        current: ripple_views::model::IncarnationState {
                            incarnation: "inc1".into(),
                            phase: ripple_views::model::IncarnationPhase::Ready {
                                destination: "dest-inc1".into(),
                            },
                        },
                        target: ripple_views::model::IncarnationState {
                            incarnation: "inc2".into(),
                            phase: ripple_views::model::IncarnationPhase::Refreshing {
                                destination: "dest-inc2".into(),
                            },
                        },
                    },
                )]),
            },
        )]),
    };
    let projects = Arc::new(InMemoryProjectStore::new([project_migrating]));

    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let tdeps = DemandTaskCoordinatorDeps::new(
        engine.clone(),
        catalog.handle(),
        projects.clone(),
        sources,
        views,
    )
    .with_source_clock(clock.clone());

    let demand_coord: Arc<dyn DemandTaskCoordinator> = Arc::new(
        BoundedHorizonCoordinator::start(
            tdeps,
            BoundedHorizonConfig {
                periodic_reconcile_interval: None,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let wall_clock = Arc::new(ManualWallClock::new(WallTime(100)));
    let lifecycle_coord: Arc<dyn LifecycleTaskCoordinator> = Arc::new(
        InMemoryLifecycleTaskCoordinator::new(wall_clock, InMemoryLifecycleConfig::default()),
    );

    // Ingest Product change while MigrationRefreshing (inc1 + inc2 both tracked)
    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "prod-mig"),
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    lifecycle_coord
        .submit(
            LifecycleTask::BackfillViewIncarnation {
                project_id: "p1".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: "inc2".into(),
                destination: "dest-inc2".into(),
            },
            SubmitPolicy::Idempotent,
        )
        .await
        .unwrap();

    clock.set(110);
    demand_coord.notify_clock_advanced();

    let mut seen_incarnations = HashSet::new();
    for _ in 0..2 {
        let lease = demand_coord
            .acquire_refresh(RefreshCapabilities::default())
            .await
            .unwrap();
        seen_incarnations.insert(lease.incarnation.clone());
        let vk = lease.items[0].entity.clone();
        lease.complete(&[(vk, 111)]).await.unwrap();
    }
    assert_eq!(
        seen_incarnations,
        HashSet::from([Arc::from("inc1"), Arc::from("inc2")])
    );

    let bf_lease = lifecycle_coord
        .acquire("w-bf".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    assert!(bf_lease.task.is_backfill());
    lifecycle_coord
        .complete(&bf_lease.token, None)
        .await
        .unwrap();

    // Cutover to Active { inc2 }, then ingest again and submit reclaim for inc1
    projects.upsert(Project {
        id: "p1".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Active {
                        current: ripple_views::model::IncarnationState {
                            incarnation: "inc2".into(),
                            phase: ripple_views::model::IncarnationPhase::Ready {
                                destination: "dest-inc2".into(),
                            },
                        },
                    },
                )]),
            },
        )]),
    });

    engine
        .ingest_change(&Change {
            entity: source_entity("Product", "prod-mig-2"),
            changed_at: 120,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    lifecycle_coord
        .submit(
            LifecycleTask::ReclaimViewIncarnation {
                project_id: "p1".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: "inc1".into(),
                destination: "dest-inc1".into(),
            },
            SubmitPolicy::Idempotent,
        )
        .await
        .unwrap();

    clock.set(130);
    demand_coord.notify_clock_advanced();

    let post_cutover = demand_coord
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    assert_eq!(post_cutover.incarnation.as_ref(), "inc2");
    let vk = post_cutover.items[0].entity.clone();
    post_cutover.complete(&[(vk, 131)]).await.unwrap();

    let reclaim_lease = lifecycle_coord
        .acquire("w-reclaim".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    assert!(reclaim_lease.task.is_reclaim());
    assert_eq!(
        reclaim_lease.task.incarnation().map(AsRef::as_ref),
        Some("inc1")
    );
    lifecycle_coord
        .complete(&reclaim_lease.token, None)
        .await
        .unwrap();

    demand_coord.shutdown().await.unwrap();
    lifecycle_coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn parked_acquire_wakes_with_shutdown_error() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([default_project()]));
    let engine = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let tdeps = DemandTaskCoordinatorDeps::new(engine, catalog.handle(), projects, sources, views);
    let coordinator: Arc<dyn DemandTaskCoordinator> = Arc::new(
        BoundedHorizonCoordinator::start(
            tdeps,
            BoundedHorizonConfig {
                periodic_reconcile_interval: None,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );

    let c2 = coordinator.clone();
    let handle = tokio::spawn(async move {
        c2.acquire_resolution(ResolutionCapabilities::default())
            .await
    });
    tokio::task::yield_now().await;
    coordinator.shutdown().await.unwrap();
    let err = handle.await.unwrap().err().unwrap();
    assert!(matches!(err, DemandTaskCoordinatorError::Shutdown));
}
