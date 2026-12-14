use ripple_views::{
    batching::{BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions},
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore, MutableProjectStore,
    },
    entities::{
        EntityManager, EntityManagerDeps, GcConfig, RefreshError, ResolutionSettleOutcome,
        ResolveError, ViewRefreshSettleOutcome, start_reactive_gc_background,
        start_ttl_sweep_background,
    },
    model::{
        Bounds, Change, ChangeMetadata, DisablingIncarnation, EntityRef, IncarnationPhase,
        IncarnationState, ManualSourceClock, ManualWallClock, Project, ProjectStatus,
        ProjectViewConfig, RefreshDemand, RefreshTiming, SourceEntityState, SourceEntityType,
        SourceRelationship, TimestampUnit, ViewDefinition, ViewDependency, ViewEntityRef,
        ViewEntityState, ViewInstanceState, ViewStatus, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{ConditionalWrite, EntityStateStore, SourceEntityStore, ViewEntityStore, WriteOutcome},
    tasks::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, CircuitBreakerConfig,
        DemandTaskCoordinator, DemandTaskCoordinatorDeps, DurableLifecycleConfig,
        DurableLifecycleTaskCoordinator, LeaseFailure, LifecycleCapabilities, LifecycleError,
        LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskState, RefreshCapabilities,
        ResolutionCapabilities, RetryPolicy, SubmitPolicy,
    },
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tempfile::tempdir;

fn active_project(id: &str, views: BTreeMap<Arc<str>, ProjectViewConfig>) -> Project {
    Project {
        id: id.into(),
        status: ProjectStatus::Active,
        views,
    }
}

async fn setup_catalog() -> Arc<CatalogManager> {
    let source_types = Arc::new(InMemorySourceTypeStore::new([
        SourceEntityType { id: "Price".into() },
        SourceEntityType {
            id: "Product".into(),
        },
    ]));
    let relationships = Arc::new(InMemoryRelationshipStore::new([SourceRelationship {
        id: "product_prices".into(),
        owner_type: "Product".into(),
        related_type: "Price".into(),
        recursive: false,
    }]));
    let views = Arc::new(InMemoryViewDefinitionStore::new([ViewDefinition {
        id: "ProductView".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![ViewDependency {
            id: "price_dep".into(),
            input_type: "Price".into(),
            path: vec!["product_prices".into()],
        }],
        stability_period: 0,
        max_latency: 0,
    }]));
    Arc::new(
        CatalogManager::new(CatalogStores {
            source_types,
            relationships,
            views,
        })
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn sqlite_and_in_memory_project_store_cas_reopen_and_deleting_filter() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("control.sqlite");

    let db1 = SqliteEntityStore::open(&db_path).await.unwrap();
    let sqlite_store = db1.project_builder().build().await.unwrap();
    let mem_store = InMemoryProjectStore::new([]);

    for store in [
        Arc::new(sqlite_store) as Arc<dyn MutableProjectStore>,
        Arc::new(mem_store) as Arc<dyn MutableProjectStore>,
    ] {
        let p1 = active_project("p1", BTreeMap::new());
        let p2 = active_project("p2", BTreeMap::new());

        let rev1 = match store
            .write(&ConditionalWrite::Put {
                expected: None,
                state: p1.clone(),
            })
            .await
            .unwrap()
        {
            WriteOutcome::Success(r) => r,
            WriteOutcome::Conflict => panic!("expected create success"),
        };

        // Duplicate create conflicts.
        assert_eq!(
            store
                .write(&ConditionalWrite::Put {
                    expected: None,
                    state: p1.clone(),
                })
                .await
                .unwrap(),
            WriteOutcome::Conflict
        );

        let _rev_p2 = store
            .write(&ConditionalWrite::Put {
                expected: None,
                state: p2.clone(),
            })
            .await
            .unwrap();

        // Transition p1 to Deleting: hidden from ProjectStore, visible in MutableProjectStore.
        let mut p1_deleting = p1.clone();
        p1_deleting.status = ProjectStatus::Deleting;
        let rev2 = match store
            .write(&ConditionalWrite::Put {
                expected: Some(rev1.clone()),
                state: p1_deleting,
            })
            .await
            .unwrap()
        {
            WriteOutcome::Success(r) => r,
            WriteOutcome::Conflict => panic!("expected update success"),
        };
        assert!(rev2 > rev1);
        assert!(store.get_project("p1").await.unwrap().is_none());
        let batch = store.get_projects(&["p1", "p2", "p2"]).await.unwrap();
        assert_eq!(batch.len(), 1);
        assert!(batch.contains_key("p2"));

        let listed = store.list_projects().await.unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].state.id.as_ref(), "p1");
        assert!(listed[0].state.is_deleting());

        // Stale delete conflicts; matching delete succeeds; recreate gets monotonic revision.
        assert_eq!(
            store
                .write(&ConditionalWrite::Delete {
                    entity: "p1".into(),
                    expected: rev1,
                })
                .await
                .unwrap(),
            WriteOutcome::Conflict
        );
        let del_rev = match store
            .write(&ConditionalWrite::Delete {
                entity: "p1".into(),
                expected: rev2.clone(),
            })
            .await
            .unwrap()
        {
            WriteOutcome::Success(r) => r,
            WriteOutcome::Conflict => panic!("expected delete success"),
        };
        assert!(del_rev > rev2);
        assert!(store.read_versioned("p1").await.unwrap().is_none());

        let recreate_rev = match store
            .write(&ConditionalWrite::Put {
                expected: None,
                state: p1,
            })
            .await
            .unwrap()
        {
            WriteOutcome::Success(r) => r,
            WriteOutcome::Conflict => panic!("expected recreate success"),
        };
        assert!(recreate_rev > rev2);
    }

    // Reopen SQLite and verify persistence.
    let db2 = SqliteEntityStore::open(&db_path).await.unwrap();
    let reopened = db2.project_builder().build().await.unwrap();
    let persisted = reopened.list_projects().await.unwrap();
    assert_eq!(persisted.len(), 2);
    assert_eq!(persisted[0].state.id.as_ref(), "p1");
    assert_eq!(persisted[1].state.id.as_ref(), "p2");
}

#[test]
fn view_instance_state_tracked_incarnations_for_cleanup_states() {
    let current = IncarnationState {
        incarnation: "inc2".into(),
        phase: IncarnationPhase::Ready {
            destination: "dest-2".into(),
        },
    };
    let retired = IncarnationState {
        incarnation: "inc1".into(),
        phase: IncarnationPhase::Ready {
            destination: "dest-1".into(),
        },
    };
    let finalizing = ViewInstanceState::FinalizingMigration { current, retired };
    let tracked = finalizing.tracked_incarnations();
    assert_eq!(tracked.len(), 1);
    assert_eq!(tracked[0].incarnation.as_ref(), "inc2");

    let disabling = ViewInstanceState::Disabling {
        incarnations: vec![
            DisablingIncarnation::CancellingInit {
                incarnation: "inc3".into(),
            },
            DisablingIncarnation::Reclaiming {
                incarnation: "inc2".into(),
                destination: "dest-2".into(),
            },
        ],
    };
    assert!(disabling.tracked_incarnations().is_empty());
}

#[tokio::test]
async fn lifecycle_scope_capabilities_isolation_cancel_fail_expiry_and_output_validation() {
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let db = SqliteEntityStore::memory().await.unwrap();
    let store = Arc::new(db.lifecycle_builder().build().await.unwrap());
    let coord = DurableLifecycleTaskCoordinator::start(
        store,
        clock.clone(),
        DurableLifecycleConfig {
            lease_ttl: Duration::from_secs(10),
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: 1,
                base_backoff: Duration::from_secs(60),
                max_backoff: Duration::from_secs(60),
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let init = LifecycleTask::InitializeViewIncarnation {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: "inc1".into(),
    };
    let cleanup_inc = LifecycleTask::CleanupViewIncarnationEntities {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: "inc0".into(),
    };
    let cleanup_proj = LifecycleTask::CleanupProjectEntities {
        project_id: "p1".into(),
    };

    coord
        .submit(init.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    coord
        .submit(cleanup_inc.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    coord
        .submit(cleanup_proj.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();

    assert_eq!(coord.list_tasks().await.unwrap().len(), 3);

    // External worker acquires Initialize, never internal cleanup tasks.
    let init_claim = coord
        .acquire("ext-1".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    assert_eq!(init_claim.task, init);

    // Malformed Initialize output is rejected with InvalidOutput while task stays Running.
    let err = coord.complete(&init_claim.token, None).await.unwrap_err();
    assert!(matches!(err, LifecycleError::InvalidOutput { .. }));
    let err = coord
        .complete(&init_claim.token, Some(json!({ "destination": "" })))
        .await
        .unwrap_err();
    assert!(matches!(err, LifecycleError::InvalidOutput { .. }));
    assert!(matches!(
        coord.get_task(&init.key()).await.unwrap().unwrap().state,
        LifecycleTaskState::Running { .. }
    ));

    // Failing Initialize trips the (Initialize, p1, ProductView) breaker,
    // but internal cleanup tasks remain claimable by an Internal worker!
    coord
        .fail(&init_claim.token, Some("provision failed".into()), None)
        .await
        .unwrap();

    let internal_claim_1 = coord
        .acquire("hk-1".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    assert!(internal_claim_1.task.is_internal());

    let terminal_notify = coord.terminal_notify();
    coord.complete(&internal_claim_1.token, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), terminal_notify.notified())
        .await
        .expect("terminal_notify should fire on Completed");

    // Cancel a Running task then fail -> transitions directly to Cancelled preserving checkpoint.
    let internal_claim_2 = coord
        .acquire("hk-1".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    coord
        .heartbeat(&internal_claim_2.token, Some(json!({ "deleted": 100 })))
        .await
        .unwrap();
    coord.cancel(&internal_claim_2.token.key).await.unwrap();
    coord
        .fail(&internal_claim_2.token, Some("interrupted".into()), None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), terminal_notify.notified())
        .await
        .expect("terminal_notify should fire on Cancelled via fail");
    let rec2 = coord
        .get_task(&internal_claim_2.token.key)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(rec2.state, LifecycleTaskState::Cancelled { .. }));
    assert_eq!(rec2.checkpoint, Some(json!({ "deleted": 100 })));

    // Cancel a Running task then let lease expire -> transitions directly to Cancelled preserving checkpoint.
    let reclaim = LifecycleTask::ReclaimViewIncarnation {
        project_id: "p2".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: "inc1".into(),
        destination: "dest-1".into(),
    };
    coord
        .submit(reclaim.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let r_claim = coord
        .acquire("ext-2".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    coord
        .heartbeat(&r_claim.token, Some(json!({ "step": 2 })))
        .await
        .unwrap();
    coord.cancel(&reclaim.key()).await.unwrap();

    clock.advance(Duration::from_secs(20));
    coord.notify_clock_advanced();
    tokio::time::timeout(Duration::from_secs(1), terminal_notify.notified())
        .await
        .expect("terminal_notify should fire on Cancelled via lease expiry");

    let r_rec = coord.get_task(&reclaim.key()).await.unwrap().unwrap();
    assert!(matches!(r_rec.state, LifecycleTaskState::Cancelled { .. }));
    assert_eq!(r_rec.checkpoint, Some(json!({ "step": 2 })));

    coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn mixed_lease_settle_validation_and_waiter_cancel_safety() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([active_project(
        "p1",
        BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Active {
                        current: IncarnationState {
                            incarnation: "inc1".into(),
                            phase: IncarnationPhase::Ready {
                                destination: "dest-1".into(),
                            },
                        },
                    },
                )]),
            },
        )]),
    )]));
    let source_clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let entities = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let deps = DemandTaskCoordinatorDeps::new(
        entities.clone(),
        catalog.handle(),
        projects,
        sources.clone(),
        views.clone(),
    )
    .with_source_clock(source_clock.clone());
    let coord = BoundedHorizonCoordinator::start(
        deps,
        BoundedHorizonConfig {
            retry_policy: RetryPolicy {
                base_backoff: Duration::from_millis(50),
                max_backoff: Duration::from_millis(50),
            },
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: 1,
                base_backoff: Duration::from_millis(20),
                max_backoff: Duration::from_millis(20),
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Waiter timeout/cancel safety: park a waiter with no work, time it out, then ingest work.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            coord.acquire_resolution(ResolutionCapabilities::default()),
        )
        .await
        .is_err()
    );
    assert_eq!(coord.index_stats().await.unwrap().in_flight_sources, 0);

    // Ingest two Price changes (resolution) and two Product changes (refresh).
    entities
        .ingest_changes(&[
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Price".into(),
                    entity_id: "pr-1".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Price".into(),
                    entity_id: "pr-2".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Product".into(),
                    entity_id: "prod-1".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Product".into(),
                    entity_id: "prod-2".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    // Overlap rejection drops/abandons lease neutrally so items can be re-acquired.
    let res_lease = coord
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    assert_eq!(res_lease.items.len(), 2);
    let e1 = res_lease.items[0].entity.clone();
    let e2 = res_lease.items[1].entity.clone();
    let err = res_lease
        .settle(
            &[(e1.clone(), 20)],
            &[LeaseFailure {
                entity: e1.clone(),
                last_error: Some("overlap".into()),
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ResolveError::InvalidSettleInput(_)));

    // Re-acquire and perform mixed settle (1 completed, 1 failed, 1 unknown ignored).
    let res_lease = coord
        .acquire_resolution(ResolutionCapabilities::default())
        .await
        .unwrap();
    let unknown_src = EntityRef {
        project_id: "p1".into(),
        entity_type: "Price".into(),
        entity_id: "unknown".into(),
    };
    let res_out = res_lease
        .settle(
            &[(e1.clone(), 20), (unknown_src, 20)],
            &[LeaseFailure {
                entity: e2.clone(),
                last_error: Some("boom".into()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        res_out.completions,
        vec![(e1.clone(), ResolutionSettleOutcome::Settled)]
    );
    assert_eq!(res_out.failures.len(), 1);
    assert_eq!(res_out.failures[0].0, e2);

    // Mixed refresh settle + overlap rejection.
    let ref_lease = coord
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    assert_eq!(ref_lease.items.len(), 2);
    let v1 = ref_lease.items[0].entity.clone();
    let v2 = ref_lease.items[1].entity.clone();
    let err = ref_lease
        .settle(&[(v1.clone(), 20), (v1.clone(), 20)], &[])
        .await
        .unwrap_err();
    assert!(matches!(err, RefreshError::InvalidSettleInput(_)));

    let ref_lease = coord
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    let ref_out = ref_lease
        .settle(
            &[(v1.clone(), 20)],
            &[LeaseFailure {
                entity: v2.clone(),
                last_error: Some("dest timeout".into()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        ref_out.completions,
        vec![(v1.clone(), ViewRefreshSettleOutcome::Settled)]
    );
    assert_eq!(ref_out.failures.len(), 1);
    assert_eq!(ref_out.failures[0].0, v2);

    // Mixed batches with failures increment failed stats.
    let stats = coord.stats().await.unwrap();
    assert_eq!(stats.failed_resolutions, 1);
    assert_eq!(stats.failed_refreshes, 1);

    coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_entity_cleanup_and_scan_failed_through_batched_stores() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let raw_sources = Arc::new(db.source_builder().build().await.unwrap());
    let raw_views = Arc::new(db.view_builder().build().await.unwrap());
    let batched_sources = Arc::new(
        BatchedSourceEntityStore::new(raw_sources.clone(), BatchingOptions::default()).unwrap(),
    );
    let batched_views = Arc::new(
        BatchedViewEntityStore::new(raw_views.clone(), BatchingOptions::default()).unwrap(),
    );

    let timing = RefreshTiming {
        stability_period: 0,
        max_latency: 0,
    };
    for i in 0..3 {
        let mut s = SourceEntityState {
            entity: EntityRef {
                project_id: "p1".into(),
                entity_type: "Price".into(),
                entity_id: format!("pr-{i}"),
            },
            generation: "g1".into(),
            metadata: Default::default(),
            impacts: BTreeMap::new(),
            settled_at: None,
        };
        s.apply_demand(
            "product_prices",
            ripple_views::model::ImpactContinuation {
                view_id: "ProductView".into(),
                view_dependency_id: "price_dep".into(),
            },
            Bounds::at(10),
            Default::default(),
            &Default::default(),
        );
        if i == 0 {
            s.record_resolution_failure("product_prices", 50, Some("err".into()));
        }
        batched_sources
            .write(&ConditionalWrite::Put {
                expected: None,
                state: s,
            })
            .await
            .unwrap();

        let mut v = ViewEntityState {
            entity: ViewEntityRef {
                project_id: "p1".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: if i < 2 { "inc1".into() } else { "inc2".into() },
                entity_id: format!("prod-{i}"),
            },
            generation: "g1".into(),
            status: ViewStatus::Pending {
                demand: RefreshDemand::new(Bounds::at(10), Default::default(), &timing),
                coverage: None,
            },
        };
        if i == 0 {
            v.record_refresh_failure(50, Some("view err".into()));
        }
        batched_views
            .write(&ConditionalWrite::Put {
                expected: None,
                state: v,
            })
            .await
            .unwrap();
    }

    // scan_failed via trait objects on both Batched* stores.
    let failed_sources = batched_sources.scan_failed(Some("p1"), 10).await.unwrap();
    assert_eq!(failed_sources.len(), 1);
    let failed_views = batched_views
        .scan_failed(Some("p1"), Some("ProductView"), 10)
        .await
        .unwrap();
    assert_eq!(failed_views.len(), 1);

    // Bounded delete_incarnation_batch deletes only inc1 respecting limit.
    let del1 = batched_views
        .delete_incarnation_batch("p1", "ProductView", "main", "inc1", 1)
        .await
        .unwrap();
    assert_eq!(del1, 1);
    let del2 = batched_views
        .delete_incarnation_batch("p1", "ProductView", "main", "inc1", 10)
        .await
        .unwrap();
    assert_eq!(del2, 1);
    assert_eq!(
        batched_views
            .delete_incarnation_batch("p1", "ProductView", "main", "inc1", 10)
            .await
            .unwrap(),
        0
    );

    // inc2 still exists; delete_project_batch removes it.
    assert_eq!(
        batched_views.delete_project_batch("p1", 10).await.unwrap(),
        1
    );
    assert_eq!(
        batched_sources.delete_project_batch("p1", 2).await.unwrap(),
        2
    );
    assert_eq!(
        batched_sources
            .delete_project_batch("p1", 10)
            .await
            .unwrap(),
        1
    );

    // Shutdown-safe passthrough rejects calls after shutdown.
    batched_sources.shutdown().await.unwrap();
    batched_views.shutdown().await.unwrap();
    assert!(
        batched_sources
            .delete_project_batch("p1", 10)
            .await
            .is_err()
    );
    assert!(
        batched_views
            .scan_failed(Some("p1"), None, 10)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn work_hydrator_reactive_gc_and_split_gc_runners() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());
    let catalog = setup_catalog().await;
    let projects = Arc::new(InMemoryProjectStore::new([active_project(
        "p1",
        BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Active {
                        current: IncarnationState {
                            incarnation: "inc1".into(),
                            phase: IncarnationPhase::Ready {
                                destination: "dest-1".into(),
                            },
                        },
                    },
                )]),
            },
        )]),
    )]));
    let source_clock = Arc::new(ManualSourceClock::new(100, TimestampUnit::Millis));
    let entities = Arc::new(EntityManager::new(EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )));
    let deps = DemandTaskCoordinatorDeps::new(
        entities.clone(),
        catalog.handle(),
        projects.clone(),
        sources.clone(),
        views.clone(),
    )
    .with_source_clock(source_clock);
    let coord = BoundedHorizonCoordinator::start(deps, BoundedHorizonConfig::default())
        .await
        .unwrap();

    // Ingest source + view demand, then disable the view before workers acquire.
    entities
        .ingest_changes(&[
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Price".into(),
                    entity_id: "pr-retired".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
            Change {
                entity: EntityRef {
                    project_id: "p1".into(),
                    entity_type: "Product".into(),
                    entity_id: "prod-retired".into(),
                },
                changed_at: 10,
                metadata: ChangeMetadata::new(),
            },
        ])
        .await
        .unwrap();

    projects.upsert(active_project("p1", BTreeMap::new()));

    // Start split reactive GC + TTL sweep runners.
    let reactive_gc = start_reactive_gc_background(entities.gc(), 64);
    let ttl_gc = start_ttl_sweep_background(
        entities.gc(),
        GcConfig {
            retention_ttl: Duration::from_secs(1),
            interval: Duration::from_secs(60),
            batch_limit: 64,
        },
    );

    // Calling acquire_resolution / acquire_refresh hydrates the retired rows,
    // emits GcCandidate::Source / GcCandidate::View, returns NotPending (no spin!),
    // and reactive GC deletes both rows.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(80),
            coord.acquire_resolution(ResolutionCapabilities::default()),
        )
        .await
        .is_err()
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(80),
            coord.acquire_refresh(RefreshCapabilities::default()),
        )
        .await
        .is_err()
    );

    // Give reactive GC a moment to prune emitted candidates.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        sources
            .read(&EntityRef {
                project_id: "p1".into(),
                entity_type: "Price".into(),
                entity_id: "pr-retired".into(),
            })
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        views
            .read(&ViewEntityRef {
                project_id: "p1".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: "inc1".into(),
                entity_id: "prod-retired".into(),
            })
            .await
            .unwrap()
            .is_none()
    );

    reactive_gc.shutdown().await;
    ttl_gc.shutdown().await;
    coord.shutdown().await.unwrap();
}
