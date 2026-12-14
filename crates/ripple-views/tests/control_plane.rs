use ripple_views::{
    config::{
        CatalogProvider, CatalogStores, InMemoryRelationshipStore, InMemorySourceTypeStore,
        InMemoryViewDefinitionStore, LocalCatalogProvider, MutableProjectStore,
    },
    control_plane::{
        ControlPlaneError, LifecycleReconciler, ProjectLifecycleController, ReconcilerConfig,
    },
    model::{
        DisablingIncarnation, IncarnationPhase, IncarnationState, ManualWallClock, Project,
        ProjectStatus, ProjectViewConfig, SourceEntityType, SourceRelationship, ViewDefinition,
        ViewDependency, ViewInstanceState, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{ConditionalWrite, LifecycleTaskStore},
    tasks::{
        DurableLifecycleConfig, DurableLifecycleTaskCoordinator, LifecycleCapabilities,
        LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskRecord, LifecycleTaskState,
    },
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tempfile::tempdir;
use tokio::sync::Notify;

async fn setup_provider() -> LocalCatalogProvider {
    let stores = CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new([
            SourceEntityType { id: "Price".into() },
            SourceEntityType {
                id: "Product".into(),
            },
        ])),
        relationships: Arc::new(InMemoryRelationshipStore::new([SourceRelationship {
            id: "product_prices".into(),
            owner_type: "Product".into(),
            related_type: "Price".into(),
            recursive: false,
        }])),
        views: Arc::new(InMemoryViewDefinitionStore::new([ViewDefinition {
            id: "ProductView".into(),
            root_entity_type: "Product".into(),
            dependencies: vec![ViewDependency {
                id: "price_dep".into(),
                input_type: "Price".into(),
                path: vec!["product_prices".into()],
            }],
            stability_period: 100,
            max_latency: 500,
        }])),
    };
    LocalCatalogProvider::from_stores(stores).await.unwrap()
}

struct Harness {
    controller: ProjectLifecycleController,
    reconciler: Arc<LifecycleReconciler>,
    lifecycle: Arc<DurableLifecycleTaskCoordinator>,
    projects: Arc<dyn MutableProjectStore>,
    provider: LocalCatalogProvider,
}

async fn setup_harness() -> Harness {
    let db = SqliteEntityStore::memory().await.unwrap();
    let projects: Arc<dyn MutableProjectStore> =
        Arc::new(db.project_builder().build().await.unwrap());
    let lstore = Arc::new(db.lifecycle_builder().build().await.unwrap());
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let lifecycle =
        DurableLifecycleTaskCoordinator::start(lstore, clock, DurableLifecycleConfig::default())
            .await
            .unwrap();
    let provider = setup_provider().await;
    let wake = Arc::new(Notify::new());
    let controller =
        ProjectLifecycleController::new(projects.clone(), provider.catalog_handle(), wake.clone());
    let reconciler = Arc::new(LifecycleReconciler::new(
        projects.clone(),
        lifecycle.clone(),
        wake,
        ReconcilerConfig {
            drift_interval: Duration::from_secs(60),
            ..Default::default()
        },
    ));
    Harness {
        controller,
        reconciler,
        lifecycle,
        projects,
        provider,
    }
}

#[tokio::test]
async fn onboarding_live_migration_parallel_barrier_and_project_deletion() {
    let h = setup_harness().await;

    // 1. Happy-path onboarding: enable -> Initialize -> Refreshing -> Backfill -> Ready.
    h.controller.create_project("p1").await.unwrap();
    h.controller
        .enable_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    let init_claim = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    assert!(init_claim.task.is_initialize());
    h.lifecycle
        .complete(&init_claim.token, Some(json!({ "destination": "dest-1" })))
        .await
        .unwrap();

    h.reconciler.reconcile_once().await.unwrap();
    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(matches!(
        &p.views["ProductView"].instances["main"],
        ViewInstanceState::Active { current }
            if matches!(&current.phase, IncarnationPhase::Refreshing { destination } if destination.as_ref() == "dest-1")
    ));

    let bf_claim = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    assert!(bf_claim.task.is_backfill());
    h.lifecycle.complete(&bf_claim.token, None).await.unwrap();

    h.reconciler.reconcile_once().await.unwrap();
    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(matches!(
        &p.views["ProductView"].instances["main"],
        ViewInstanceState::Active { current }
            if matches!(&current.phase, IncarnationPhase::Ready { destination } if destination.as_ref() == "dest-1")
    ));
    assert!(h.lifecycle.list_tasks().await.unwrap().is_empty());

    // 2. Live migration & parallel cleanup barrier (FinalizingMigration holds until BOTH complete).
    h.controller
        .migrate_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    let init2 = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    h.lifecycle
        .complete(&init2.token, Some(json!({ "destination": "dest-2" })))
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    let bf2 = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    h.lifecycle.complete(&bf2.token, None).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(matches!(
        &p.views["ProductView"].instances["main"],
        ViewInstanceState::FinalizingMigration { .. }
    ));

    // Complete Reclaim first; FinalizingMigration must hold until CleanupViewIncarnationEntities also completes.
    let reclaim = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    assert!(reclaim.task.is_reclaim());
    h.lifecycle.complete(&reclaim.token, None).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(matches!(
        &p.views["ProductView"].instances["main"],
        ViewInstanceState::FinalizingMigration { .. }
    ));

    // Now complete CleanupViewIncarnationEntities -> transitions to Active(Ready, dest-2) & acks both.
    let cleanup = h
        .lifecycle
        .acquire("hk".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    assert!(cleanup.task.is_cleanup_view_incarnation());
    h.lifecycle.complete(&cleanup.token, None).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(matches!(
        &p.views["ProductView"].instances["main"],
        ViewInstanceState::Active { current }
            if matches!(&current.phase, IncarnationPhase::Ready { destination } if destination.as_ref() == "dest-2")
    ));
    assert!(h.lifecycle.list_tasks().await.unwrap().is_empty());

    // 3. Project deletion rejected while active instance exists.
    assert!(matches!(
        h.controller.delete_project("p1").await.unwrap_err(),
        ControlPlaneError::Conflict(_)
    ));

    // Disable instance -> parallel Reclaim + Cleanup -> auto-removes instance & prunes empty ProjectViewConfig.
    let dis = h
        .controller
        .disable_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    assert!(!dis.already_disabled);
    // Repeated disable while Disabling is idempotent.
    let dis_again = h
        .controller
        .disable_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    assert!(!dis_again.already_disabled);

    h.reconciler.reconcile_once().await.unwrap();
    let rec_claim = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    let cln_claim = h
        .lifecycle
        .acquire("hk".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    h.lifecycle.complete(&rec_claim.token, None).await.unwrap();
    h.lifecycle.complete(&cln_claim.token, None).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert!(p.views.is_empty());
    // Disable when already absent is idempotent with already_disabled == true.
    let dis_absent = h
        .controller
        .disable_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    assert!(dis_absent.already_disabled);

    // 4. Delete project -> Deleting (idempotent) -> CleanupProjectEntities -> hard-deleted.
    let del1 = h.controller.delete_project("p1").await.unwrap();
    assert!(del1.is_deleting());
    let del2 = h.controller.delete_project("p1").await.unwrap();
    assert!(del2.is_deleting());

    h.reconciler.reconcile_once().await.unwrap();
    let proj_cleanup = h
        .lifecycle
        .acquire("hk".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    assert!(proj_cleanup.task.is_cleanup_project_entities());
    h.lifecycle
        .complete(&proj_cleanup.token, None)
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    assert!(h.controller.get_project("p1").await.unwrap().is_none());
    assert!(h.lifecycle.list_tasks().await.unwrap().is_empty());

    h.lifecycle.shutdown().await.unwrap();
}

#[tokio::test]
async fn disable_mid_flight_initializing_with_checkpoint_and_migrating() {
    let h = setup_harness().await;
    h.controller.create_project("p1").await.unwrap();

    // Case A: Disable while Initializing with checkpointed destination -> upgrades to Reclaiming.
    h.controller
        .enable_instance("p1", "ProductView", "a")
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    let init_a = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    h.lifecycle
        .heartbeat(&init_a.token, Some(json!({ "destination": "dest-orphan" })))
        .await
        .unwrap();

    h.controller
        .disable_instance("p1", "ProductView", "a")
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    // Worker observes cancel and abandons -> Cancelled with checkpoint.
    h.lifecycle.abandon(&init_a.token).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();

    // Upgraded to Reclaiming -> Reclaim + Cleanup submitted.
    let rec_a = h
        .lifecycle
        .acquire("w-ext".into(), LifecycleCapabilities::external_all())
        .await
        .unwrap();
    assert!(rec_a.task.is_reclaim());
    assert_eq!(
        rec_a.task.destination().map(AsRef::as_ref),
        Some("dest-orphan")
    );
    let cln_a = h
        .lifecycle
        .acquire("hk".into(), LifecycleCapabilities::internal_all())
        .await
        .unwrap();
    h.lifecycle.complete(&rec_a.token, None).await.unwrap();
    h.lifecycle.complete(&cln_a.token, None).await.unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    assert!(
        h.controller
            .get_project("p1")
            .await
            .unwrap()
            .unwrap()
            .views
            .is_empty()
    );

    // Case B: Disable while Initializing before task even submitted -> immediate drop.
    h.controller
        .enable_instance("p1", "ProductView", "b")
        .await
        .unwrap();
    h.controller
        .disable_instance("p1", "ProductView", "b")
        .await
        .unwrap();
    h.reconciler.reconcile_once().await.unwrap();
    assert!(
        h.controller
            .get_project("p1")
            .await
            .unwrap()
            .unwrap()
            .views
            .is_empty()
    );

    h.lifecycle.shutdown().await.unwrap();
}

#[tokio::test]
async fn crash_recovery_and_malformed_init_output_clearing() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("control.sqlite");
    let db = SqliteEntityStore::open(&db_path).await.unwrap();
    let projects = Arc::new(db.project_builder().build().await.unwrap());
    let lstore = Arc::new(db.lifecycle_builder().build().await.unwrap());

    // Write Initializing project directly to SQLite without submitting any task.
    let proj = Project {
        id: "p1".into(),
        status: ProjectStatus::Active,
        views: BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Active {
                        current: IncarnationState {
                            incarnation: "inc1".into(),
                            phase: IncarnationPhase::Initializing,
                        },
                    },
                )]),
            },
        )]),
    };
    projects
        .write(&ConditionalWrite::Put {
            expected: None,
            state: proj,
        })
        .await
        .unwrap();

    // Inject a corrupt Completed Initialize record with missing destination directly into store.
    let corrupt_rec = LifecycleTaskRecord {
        task: LifecycleTask::InitializeViewIncarnation {
            project_id: "p1".into(),
            view_id: "ProductView".into(),
            instance_id: "main".into(),
            incarnation: "inc1".into(),
        },
        state: LifecycleTaskState::Completed {
            completed_at: WallTime(1_000),
            output: Some(json!({ "wrong": 123 })),
        },
        run_id: 1,
        attempt: 1,
        created_at: WallTime(900),
        updated_at: WallTime(1_000),
        consecutive_failures: 0,
        last_error: None,
        checkpoint: None,
    };
    lstore
        .write(&ConditionalWrite::Put {
            expected: None,
            state: corrupt_rec,
        })
        .await
        .unwrap();

    let clock = Arc::new(ManualWallClock::new(WallTime(2_000)));
    let lifecycle =
        DurableLifecycleTaskCoordinator::start(lstore, clock, DurableLifecycleConfig::default())
            .await
            .unwrap();
    let provider = setup_provider().await;
    let wake = Arc::new(Notify::new());
    let controller =
        ProjectLifecycleController::new(projects.clone(), provider.catalog_handle(), wake.clone());
    let reconciler = Arc::new(LifecycleReconciler::new(
        projects.clone(),
        lifecycle.clone(),
        wake,
        ReconcilerConfig::default(),
    ));

    // Reconcile leaves corrupt Completed record unacked while Initializing (no retry loop).
    reconciler.reconcile_once().await.unwrap();
    assert_eq!(lifecycle.list_unacked_terminal().await.unwrap().len(), 1);

    // Operator calls disable_instance -> reconciler drops CancellingInit and acks the corrupt record!
    controller
        .disable_instance("p1", "ProductView", "main")
        .await
        .unwrap();
    reconciler.reconcile_once().await.unwrap();
    assert!(lifecycle.list_unacked_terminal().await.unwrap().is_empty());
    assert!(
        controller
            .get_project("p1")
            .await
            .unwrap()
            .unwrap()
            .views
            .is_empty()
    );

    lifecycle.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_instance_mutations_validation_errors_and_catalog_provider() {
    let h = setup_harness().await;

    // CatalogProvider snapshot check.
    let snap = h.provider.snapshot();
    assert_eq!(snap.epoch, 1);
    assert_eq!(snap.source_types.len(), 2);
    assert_eq!(snap.relationships.len(), 1);
    assert_eq!(snap.views.len(), 1);
    assert_eq!(snap.views[0].id.as_ref(), "ProductView");

    // Validation errors.
    assert!(matches!(
        h.controller.create_project("").await.unwrap_err(),
        ControlPlaneError::InvalidInput(_)
    ));
    h.controller.create_project("p1").await.unwrap();
    assert!(matches!(
        h.controller.create_project("p1").await.unwrap_err(),
        ControlPlaneError::ProjectAlreadyExists(_)
    ));
    assert!(matches!(
        h.controller
            .enable_instance("p1", "NoSuchView", "main")
            .await
            .unwrap_err(),
        ControlPlaneError::UnknownView(_)
    ));

    // Concurrent enable on two distinct instances of the same project succeeds via CAS retries.
    let c1 = h.controller.clone();
    let c2 = h.controller.clone();
    let (r1, r2) = tokio::join!(
        c1.enable_instance("p1", "ProductView", "inst-1"),
        c2.enable_instance("p1", "ProductView", "inst-2"),
    );
    r1.unwrap();
    r2.unwrap();
    let p = h.controller.get_project("p1").await.unwrap().unwrap();
    assert_eq!(p.views["ProductView"].instances.len(), 2);

    // Migrating while Initializing is rejected with Conflict.
    assert!(matches!(
        h.controller
            .migrate_instance("p1", "ProductView", "inst-1")
            .await
            .unwrap_err(),
        ControlPlaneError::Conflict(_)
    ));

    // Background reconciler handle starts and shuts down cleanly.
    let handle = h.reconciler.clone().start();
    tokio::time::sleep(Duration::from_millis(20)).await;
    handle.shutdown().await;

    // Disabling state via direct store + Deleting rejection.
    let p_del = Project {
        id: "p2".into(),
        status: ProjectStatus::Deleting,
        views: BTreeMap::new(),
    };
    h.projects
        .write(&ConditionalWrite::Put {
            expected: None,
            state: p_del,
        })
        .await
        .unwrap();
    assert!(matches!(
        h.controller
            .enable_instance("p2", "ProductView", "main")
            .await
            .unwrap_err(),
        ControlPlaneError::ProjectDeleting(_)
    ));

    // Ensure DisablingIncarnation variants are exercised.
    let _ = DisablingIncarnation::CancellingInit {
        incarnation: "x".into(),
    };

    h.lifecycle.shutdown().await.unwrap();
}
