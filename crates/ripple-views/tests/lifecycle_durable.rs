use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore,
    },
    entities::{EntityManager, EntityManagerDeps},
    model::{
        Change, ChangeMetadata, EntityRef, IncarnationPhase, IncarnationState, ManualSourceClock,
        ManualWallClock, Project, ProjectViewConfig, SourceEntityType, TimestampUnit,
        ViewDefinition, ViewInstanceState, WallTime,
    },
    sqlite::SqliteEntityStore,
    tasks::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, CircuitBreakerConfig,
        DemandTaskCoordinator, DemandTaskCoordinatorDeps, DurableLifecycleConfig,
        DurableLifecycleTaskCoordinator, HeartbeatOutcome, LifecycleCapabilities, LifecycleError,
        LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskLease, LifecycleTaskState,
        RefreshCapabilities, RetryPolicy, SubmitPolicy,
    },
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tempfile::tempdir;

fn backfill_task(incarnation: &str, destination: &str) -> LifecycleTask {
    LifecycleTask::BackfillViewIncarnation {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: incarnation.into(),
        destination: destination.into(),
    }
}

fn init_task(incarnation: &str) -> LifecycleTask {
    LifecycleTask::InitializeViewIncarnation {
        project_id: "p1".into(),
        view_id: "ProductView".into(),
        instance_id: "main".into(),
        incarnation: incarnation.into(),
    }
}

#[tokio::test]
async fn restart_survival_and_worker_reattachment() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("lifecycle.sqlite");
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let cfg = DurableLifecycleConfig {
        lease_ttl: Duration::from_secs(60),
        reattach_grace: Duration::from_secs(30),
        ..Default::default()
    };

    let task = backfill_task("inc1", "es-1/prod_v1");

    // Engine #1: submit, acquire, heartbeat with checkpoint, then shutdown.
    let db1 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store1 = Arc::new(db1.lifecycle_builder().build().await.unwrap());
    let coord1 = DurableLifecycleTaskCoordinator::start(store1, clock.clone(), cfg)
        .await
        .unwrap();

    coord1
        .submit(task.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let claim1 = coord1
        .acquire("worker-1".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    assert_eq!(claim1.token.attempt, 1);

    let hb = coord1
        .heartbeat(&claim1.token, Some(json!({ "cursor": "page-42" })))
        .await
        .unwrap();
    assert!(matches!(hb, HeartbeatOutcome::Renewed { .. }));

    // Shutdown engine #1: Running task must remain Running in SQLite.
    coord1.shutdown().await.unwrap();

    // Engine #2: restart on the same SQLite DB.
    let db2 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store2 = Arc::new(db2.lifecycle_builder().build().await.unwrap());
    let coord2 = DurableLifecycleTaskCoordinator::start(store2, clock.clone(), cfg)
        .await
        .unwrap();

    let stats2 = coord2.stats().await.unwrap();
    assert_eq!(stats2.in_flight_tasks, 1);
    assert_eq!(stats2.pending_tasks, 0);

    // Another worker must NOT be able to acquire the already-running task.
    let w2_try = tokio::time::timeout(
        Duration::from_millis(50),
        coord2.acquire("worker-2".into(), LifecycleCapabilities::default()),
    )
    .await;
    assert!(w2_try.is_err());

    // Surviving worker-1 reattaches and sees its saved checkpoint, then completes.
    let reattached = coord2.reattach(&claim1.token).await.unwrap();
    assert_eq!(reattached.checkpoint, Some(json!({ "cursor": "page-42" })));
    coord2.complete(&reattached.token, None).await.unwrap();

    let stats_end = coord2.stats().await.unwrap();
    assert_eq!(stats_end.in_flight_tasks, 0);
    assert_eq!(stats_end.unacked_terminal_tasks, 1);
    coord2.shutdown().await.unwrap();
}

#[tokio::test]
async fn direct_complete_after_restart_without_heartbeat() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("direct_complete.sqlite");
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let cfg = DurableLifecycleConfig::default();

    let db1 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store1 = Arc::new(db1.lifecycle_builder().build().await.unwrap());
    let coord1 = DurableLifecycleTaskCoordinator::start(store1, clock.clone(), cfg)
        .await
        .unwrap();

    let task = init_task("inc1");
    coord1
        .submit(task.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let claim = coord1
        .acquire("worker-1".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    coord1.shutdown().await.unwrap();

    // Restart and immediately complete without an intervening heartbeat/reattach.
    let db2 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store2 = Arc::new(db2.lifecycle_builder().build().await.unwrap());
    let coord2 = DurableLifecycleTaskCoordinator::start(store2, clock, cfg)
        .await
        .unwrap();

    coord2
        .complete(&claim.token, Some(json!({ "destination": "es-1/col_1" })))
        .await
        .unwrap();

    let unacked = coord2.list_unacked_terminal().await.unwrap();
    assert_eq!(unacked.len(), 1);
    assert!(matches!(
        &unacked[0].state,
        LifecycleTaskState::Completed { output: Some(v), .. } if v["destination"] == "es-1/col_1"
    ));
    coord2.shutdown().await.unwrap();
}

#[tokio::test]
async fn dead_worker_lease_expiry_and_checkpoint_resume() {
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let db = SqliteEntityStore::memory().await.unwrap();
    let store = Arc::new(db.lifecycle_builder().build().await.unwrap());
    let cfg = DurableLifecycleConfig {
        lease_ttl: Duration::from_millis(100),
        reattach_grace: Duration::from_millis(50),
        retry_policy: RetryPolicy {
            base_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(500),
        },
        circuit_breaker: CircuitBreakerConfig {
            failure_threshold: 5,
            ..Default::default()
        },
        ..Default::default()
    };
    let coord = DurableLifecycleTaskCoordinator::start(store, clock.clone(), cfg)
        .await
        .unwrap();

    let task = backfill_task("inc1", "dest-1");
    coord
        .submit(task.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();

    let claim1 = coord
        .acquire("worker-1".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    coord
        .heartbeat(&claim1.token, Some(json!({ "offset": 500 })))
        .await
        .unwrap();

    // Advance past lease_ttl (100ms) so reaper expires worker-1's lease.
    clock.set(WallTime(1_150));
    coord.notify_clock_advanced();

    // Advance past retry backoff (50ms) so worker-2 can acquire.
    tokio::time::sleep(Duration::from_millis(20)).await;
    clock.set(WallTime(1_250));
    coord.notify_clock_advanced();

    let claim2 = tokio::time::timeout(
        Duration::from_secs(2),
        coord.acquire("worker-2".into(), LifecycleCapabilities::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(claim2.token.attempt, 2);
    assert_eq!(claim2.consecutive_failures, 1);
    assert_eq!(claim2.checkpoint, Some(json!({ "offset": 500 })));

    // Stale worker-1 is fenced out.
    assert!(matches!(
        coord.heartbeat(&claim1.token, None).await,
        Err(LifecycleError::LeaseLost)
    ));
    assert!(matches!(
        coord.complete(&claim1.token, None).await,
        Err(LifecycleError::LeaseLost)
    ));

    let stats = coord.stats().await.unwrap();
    assert_eq!(stats.expired_leases, 1);

    coord.complete(&claim2.token, None).await.unwrap();
    coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn ack_terminal_outbox_across_restart() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("outbox.sqlite");
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let cfg = DurableLifecycleConfig::default();

    let task = init_task("inc1");
    let key = task.key();

    let db1 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store1 = Arc::new(db1.lifecycle_builder().build().await.unwrap());
    let coord1 = DurableLifecycleTaskCoordinator::start(store1, clock.clone(), cfg)
        .await
        .unwrap();

    let run_id = coord1
        .submit(task.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let claim = coord1
        .acquire("w1".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    coord1
        .complete(&claim.token, Some(json!({ "destination": "d1" })))
        .await
        .unwrap();
    coord1.shutdown().await.unwrap();

    // Restart: unacked terminal record is still present.
    let db2 = SqliteEntityStore::open(&db_path).await.unwrap();
    let store2 = Arc::new(db2.lifecycle_builder().build().await.unwrap());
    let coord2 = DurableLifecycleTaskCoordinator::start(store2, clock, cfg)
        .await
        .unwrap();

    let unacked = coord2.list_unacked_terminal().await.unwrap();
    assert_eq!(unacked.len(), 1);
    assert_eq!(unacked[0].run_id, run_id);

    // Wrong run_id does not delete.
    assert!(!coord2.ack_terminal(&key, run_id + 99).await.unwrap());
    // Matching run_id deletes.
    assert!(coord2.ack_terminal(&key, run_id).await.unwrap());
    assert!(coord2.list_unacked_terminal().await.unwrap().is_empty());
    assert!(coord2.get_task(&key).await.unwrap().is_none());

    coord2.shutdown().await.unwrap();
}

#[tokio::test]
async fn submit_policies_supersede_and_repeat() {
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let db = SqliteEntityStore::memory().await.unwrap();
    let store = Arc::new(db.lifecycle_builder().build().await.unwrap());
    let coord =
        DurableLifecycleTaskCoordinator::start(store, clock, DurableLifecycleConfig::default())
            .await
            .unwrap();

    let task = backfill_task("inc1", "dest-1");

    // 1. Supersede: cancels active worker and starts fresh run without checkpoint.
    let run1 = coord
        .submit(task.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let claim1 = coord
        .acquire("w1".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    coord
        .heartbeat(&claim1.token, Some(json!({ "page": 10 })))
        .await
        .unwrap();

    coord
        .submit(task.clone(), SubmitPolicy::Supersede)
        .await
        .unwrap();
    let hb = coord.heartbeat(&claim1.token, None).await.unwrap();
    assert!(matches!(hb, HeartbeatOutcome::CancelRequested { .. }));

    // Worker stops via abandon -> transitions to fresh Pending run with run_id = 2 and no checkpoint.
    coord.abandon(&claim1.token).await.unwrap();
    let claim2 = coord
        .acquire("w2".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    assert_eq!(claim2.token.run_id, run1 + 1);
    assert_eq!(claim2.checkpoint, None);

    // 2. Repeat: lets active worker finish, coalescing multiple Repeat submits into one follow-up run.
    coord
        .submit(task.clone(), SubmitPolicy::Repeat)
        .await
        .unwrap();
    coord
        .submit(task.clone(), SubmitPolicy::Repeat)
        .await
        .unwrap();
    let hb2 = coord.heartbeat(&claim2.token, None).await.unwrap();
    assert!(matches!(hb2, HeartbeatOutcome::Renewed { .. }));

    coord.complete(&claim2.token, None).await.unwrap();
    let claim3 = coord
        .acquire("w3".into(), LifecycleCapabilities::default())
        .await
        .unwrap();
    assert_eq!(claim3.token.run_id, run1 + 2);
    assert_eq!(claim3.checkpoint, None);

    coord.complete(&claim3.token, None).await.unwrap();
    coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_and_lease_detach_vs_drop() {
    let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
    let db = SqliteEntityStore::memory().await.unwrap();
    let store = Arc::new(db.lifecycle_builder().build().await.unwrap());
    let coord =
        DurableLifecycleTaskCoordinator::start(store, clock, DurableLifecycleConfig::default())
            .await
            .unwrap();

    let t1 = init_task("inc1");
    let k1 = t1.key();
    let run1 = coord.submit(t1, SubmitPolicy::Idempotent).await.unwrap();
    coord.cancel(&k1).await.unwrap();
    let rec1 = coord.get_task(&k1).await.unwrap().unwrap();
    assert!(matches!(rec1.state, LifecycleTaskState::Cancelled { .. }));
    assert!(coord.ack_terminal(&k1, run1).await.unwrap());

    // Detach keeps lease Running; Drop without detach abandons back to Pending.
    let t2 = backfill_task("inc2", "dest-2");
    coord
        .submit(t2.clone(), SubmitPolicy::Idempotent)
        .await
        .unwrap();
    let lease = LifecycleTaskLease::acquire(
        coord.clone(),
        "w-inproc".into(),
        LifecycleCapabilities::default(),
    )
    .await
    .unwrap();
    let token = lease.detach();
    assert_eq!(coord.stats().await.unwrap().in_flight_tasks, 1);

    let reattached = LifecycleTaskLease::reattach(coord.clone(), &token)
        .await
        .unwrap();
    drop(reattached);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let stats = coord.stats().await.unwrap();
    assert_eq!(stats.in_flight_tasks, 0);
    assert_eq!(stats.pending_tasks, 1);
    assert_eq!(stats.abandoned_tasks, 1);

    coord.shutdown().await.unwrap();
}

#[tokio::test]
async fn migration_per_incarnation_phases_surface_destination_on_refresh_lease() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = Arc::new(db.source_builder().build().await.unwrap());
    let views = Arc::new(db.view_builder().build().await.unwrap());

    let catalog = CatalogManager::new(CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new([SourceEntityType {
            id: "Product".into(),
        }])),
        relationships: Arc::new(InMemoryRelationshipStore::new([])),
        views: Arc::new(InMemoryViewDefinitionStore::new([ViewDefinition {
            id: "ProductView".into(),
            root_entity_type: "Product".into(),
            dependencies: Vec::new(),
            stability_period: 0,
            max_latency: 0,
        }])),
    })
    .await
    .unwrap();

    let projects = Arc::new(InMemoryProjectStore::new([Project {
        id: "p1".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([(
            "ProductView".into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(
                    "main".into(),
                    ViewInstanceState::Migrating {
                        current: IncarnationState {
                            incarnation: "inc1".into(),
                            phase: IncarnationPhase::Ready {
                                destination: "es-1/prod_inc1".into(),
                            },
                        },
                        target: IncarnationState {
                            incarnation: "inc2".into(),
                            phase: IncarnationPhase::Initializing,
                        },
                    },
                )]),
            },
        )]),
    }]));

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

    let demand_coord = BoundedHorizonCoordinator::start(
        tdeps,
        BoundedHorizonConfig {
            periodic_reconcile_interval: None,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    engine
        .ingest_change(&Change {
            entity: EntityRef {
                project_id: "p1".into(),
                entity_type: "Product".into(),
                entity_id: "prod-1".into(),
            },
            changed_at: 100,
            metadata: ChangeMetadata::new(),
        })
        .await
        .unwrap();

    clock.set(110);
    demand_coord.notify_clock_advanced();

    let lease = demand_coord
        .acquire_refresh(RefreshCapabilities::default())
        .await
        .unwrap();
    assert_eq!(lease.incarnation.as_ref(), "inc1");
    assert_eq!(lease.destination.as_ref(), "es-1/prod_inc1");
    let vk = lease.items[0].entity.clone();
    lease.complete(&[(vk, 111)]).await.unwrap();

    demand_coord.shutdown().await.unwrap();
}
