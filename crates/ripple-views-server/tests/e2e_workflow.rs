use reqwest::StatusCode;
use ripple_views::{
    model::{
        EntityRef, ManualSourceClock, ManualWallClock, TimestampUnit, ViewEntityRef, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::EntityStateStore,
};
use ripple_views_proto::ripple::v1::{
    self as proto, demand_worker_service_client::DemandWorkerServiceClient,
    lifecycle_worker_service_client::LifecycleWorkerServiceClient,
};
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Code, Request, metadata::MetadataValue};

fn write_catalog(dir: &Path) -> CatalogConfig {
    std::fs::write(
        dir.join("source_types.json"),
        r#"{ "source_types": { "Price": {}, "Product": {} } }"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("relationships.json"),
        r#"{
            "relationships": {
                "product_prices": {
                    "owner_type": "Product",
                    "related_type": "Price",
                    "recursive": false
                }
            }
        }"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("views.json"),
        r#"{
            "views": {
                "ProductView": {
                    "root_entity_type": "Product",
                    "stability_period": 0,
                    "max_latency": 0,
                    "dependencies": {
                        "price_dep": {
                            "input_type": "Price",
                            "path": ["product_prices"]
                        }
                    }
                }
            }
        }"#,
    )
    .unwrap();
    CatalogConfig::from_dir(dir)
}

fn base_config(data_dir: &Path, catalog: CatalogConfig) -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.storage.mode = StorageMode::Sqlite {
        data_dir: data_dir.to_path_buf(),
    };
    cfg.catalog = catalog;
    cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    cfg.lifecycle.reconciler_drift_ms = 50;
    cfg.lifecycle.default_acquire_wait_ms = 200;
    cfg.demand.drain_grace_ms = 200;
    cfg
}

fn with_bearer<T>(msg: T, token: &str) -> Request<T> {
    let mut req = Request::new(msg);
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );
    req
}

async fn wait_for_project_state(
    http: &reqwest::Client,
    base: &str,
    project_id: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    for _ in 0..80 {
        let resp = http
            .get(format!("{base}/v1/projects/{project_id}"))
            .send()
            .await
            .unwrap();
        if resp.status() == StatusCode::OK {
            let body: Value = resp.json().await.unwrap();
            if predicate(&body["project"]) {
                return body["project"].clone();
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for project {project_id} state");
}

#[tokio::test]
async fn e2e_happy_path_migration_reclamation_and_project_deletion() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());
    let mut cfg = base_config(&data_dir, catalog);
    cfg.gc.retention_ttl_secs = 1;
    cfg.gc.sweep_interval_secs = 1;

    let wall_clock = Arc::new(ManualWallClock::new(WallTime(10_000)));
    let source_clock = Arc::new(ManualSourceClock::new(500, TimestampUnit::Millis));
    let server = RippleServer::start_with_clocks(cfg, wall_clock.clone(), source_clock)
        .await
        .unwrap();
    let base = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let http = reqwest::Client::new();
    let mut lc_client = LifecycleWorkerServiceClient::connect(grpc_url.clone())
        .await
        .unwrap();
    let mut demand_client = DemandWorkerServiceClient::connect(grpc_url).await.unwrap();

    // 1. Onboard project & enable view instance via REST.
    assert_eq!(
        http.post(format!("{base}/v1/projects"))
            .json(&json!({ "project_id": "shop" }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    assert_eq!(
        http.post(format!(
            "{base}/v1/projects/shop/views/ProductView/instances/main/enable"
        ))
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::ACCEPTED
    );

    // External lifecycle worker completes Initialize (with checkpoint) and Backfill.
    let init_claim = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .expect("expected Initialize claim");
    let init_token = init_claim.token.clone().unwrap();
    lc_client
        .heartbeat(proto::HeartbeatLifecycleRequest {
            token: Some(init_token.clone()),
            checkpoint_json: Some(r#"{"destination":"dest-1"}"#.into()),
        })
        .await
        .unwrap();
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: Some(init_token),
            output_json: Some(r#"{"destination":"dest-1"}"#.into()),
        })
        .await
        .unwrap();

    wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "refreshing"
            && p["views"]["ProductView"]["instances"]["main"]["current"]["destination"] == "dest-1"
    })
    .await;

    let bf_claim = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .expect("expected Backfill claim");
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: bf_claim.token,
            output_json: None,
        })
        .await
        .unwrap();

    let ready_proj = wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "ready"
    })
    .await;
    let inc1 = ready_proj["views"]["ProductView"]["instances"]["main"]["current"]["incarnation"]
        .as_str()
        .unwrap()
        .to_owned();

    // 2. Ingest multi-hop Price change via REST.
    assert_eq!(
        http.post(format!("{base}/v1/changes"))
            .json(&json!({
                "changes": [{
                    "project_id": "shop",
                    "entity_type": "Price",
                    "entity_id": "price-1",
                    "changed_at": 100
                }]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 3. Resolver stream: Configure -> PullWork -> ApplyResolutionTargets -> TargetsApplied -> SettleResolution.
    let (res_tx, res_rx) = mpsc::channel(16);
    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Configure(
                proto::ResolveConfigure {
                    relationship_ids: vec!["product_prices".into()],
                    project_ids: vec!["shop".into()],
                    max_batch_size: 16,
                },
            )),
        })
        .await
        .unwrap();
    let mut res_stream = demand_client
        .resolve_stream(ReceiverStream::new(res_rx))
        .await
        .unwrap()
        .into_inner();
    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "pull-res-1".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();

    let assigned = match res_stream.next().await.unwrap().unwrap().payload.unwrap() {
        proto::resolve_server_message::Payload::Assigned(a) => a.batch.expect("expected batch"),
        other => panic!("unexpected resolve message: {other:?}"),
    };
    assert_eq!(assigned.items.len(), 1);
    let src_entity = assigned.items[0].entity.clone().unwrap();

    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::ApplyTargets(
                proto::ApplyResolutionTargets {
                    lease_id: assigned.lease_id.clone(),
                    request_id: "apply-1".into(),
                    pages: vec![proto::ResolutionTargetPage {
                        source_entity_id: "price-1".into(),
                        target_entity_ids: vec!["prod-1".into()],
                    }],
                },
            )),
        })
        .await
        .unwrap();
    assert!(matches!(
        res_stream.next().await.unwrap().unwrap().payload,
        Some(proto::resolve_server_message::Payload::TargetsApplied(t)) if t.request_id == "apply-1"
    ));

    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Settle(
                proto::SettleResolution {
                    lease_id: assigned.lease_id,
                    completions: vec![proto::ResolutionCompletion {
                        entity: Some(src_entity),
                        covered_through_ms: 200,
                    }],
                    failures: vec![],
                },
            )),
        })
        .await
        .unwrap();
    assert!(matches!(
        res_stream.next().await.unwrap().unwrap().payload,
        Some(proto::resolve_server_message::Payload::Settled(_))
    ));
    drop(res_tx);

    // 4. Refresh stream: Configure -> PullWork (destination == dest-1) -> SettleRefresh.
    let (ref_tx, ref_rx) = mpsc::channel(16);
    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Configure(
                proto::RefreshConfigure {
                    view_ids: vec!["ProductView".into()],
                    project_ids: vec!["shop".into()],
                    max_batch_size: 16,
                },
            )),
        })
        .await
        .unwrap();
    let mut ref_stream = demand_client
        .refresh_stream(ReceiverStream::new(ref_rx))
        .await
        .unwrap()
        .into_inner();
    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "pull-ref-1".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();

    let ref_batch = match ref_stream.next().await.unwrap().unwrap().payload.unwrap() {
        proto::refresh_server_message::Payload::Assigned(a) => a.batch.expect("expected refresh"),
        other => panic!("unexpected refresh message: {other:?}"),
    };
    assert_eq!(ref_batch.destination, "dest-1");
    let view_entity = ref_batch.items[0].entity.clone().unwrap();

    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Settle(
                proto::SettleRefresh {
                    lease_id: ref_batch.lease_id,
                    completions: vec![proto::RefreshCompletion {
                        entity: Some(view_entity),
                        covered_through_ms: 200,
                    }],
                    failures: vec![],
                },
            )),
        })
        .await
        .unwrap();
    assert!(matches!(
        ref_stream.next().await.unwrap().unwrap().payload,
        Some(proto::refresh_server_message::Payload::Settled(_))
    ));
    drop(ref_tx);

    // 5. Trigger migration -> Initialize(dest-2) + Backfill -> FinalizingMigration ->
    // external Reclaim + housekeeper CleanupViewIncarnationEntities -> Active(Ready, dest-2).
    assert_eq!(
        http.post(format!(
            "{base}/v1/projects/shop/views/ProductView/instances/main/migrate"
        ))
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::ACCEPTED
    );

    let init2 = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: init2.token,
            output_json: Some(r#"{"destination":"dest-2"}"#.into()),
        })
        .await
        .unwrap();

    let bf2 = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: bf2.token,
            output_json: None,
        })
        .await
        .unwrap();

    let reclaim1 = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .expect("expected Reclaim claim");
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: reclaim1.token,
            output_json: None,
        })
        .await
        .unwrap();

    // Housekeeper automatically completes CleanupViewIncarnationEntities -> Active(Ready, dest-2).
    wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["status"] == "active"
            && p["views"]["ProductView"]["instances"]["main"]["current"]["destination"] == "dest-2"
    })
    .await;

    let views_db = SqliteEntityStore::open(data_dir.join("views.sqlite"))
        .await
        .unwrap();
    let views_store = views_db.view_builder().build().await.unwrap();
    assert!(
        views_store
            .read(&ViewEntityRef {
                project_id: "shop".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: Arc::from(inc1.as_str()),
                entity_id: "prod-1".into(),
            })
            .await
            .unwrap()
            .is_none()
    );

    // 6. Disable -> Reclaim + Cleanup -> auto-removed from Project.views; then DELETE project ->
    // housekeeper CleanupProjectEntities -> 404 & both sources.sqlite / views.sqlite purged.
    assert_eq!(
        http.post(format!(
            "{base}/v1/projects/shop/views/ProductView/instances/main/disable"
        ))
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::ACCEPTED
    );
    let reclaim2 = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "lc-1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(2_000),
        })
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    lc_client
        .complete(proto::CompleteLifecycleRequest {
            token: reclaim2.token,
            output_json: None,
        })
        .await
        .unwrap();

    wait_for_project_state(&http, &base, "shop", |p| {
        p["views"].as_object().unwrap().is_empty()
    })
    .await;

    assert_eq!(
        http.delete(format!("{base}/v1/projects/shop"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );

    // Wait for housekeeper CleanupProjectEntities + reconciler hard-delete.
    let mut deleted = false;
    for _ in 0..80 {
        let resp = http
            .get(format!("{base}/v1/projects/shop"))
            .send()
            .await
            .unwrap();
        if resp.status() == StatusCode::NOT_FOUND {
            deleted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        deleted,
        "project should be hard-deleted after CleanupProjectEntities"
    );

    let sources_db = SqliteEntityStore::open(data_dir.join("sources.sqlite"))
        .await
        .unwrap();
    let sources_store = sources_db.source_builder().build().await.unwrap();
    assert!(
        sources_store
            .read(&EntityRef {
                project_id: "shop".into(),
                entity_type: "Price".into(),
                entity_id: "price-1".into(),
            })
            .await
            .unwrap()
            .is_none()
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_fault_tolerance_watchdog_mixed_settle_reattach_and_worker_auth() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());

    let mut cfg = base_config(&data_dir, catalog.clone());
    cfg.auth.worker_tokens = Some(vec!["worker-secret".into()]);
    cfg.demand.lease_timeout_ms = 250;

    let server = RippleServer::start(cfg.clone()).await.unwrap();
    let base = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let http = reqwest::Client::new();
    let mut lc_client = LifecycleWorkerServiceClient::connect(grpc_url.clone())
        .await
        .unwrap();

    // 1. Worker auth rejects missing/wrong token with UNAUTHENTICATED.
    let unauth_err = lc_client
        .acquire(proto::AcquireLifecycleRequest {
            worker_id: "w1".into(),
            project_ids: vec![],
            view_ids: vec![],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            wait_timeout_ms: Some(50),
        })
        .await
        .unwrap_err();
    assert_eq!(unauth_err.code(), Code::Unauthenticated);

    // 2. Bounded long-poll Acquire timeout returns claim: None.
    let empty_claim = lc_client
        .acquire(with_bearer(
            proto::AcquireLifecycleRequest {
                worker_id: "w1".into(),
                project_ids: vec![],
                view_ids: vec![],
                allow_initialize: true,
                allow_backfill: true,
                allow_reclaim: true,
                wait_timeout_ms: Some(40),
            },
            "worker-secret",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(empty_claim.claim.is_none());

    // 3. Create project, enable view, complete Initialize, acquire Backfill + heartbeat checkpoint,
    // then restart server mid-backfill and verify Reattach!
    http.post(format!("{base}/v1/projects"))
        .json(&json!({ "project_id": "shop" }))
        .send()
        .await
        .unwrap();
    http.post(format!(
        "{base}/v1/projects/shop/views/ProductView/instances/main/enable"
    ))
    .send()
    .await
    .unwrap();

    let init_claim = lc_client
        .acquire(with_bearer(
            proto::AcquireLifecycleRequest {
                worker_id: "w1".into(),
                project_ids: vec![],
                view_ids: vec![],
                allow_initialize: true,
                allow_backfill: true,
                allow_reclaim: true,
                wait_timeout_ms: Some(2_000),
            },
            "worker-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    lc_client
        .complete(with_bearer(
            proto::CompleteLifecycleRequest {
                token: init_claim.token,
                output_json: Some(r#"{"destination":"dest-1"}"#.into()),
            },
            "worker-secret",
        ))
        .await
        .unwrap();

    let bf_claim = lc_client
        .acquire(with_bearer(
            proto::AcquireLifecycleRequest {
                worker_id: "w1".into(),
                project_ids: vec![],
                view_ids: vec![],
                allow_initialize: true,
                allow_backfill: true,
                allow_reclaim: true,
                wait_timeout_ms: Some(2_000),
            },
            "worker-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    let bf_token = bf_claim.token.clone().unwrap();
    lc_client
        .heartbeat(with_bearer(
            proto::HeartbeatLifecycleRequest {
                token: Some(bf_token.clone()),
                checkpoint_json: Some(r#"{"page":42}"#.into()),
            },
            "worker-secret",
        ))
        .await
        .unwrap();

    // Restart server cleanly against the same data_dir.
    server.shutdown().await.unwrap();
    let server2 = RippleServer::start(cfg).await.unwrap();
    let base2 = format!("http://{}", server2.http_addr());
    let grpc_url2 = format!("http://{}", server2.grpc_addr());

    let mut lc_client2 = LifecycleWorkerServiceClient::connect(grpc_url2.clone())
        .await
        .unwrap();
    let mut demand_client2 = DemandWorkerServiceClient::connect(grpc_url2).await.unwrap();

    // Worker reattaches, sees persisted checkpoint {"page":42}, and completes Backfill!
    let reattached = lc_client2
        .reattach(with_bearer(
            proto::ReattachLifecycleRequest {
                token: Some(bf_token),
            },
            "worker-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .claim
        .unwrap();
    assert_eq!(
        reattached.checkpoint_json.as_deref(),
        Some(r#"{"page":42}"#)
    );
    lc_client2
        .complete(with_bearer(
            proto::CompleteLifecycleRequest {
                token: reattached.token,
                output_json: None,
            },
            "worker-secret",
        ))
        .await
        .unwrap();

    wait_for_project_state(&http, &base2, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "ready"
    })
    .await;

    // 4. Bounded PullWork timeout returns batch: None.
    let (res_tx, res_rx) = mpsc::channel(16);
    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Configure(
                proto::ResolveConfigure {
                    relationship_ids: vec![],
                    project_ids: vec![],
                    max_batch_size: 16,
                },
            )),
        })
        .await
        .unwrap();
    let mut res_stream = demand_client2
        .resolve_stream(with_bearer(ReceiverStream::new(res_rx), "worker-secret"))
        .await
        .unwrap()
        .into_inner();
    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "empty-pull".into(),
                    wait_timeout_ms: 40,
                },
            )),
        })
        .await
        .unwrap();
    assert!(matches!(
        res_stream.next().await.unwrap().unwrap().payload,
        Some(proto::resolve_server_message::Payload::Assigned(a)) if a.batch.is_none()
    ));

    // 5. Unexpected disconnect mid-lease records durable FailureState ("worker disconnected") in /failed.
    http.post(format!("{base2}/v1/changes"))
        .json(&json!({
            "changes": [{
                "project_id": "shop",
                "entity_type": "Price",
                "entity_id": "price-disc",
                "changed_at": 100
            }]
        }))
        .send()
        .await
        .unwrap();
    res_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "pull-disc".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();
    let _assigned = res_stream.next().await.unwrap().unwrap();
    // Drop stream without settling -> unexpected disconnect!
    drop(res_tx);
    drop(res_stream);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let failed: Value = http
        .get(format!("{base2}/v1/projects/shop/failed"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(failed["sources"].as_array().unwrap().len(), 1);
    assert_eq!(
        failed["sources"][0]["failures"]["product_prices"]["last_error"],
        "worker disconnected"
    );

    // 6. Watchdog timeout & mixed RefreshStream settlement (1 settled + 1 failed).
    http.post(format!("{base2}/v1/changes"))
        .json(&json!({
            "changes": [
                { "project_id": "shop", "entity_type": "Product", "entity_id": "prod-ok", "changed_at": 100 },
                { "project_id": "shop", "entity_type": "Product", "entity_id": "prod-fail", "changed_at": 100 }
            ]
        }))
        .send()
        .await
        .unwrap();

    let (ref_tx, ref_rx) = mpsc::channel(16);
    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Configure(
                proto::RefreshConfigure {
                    view_ids: vec!["ProductView".into()],
                    project_ids: vec!["shop".into()],
                    max_batch_size: 16,
                },
            )),
        })
        .await
        .unwrap();
    let mut ref_stream = demand_client2
        .refresh_stream(with_bearer(ReceiverStream::new(ref_rx), "worker-secret"))
        .await
        .unwrap()
        .into_inner();
    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "pull-mixed".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();

    let ref_batch = match ref_stream.next().await.unwrap().unwrap().payload.unwrap() {
        proto::refresh_server_message::Payload::Assigned(a) => a.batch.unwrap(),
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(ref_batch.items.len(), 2);
    let ok_entity = ref_batch
        .items
        .iter()
        .find(|i| i.entity.as_ref().unwrap().entity_id == "prod-ok")
        .unwrap()
        .entity
        .clone()
        .unwrap();
    let fail_entity = ref_batch
        .items
        .iter()
        .find(|i| i.entity.as_ref().unwrap().entity_id == "prod-fail")
        .unwrap()
        .entity
        .clone()
        .unwrap();

    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Settle(
                proto::SettleRefresh {
                    lease_id: ref_batch.lease_id,
                    completions: vec![proto::RefreshCompletion {
                        entity: Some(ok_entity),
                        covered_through_ms: 200,
                    }],
                    failures: vec![proto::RefreshFailure {
                        entity: Some(fail_entity),
                        last_error: Some("dest write failed".into()),
                    }],
                },
            )),
        })
        .await
        .unwrap();
    assert!(matches!(
        ref_stream.next().await.unwrap().unwrap().payload,
        Some(proto::refresh_server_message::Payload::Settled(_))
    ));

    let failed_views: Value = http
        .get(format!(
            "{base2}/v1/projects/shop/failed?view_id=ProductView"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(failed_views["sources"].as_array().unwrap().is_empty());
    assert_eq!(failed_views["views"].as_array().unwrap().len(), 1);
    assert_eq!(
        failed_views["views"][0]["failure"]["last_error"],
        "dest write failed"
    );

    // Trigger watchdog timeout on a connected-but-silent stream.
    http.post(format!("{base2}/v1/changes"))
        .json(&json!({
            "changes": [{
                "project_id": "shop",
                "entity_type": "Product",
                "entity_id": "prod-timeout",
                "changed_at": 100
            }]
        }))
        .send()
        .await
        .unwrap();
    ref_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "pull-timeout".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();
    let _timeout_batch = ref_stream.next().await.unwrap().unwrap();
    // Stay connected and silent past lease_timeout_ms (250ms) -> server emits DEADLINE_EXCEEDED.
    let err_msg = tokio::time::timeout(Duration::from_secs(2), ref_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        err_msg.payload,
        Some(proto::refresh_server_message::Payload::Error(e)) if e.code == "DEADLINE_EXCEEDED"
    ));

    drop(ref_tx);
    drop(ref_stream);
    server2.shutdown().await.unwrap();
}
