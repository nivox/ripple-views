use async_trait::async_trait;
use reqwest::StatusCode;
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use ripple_views_worker_sdk::{
    BackfillTask, BatchOutcome, EntityRef, InitializeOutput, InitializeTask, LifecycleContext,
    LifecycleHandler, LifecycleSpec, ReclaimTask, RefreshBatch, RefreshContext, RefreshSpec,
    Refresher, ResolutionBatch, ResolutionContext, ResolveSpec, Resolver, ResolverRouter,
    ViewEntityRef, WorkerConfig, WorkerError, WorkerRuntime,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::tempdir;
use tokio::sync::Notify;

fn write_catalog(dir: &Path) -> CatalogConfig {
    std::fs::write(
        dir.join("source_types.json"),
        r#"{ "source_types": { "Price": {}, "Category": {}, "Product": {} } }"#,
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
                },
                "product_categories": {
                    "owner_type": "Product",
                    "related_type": "Category",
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
                        },
                        "category_dep": {
                            "input_type": "Category",
                            "path": ["product_categories"]
                        }
                    }
                }
            }
        }"#,
    )
    .unwrap();
    CatalogConfig::from_dir(dir)
}

fn base_server_config(data_dir: &Path, catalog: CatalogConfig) -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.storage.mode = StorageMode::Sqlite {
        data_dir: data_dir.to_path_buf(),
    };
    cfg.catalog = catalog;
    cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    cfg.lifecycle.reconciler_drift_ms = 50;
    cfg.lifecycle.default_acquire_wait_ms = 200;
    cfg.demand.drain_grace_ms = 300;
    cfg
}

async fn wait_for_project_state(
    http: &reqwest::Client,
    base: &str,
    project_id: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    for _ in 0..100 {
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

struct MapResolver {
    mapping: HashMap<String, Vec<String>>,
}

#[async_trait]
impl Resolver for MapResolver {
    async fn resolve(
        &self,
        batch: ResolutionBatch,
        ctx: &ResolutionContext,
    ) -> Result<BatchOutcome<EntityRef>, WorkerError> {
        let covered_through = ctx.capture_freshness().await?;
        for item in &batch.items {
            if let Some(targets) = self.mapping.get(&item.entity.entity_id) {
                ctx.emit_targets(&item.entity.entity_id, targets.clone())
                    .await?;
            }
        }
        ctx.flush_targets().await?;
        Ok(BatchOutcome::complete_all_resolution(
            &batch,
            covered_through,
        ))
    }
}

struct RecordingRefresher {
    refreshed: Arc<Mutex<Vec<(String, String)>>>,
    fail_ids: Vec<String>,
}

#[async_trait]
impl Refresher for RecordingRefresher {
    async fn refresh(
        &self,
        batch: RefreshBatch,
        ctx: &RefreshContext,
    ) -> Result<BatchOutcome<ViewEntityRef>, WorkerError> {
        let covered_through = ctx.capture_freshness().await?;
        let mut outcome = BatchOutcome::new();
        for item in &batch.items {
            if self.fail_ids.contains(&item.entity.entity_id) {
                outcome.fail(item.entity.clone(), "simulated refresh failure");
            } else {
                self.refreshed
                    .lock()
                    .unwrap()
                    .push((batch.destination.to_string(), item.entity.entity_id.clone()));
                outcome.complete(item.entity.clone(), covered_through);
            }
        }
        Ok(outcome)
    }
}

struct RecordingLifecycle {
    events: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl LifecycleHandler for RecordingLifecycle {
    async fn initialize(
        &self,
        task: InitializeTask,
        ctx: &LifecycleContext,
    ) -> Result<InitializeOutput, WorkerError> {
        let dest = format!("dest-{}-{}", task.project_id, task.incarnation);
        ctx.checkpoint_destination(&dest).await?;
        self.events.lock().unwrap().push(format!("init:{dest}"));
        Ok(InitializeOutput::new(dest))
    }

    async fn backfill(
        &self,
        task: BackfillTask,
        ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        ctx.checkpoint(json!({ "cursor": "done" })).await?;
        self.events
            .lock()
            .unwrap()
            .push(format!("backfill:{}", task.destination));
        Ok(())
    }

    async fn reclaim(&self, task: ReclaimTask, _ctx: &LifecycleContext) -> Result<(), WorkerError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("reclaim:{}", task.destination));
        Ok(())
    }
}

#[tokio::test]
async fn sdk_e2e_shared_stream_router_lifecycle_auth_and_mixed_settle() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());
    let mut server_cfg = base_server_config(&data_dir, catalog);
    server_cfg.auth.worker_tokens = Some(vec!["secret-worker-token".into()]);

    let server = RippleServer::start(server_cfg).await.unwrap();
    let base = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let refreshed = Arc::new(Mutex::new(Vec::new()));
    let lc_events = Arc::new(Mutex::new(Vec::new()));

    // Shared-stream ResolverRouter handling BOTH relationships on one ResolveStream!
    let router = ResolverRouter::new()
        .route(
            "product_prices",
            Arc::new(MapResolver {
                mapping: HashMap::from([("price-1".into(), vec!["prod-1".into()])]),
            }),
        )
        .route(
            "product_categories",
            Arc::new(MapResolver {
                mapping: HashMap::from([(
                    "cat-1".into(),
                    vec!["prod-2".into(), "prod-bad".into()],
                )]),
            }),
        );
    let rel_ids = router.relationship_ids();

    let worker_cfg = WorkerConfig::new(grpc_url)
        .with_auth_token("secret-worker-token")
        .with_worker_id("sdk-test-worker")
        .with_pull_wait_timeout(Duration::from_millis(200))
        .with_lifecycle_acquire_wait(Duration::from_millis(200));

    let worker = WorkerRuntime::builder(worker_cfg)
        .with_resolver(ResolveSpec::new(rel_ids).concurrency(2), Arc::new(router))
        .with_refresher(
            RefreshSpec::new(["ProductView"]).concurrency(2),
            Arc::new(RecordingRefresher {
                refreshed: refreshed.clone(),
                fail_ids: vec!["prod-bad".into()],
            }),
        )
        .with_lifecycle(
            LifecycleSpec::new(["ProductView"]).concurrency(1),
            Arc::new(RecordingLifecycle {
                events: lc_events.clone(),
            }),
        )
        .start()
        .unwrap();

    let http = reqwest::Client::new();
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

    // Wait for Initialize + Backfill via SDK lifecycle worker.
    wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "ready"
    })
    .await;

    // Ingest changes across BOTH relationships.
    assert_eq!(
        http.post(format!("{base}/v1/changes"))
            .json(&json!({
                "changes": [
                    { "project_id": "shop", "entity_type": "Price", "entity_id": "price-1", "changed_at": 100 },
                    { "project_id": "shop", "entity_type": "Category", "entity_id": "cat-1", "changed_at": 100 }
                ]
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Wait for both prod-1 and prod-2 to be refreshed, and prod-bad to be recorded as failed.
    for _ in 0..100 {
        let count = refreshed.lock().unwrap().len();
        if count >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let items = refreshed.lock().unwrap().clone();
    assert!(items.iter().any(|(_, id)| id == "prod-1"));
    assert!(items.iter().any(|(_, id)| id == "prod-2"));

    // Verify mixed settlement recorded prod-bad in /failed.
    let mut found_failed = false;
    for _ in 0..40 {
        let resp: Value = http
            .get(format!(
                "{base}/v1/projects/shop/failed?view_id=ProductView"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if resp["views"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["entity"]["entity_id"] == "prod-bad")
        {
            found_failed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(found_failed, "expected prod-bad to be recorded in /failed");

    // Trigger migration and verify Reclaim runs via SDK lifecycle worker.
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
    for _ in 0..400 {
        if lc_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("reclaim:"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        lc_events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("reclaim:"))
    );

    worker.shutdown().await;
    server.shutdown().await.unwrap();
}

struct PausableBackfillLifecycle {
    started: Arc<Notify>,
    resume: Arc<Notify>,
    completed: Arc<Notify>,
}

#[async_trait]
impl LifecycleHandler for PausableBackfillLifecycle {
    async fn initialize(
        &self,
        task: InitializeTask,
        ctx: &LifecycleContext,
    ) -> Result<InitializeOutput, WorkerError> {
        let dest = format!("dest-{}", task.incarnation);
        ctx.checkpoint_destination(&dest).await?;
        Ok(InitializeOutput::new(dest))
    }

    async fn backfill(
        &self,
        _task: BackfillTask,
        ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        ctx.checkpoint(json!({ "step": 1 })).await?;
        self.started.notify_one();
        self.resume.notified().await;
        // Ensure heartbeat/reattach succeeds after server restart before returning.
        for _ in 0..40 {
            if ctx.checkpoint(json!({ "step": 2 })).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.completed.notify_one();
        Ok(())
    }
}

#[tokio::test]
async fn sdk_lifecycle_in_memory_reattach_survives_server_restart() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());
    let server_cfg = base_server_config(&data_dir, catalog);

    let server = RippleServer::start(server_cfg.clone()).await.unwrap();
    let http_addr = server.http_addr();
    let grpc_addr = server.grpc_addr();
    let base = format!("http://{http_addr}");
    let grpc_url = format!("http://{grpc_addr}");

    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let completed = Arc::new(Notify::new());

    let worker = WorkerRuntime::builder(
        WorkerConfig::new(grpc_url)
            .with_lifecycle_acquire_wait(Duration::from_millis(150))
            .with_reconnect_initial_backoff(Duration::from_millis(50)),
    )
    .with_lifecycle(
        LifecycleSpec::new(["ProductView"]).concurrency(1),
        Arc::new(PausableBackfillLifecycle {
            started: started.clone(),
            resume: resume.clone(),
            completed: completed.clone(),
        }),
    )
    .start()
    .unwrap();

    let http = reqwest::Client::new();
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

    // Wait until Backfill has started and checkpointed.
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("backfill started");

    // Restart server on the exact same gRPC/HTTP addresses and data_dir!
    server.shutdown().await.unwrap();
    let mut cfg2 = server_cfg;
    cfg2.network.http_addr = http_addr;
    cfg2.network.grpc_addr = grpc_addr;
    let server2 = RippleServer::start(cfg2).await.unwrap();

    // Resume backfill; SDK should reattach in-memory and complete cleanly.
    resume.notify_one();
    tokio::time::timeout(Duration::from_secs(5), completed.notified())
        .await
        .expect("backfill completed after restart");

    wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "ready"
    })
    .await;

    worker.shutdown().await;
    server2.shutdown().await.unwrap();
}
