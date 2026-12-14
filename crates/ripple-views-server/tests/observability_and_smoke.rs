use reqwest::StatusCode;
use ripple_views_server::ServerConfig;
use serde_json::Value;
use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use tempfile::tempdir;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

#[tokio::test]
async fn example_catalog_and_binary_sigint_smoke_test() {
    let root = repo_root();
    let examples_dir = root.join("examples");
    let config_path = examples_dir.join("server.toml");

    // 1. Verify checked-in examples/server.toml parses and validates.
    let parsed = ServerConfig::from_toml_file(&config_path).unwrap();
    assert_eq!(parsed.observability.service_name, "ripple-views-server");
    assert_eq!(parsed.observability.node_id.as_deref(), Some("local-1"));

    // 2. Boot the compiled binary against examples/ and a temporary SQLite data_dir.
    let data_dir = tempdir().unwrap();
    let http_addr = free_addr();
    let grpc_addr = free_addr();

    let mut child = Command::new(env!("CARGO_BIN_EXE_ripple-views-server"))
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "--data-dir",
            data_dir.path().to_str().unwrap(),
            "--catalog-dir",
            examples_dir.to_str().unwrap(),
            "--http-addr",
            &http_addr,
            "--grpc-addr",
            &grpc_addr,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn ripple-views-server");

    let http = reqwest::Client::new();
    let base = format!("http://{http_addr}");

    // 3. Poll /healthz until ready.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = http.get(format!("{base}/healthz")).send().await
            && resp.status() == StatusCode::OK
        {
            let body: Value = resp.json().await.unwrap();
            assert_eq!(body["status"], "ok");
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("timed out waiting for ripple-views-server /healthz");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 4. Verify /v1/catalog exposes the sample schema.
    let catalog_resp = http.get(format!("{base}/v1/catalog")).send().await.unwrap();
    assert_eq!(catalog_resp.status(), StatusCode::OK);
    let catalog: Value = catalog_resp.json().await.unwrap();
    let views = catalog["views"].as_array().unwrap();
    assert!(
        views
            .iter()
            .any(|v| v["id"] == "products-everything" && v["root_entity_type"] == "Product")
    );
    let rels = catalog["relationships"].as_array().unwrap();
    assert!(
        rels.iter()
            .any(|r| r["id"] == "category-parent" && r["recursive"] == true)
    );
    let source_types = catalog["source_types"].as_array().unwrap();
    for ty in ["Price", "Variant", "Product", "Store", "Category"] {
        assert!(
            source_types
                .iter()
                .any(|s| s["name"] == ty || s["id"] == ty || s == ty),
            "missing source type {ty} in {source_types:?}"
        );
    }

    // 5. Send SIGINT and confirm clean exit with status 0.
    let pid = child.id().to_string();
    let kill_status = Command::new("kill")
        .args(["-INT", &pid])
        .status()
        .expect("send SIGINT");
    assert!(kill_status.success());

    let exit_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(
                status.success(),
                "expected clean exit 0 on SIGINT, got {status:?}"
            );
            break;
        }
        if Instant::now() >= exit_deadline {
            let _ = child.kill();
            panic!("ripple-views-server did not exit within 5s of SIGINT");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(feature = "opentelemetry")]
mod otel_tests {
    use super::*;
    use opentelemetry::{Context, Key};
    use opentelemetry_sdk::{
        error::OTelSdkResult,
        metrics::{
            PeriodicReader, SdkMeterProvider, Temporality, data::ResourceMetrics,
            exporter::PushMetricExporter,
        },
        trace::{Sampler, SdkTracerProvider, Span, SpanData, SpanProcessor},
    };
    use ripple_views::model::{SourceClock, SystemWallClock, WallClock, WallClockSourceClock};
    use ripple_views_proto::ripple::v1::{
        self as proto, demand_worker_service_client::DemandWorkerServiceClient,
        lifecycle_worker_service_client::LifecycleWorkerServiceClient,
    };
    use ripple_views_server::{
        CatalogConfig, ObservabilityConfig, ObservabilityHandles, RippleServer, StorageMode,
        config::BatchLaneConfig, observability::build_resource,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;
    use tokio_stream::{StreamExt, wrappers::ReceiverStream};

    #[derive(Debug)]
    struct InMemorySpanProcessor(Arc<Mutex<Vec<SpanData>>>);

    impl SpanProcessor for InMemorySpanProcessor {
        fn on_start(&self, _span: &mut Span, _cx: &Context) {}
        fn on_end(&self, span: SpanData) {
            self.0.lock().unwrap().push(span);
        }
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct InMemoryMetricExporter(Arc<Mutex<Vec<String>>>);

    impl PushMetricExporter for InMemoryMetricExporter {
        async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
            let mut names = self.0.lock().unwrap();
            for scope in metrics.scope_metrics() {
                for metric in scope.metrics() {
                    names.push(metric.name().to_string());
                }
            }
            Ok(())
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    #[tokio::test]
    async fn opentelemetry_tracing_and_metrics_wire_up() {
        let obs_cfg = ObservabilityConfig {
            service_name: "ripple-test".into(),
            node_id: Some("node-42".into()),
            otlp_endpoint: None,
            metric_export_interval_ms: 60_000,
        };
        let resource = build_resource(&obs_cfg);
        assert_eq!(
            resource
                .get(&Key::new("service.name"))
                .map(|v| v.as_str().into_owned()),
            Some("ripple-test".to_string())
        );
        assert_eq!(
            resource
                .get(&Key::new("node.id"))
                .map(|v| v.as_str().into_owned()),
            Some("node-42".to_string())
        );
        assert!(resource.get(&Key::new("ripple.roles")).is_some());

        let spans = Arc::new(Mutex::new(Vec::new()));
        let tracer_provider = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_sampler(Sampler::AlwaysOn)
            .with_span_processor(InMemorySpanProcessor(spans.clone()))
            .build();

        let metric_names = Arc::new(Mutex::new(Vec::new()));
        let reader = PeriodicReader::builder(InMemoryMetricExporter(metric_names.clone()))
            .with_interval(Duration::from_secs(3600))
            .build();
        let meter_provider = SdkMeterProvider::builder()
            .with_resource(resource)
            .with_reader(reader)
            .build();

        let obs = ObservabilityHandles::from_providers(Some(tracer_provider), Some(meter_provider));

        let data_dir = tempdir().unwrap();
        let mut cfg = ServerConfig::default();
        cfg.storage.mode = StorageMode::Sqlite {
            data_dir: data_dir.path().to_path_buf(),
        };
        cfg.storage.source_batching.reads = Some(BatchLaneConfig {
            queue_capacity: 64,
            max_items: 32,
            max_in_flight: None,
            max_deferred: None,
            direct_threshold: None,
        });
        cfg.storage.source_batching.writes = Some(BatchLaneConfig {
            queue_capacity: 64,
            max_items: 32,
            max_in_flight: None,
            max_deferred: None,
            direct_threshold: None,
        });
        cfg.catalog = CatalogConfig::from_dir(repo_root().join("examples"));
        cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
        cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
        cfg.lifecycle.reconciler_drift_ms = 50;

        let wall_clock: Arc<dyn WallClock> = Arc::new(SystemWallClock);
        let source_clock: Arc<dyn SourceClock> =
            Arc::new(WallClockSourceClock::millis(wall_clock.clone()));
        let server = RippleServer::start_with_observability(cfg, wall_clock, source_clock, obs)
            .await
            .unwrap();
        let base = format!("http://{}", server.http_addr());
        let grpc_url = format!("http://{}", server.grpc_addr());
        let http = reqwest::Client::new();

        // Create project, enable view, and complete Initialize so demand is tracked.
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
                "{base}/v1/projects/shop/views/products-everything/instances/main/enable"
            ))
            .send()
            .await
            .unwrap()
            .status(),
            StatusCode::ACCEPTED
        );
        let mut lc = LifecycleWorkerServiceClient::connect(grpc_url.clone())
            .await
            .unwrap();
        let claim = lc
            .acquire(proto::AcquireLifecycleRequest {
                worker_id: "otel-test-worker".into(),
                project_ids: vec!["shop".into()],
                view_ids: vec!["products-everything".into()],
                allow_initialize: true,
                allow_backfill: false,
                allow_reclaim: false,
                wait_timeout_ms: Some(2_000),
            })
            .await
            .unwrap()
            .into_inner()
            .claim
            .expect("Initialize claim");
        lc.complete(proto::CompleteLifecycleRequest {
            token: claim.token,
            output_json: Some(r#"{"destination":"idx/products_1"}"#.into()),
        })
        .await
        .unwrap();

        // Wait briefly for reconciler to advance instance to Backfilling.
        for _ in 0..40 {
            let p: Value = http
                .get(format!("{base}/v1/projects/shop"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if p["project"]["views"]["products-everything"]["instances"]["main"]["current"]["phase"]
                ["Backfilling"]
                .is_object()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Ingest a valid change (writes to BatchedSourceEntityStore) and an unknown-project change.
        assert_eq!(
            http.post(format!("{base}/v1/changes"))
                .json(&json!({
                    "changes": [
                        {
                            "project_id": "shop",
                            "entity_type": "Price",
                            "entity_id": "p1",
                            "changed_at": 1700000000000u64
                        },
                        {
                            "project_id": "unknown-proj",
                            "entity_type": "Price",
                            "entity_id": "p2",
                            "changed_at": 1700000000000u64
                        }
                    ]
                }))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Pull the pending Price resolution lease and drop the stream so the lease
        // finishes and increments `ripple_views.tasks.leases_finished`.
        let mut demand = DemandWorkerServiceClient::connect(grpc_url).await.unwrap();
        let (tx, rx) = mpsc::channel(4);
        tx.send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Configure(
                proto::ResolveConfigure {
                    project_ids: vec!["shop".into()],
                    relationship_ids: vec!["variant-prices".into()],
                    max_batch_size: 16,
                },
            )),
        })
        .await
        .unwrap();
        let mut stream = demand
            .resolve_stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        tx.send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Pull(
                proto::PullWork {
                    request_id: "r1".into(),
                    wait_timeout_ms: 2_000,
                },
            )),
        })
        .await
        .unwrap();
        let msg = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            msg.payload,
            Some(proto::resolve_server_message::Payload::Assigned(
                proto::ResolveAssigned { batch: Some(_), .. }
            ))
        ));
        drop(tx);
        drop(stream);

        // Shutdown flushes tracer and meter providers.
        server.shutdown().await.unwrap();

        let recorded_spans = spans.lock().unwrap();
        assert!(
            recorded_spans
                .iter()
                .any(|s| s.name == "store.write_batch" || s.name == "store.read_batch"),
            "expected batched store spans, got: {:?}",
            recorded_spans
                .iter()
                .map(|s| s.name.as_ref())
                .collect::<Vec<_>>()
        );

        let recorded_metrics = metric_names.lock().unwrap();
        assert!(
            recorded_metrics
                .iter()
                .any(|m| m == "ripple_views.tasks.leases_finished"),
            "expected ripple_views.tasks.leases_finished metric after flush, got: {recorded_metrics:?}"
        );
    }
}
