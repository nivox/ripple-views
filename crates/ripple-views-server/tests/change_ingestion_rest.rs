use reqwest::StatusCode;
use ripple_views::{
    config::MutableProjectStore,
    model::{
        Bounds, EntityRef, IncarnationPhase, IncarnationState, Project, ProjectStatus,
        ProjectViewConfig, ViewEntityRef, ViewInstanceState,
    },
    sqlite::SqliteEntityStore,
    store::{ConditionalWrite, EntityStateStore},
};
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};
use tempfile::tempdir;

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

async fn seed_ready_project(data_dir: &Path) {
    std::fs::create_dir_all(data_dir).unwrap();
    let db = SqliteEntityStore::open(data_dir.join("control.sqlite"))
        .await
        .unwrap();
    let store = db.project_builder().build().await.unwrap();
    let project = Project {
        id: "shop".into(),
        status: ProjectStatus::Active,
        views: BTreeMap::from([(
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
    };
    store
        .write(&ConditionalWrite::Put {
            expected: None,
            state: project,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn change_ingestion_durability_validation_auth_and_coalescing() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());
    seed_ready_project(&data_dir).await;

    let mut cfg = ServerConfig::default();
    cfg.storage.mode = StorageMode::Sqlite {
        data_dir: data_dir.clone(),
    };
    cfg.catalog = catalog;
    cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    cfg.auth.admin_tokens = Some(vec!["admin-tok".into()]);
    cfg.auth.ingest_tokens = Some(vec!["ingest-tok".into()]);
    cfg.ingest.max_batch_size = 4;

    let server = RippleServer::start(cfg).await.unwrap();
    let base = format!("http://{}", server.http_addr());
    let client = reqwest::Client::new();

    // Auth: missing token or admin token rejected with 401.
    let unauth = client
        .post(format!("{base}/v1/changes"))
        .json(&json!({ "changes": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let wrong_role = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("admin-tok")
        .json(&json!({ "changes": [] }))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_role.status(), StatusCode::UNAUTHORIZED);

    // Validation: missing changed_at, empty ID, malformed JSON -> 400; oversized batch -> 413.
    let missing_ts = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("ingest-tok")
        .json(&json!({
            "changes": [{ "project_id": "shop", "entity_type": "Price", "entity_id": "p1" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_ts.status(), StatusCode::BAD_REQUEST);

    let empty_id = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("ingest-tok")
        .json(&json!({
            "changes": [{ "project_id": "shop", "entity_type": "Price", "entity_id": "", "changed_at": 100 }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_id.status(), StatusCode::BAD_REQUEST);

    let malformed = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("ingest-tok")
        .header("content-type", "application/json")
        .body("{not-json")
        .send()
        .await
        .unwrap();
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);

    let oversized = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("ingest-tok")
        .json(&json!({
            "changes": [
                { "project_id": "shop", "entity_type": "Price", "entity_id": "1", "changed_at": 10 },
                { "project_id": "shop", "entity_type": "Price", "entity_id": "2", "changed_at": 10 },
                { "project_id": "shop", "entity_type": "Price", "entity_id": "3", "changed_at": 10 },
                { "project_id": "shop", "entity_type": "Price", "entity_id": "4", "changed_at": 10 },
                { "project_id": "shop", "entity_type": "Price", "entity_id": "5", "changed_at": 10 }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Valid multi-change batch (including unknown project no-op + out-of-order timestamps + metadata).
    let ok = client
        .post(format!("{base}/v1/changes"))
        .bearer_auth("ingest-tok")
        .json(&json!({
            "changes": [
                {
                    "project_id": "shop",
                    "entity_type": "Price",
                    "entity_id": "price-1",
                    "changed_at": 200,
                    "metadata": { "region": "eu" }
                },
                {
                    "project_id": "shop",
                    "entity_type": "Price",
                    "entity_id": "price-1",
                    "changed_at": 100
                },
                {
                    "project_id": "shop",
                    "entity_type": "Product",
                    "entity_id": "prod-1",
                    "changed_at": 150
                },
                {
                    "project_id": "unknown-proj",
                    "entity_type": "Price",
                    "entity_id": "x",
                    "changed_at": 100
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let body: Value = ok.json().await.unwrap();
    assert_eq!(body["accepted"], 4);

    // Verify immediate DemandObserver wakeup in /v1/stats.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let stats: Value = client
        .get(format!("{base}/v1/stats"))
        .bearer_auth("admin-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(stats["index"]["ready_sources"].as_u64().unwrap() >= 1);
    assert!(stats["index"]["ready_views"].as_u64().unwrap() >= 1);

    // Verify durable records in sources.sqlite & views.sqlite.
    let src_db = SqliteEntityStore::open(data_dir.join("sources.sqlite"))
        .await
        .unwrap();
    let src_store = src_db.source_builder().build().await.unwrap();
    let src_rec = src_store
        .read(&EntityRef {
            project_id: "shop".into(),
            entity_type: "Price".into(),
            entity_id: "price-1".into(),
        })
        .await
        .unwrap()
        .expect("source record persisted");
    let bounds = src_rec.state.impacts["product_prices"]
        .pending
        .values()
        .next()
        .copied()
        .unwrap();
    assert_eq!(
        bounds,
        Bounds {
            earliest: 100,
            latest: 200
        }
    );
    assert!(src_rec.state.metadata.get("region").is_some());

    let view_db = SqliteEntityStore::open(data_dir.join("views.sqlite"))
        .await
        .unwrap();
    let view_store = view_db.view_builder().build().await.unwrap();
    let view_rec = view_store
        .read(&ViewEntityRef {
            project_id: "shop".into(),
            view_id: "ProductView".into(),
            instance_id: "main".into(),
            incarnation: "inc1".into(),
            entity_id: "prod-1".into(),
        })
        .await
        .unwrap()
        .expect("view record persisted");
    assert_eq!(
        view_rec.state.pending_demand().unwrap().bounds,
        Bounds::at(150)
    );

    // Concurrent hot-key ingestion coalesces cleanly with zero errors.
    let mut joins = Vec::new();
    for i in 0..16u64 {
        let c = client.clone();
        let url = format!("{base}/v1/changes");
        joins.push(tokio::spawn(async move {
            let res = c
                .post(&url)
                .bearer_auth("ingest-tok")
                .json(&json!({
                    "changes": [{
                        "project_id": "shop",
                        "entity_type": "Product",
                        "entity_id": "hot-prod",
                        "changed_at": 1_000 + i
                    }]
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
        }));
    }
    for j in joins {
        j.await.unwrap();
    }
    let hot = view_store
        .read(&ViewEntityRef {
            project_id: "shop".into(),
            view_id: "ProductView".into(),
            instance_id: "main".into(),
            incarnation: "inc1".into(),
            entity_id: "hot-prod".into(),
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hot.state.pending_demand().unwrap().bounds,
        Bounds {
            earliest: 1_000,
            latest: 1_015
        }
    );

    server.shutdown().await.unwrap();
}
