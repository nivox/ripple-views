use reqwest::StatusCode;
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use serde_json::{Value, json};
use std::path::Path;
use tempfile::tempdir;

fn write_sample_catalog(dir: &Path) -> CatalogConfig {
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
                    "stability_period": 100,
                    "max_latency": 500,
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

fn test_config(
    data_dir: &Path,
    catalog: CatalogConfig,
    admin_tokens: Option<Vec<String>>,
) -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.storage.mode = StorageMode::Sqlite {
        data_dir: data_dir.to_path_buf(),
    };
    cfg.catalog = catalog;
    cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    cfg.auth.admin_tokens = admin_tokens;
    cfg
}

#[tokio::test]
async fn empty_token_list_fails_fast_at_startup() {
    let dir = tempdir().unwrap();
    let catalog = write_sample_catalog(dir.path());
    let cfg = test_config(&dir.path().join("data"), catalog, Some(vec![]));
    assert!(RippleServer::start(cfg).await.is_err());
}

#[tokio::test]
async fn control_plane_rest_auth_crud_lifecycle_and_restart_survival() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_sample_catalog(dir.path());
    let cfg = test_config(
        &data_dir,
        catalog.clone(),
        Some(vec!["secret-admin".into()]),
    );

    let server = RippleServer::start(cfg).await.unwrap();
    let base = format!("http://{}", server.http_addr());
    let client = reqwest::Client::new();

    // Separate SQLite files exist in data_dir.
    assert!(data_dir.join("control.sqlite").exists());
    assert!(data_dir.join("sources.sqlite").exists());
    assert!(data_dir.join("views.sqlite").exists());

    // /healthz and /readyz are always unauthenticated.
    let hz = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(hz.status(), StatusCode::OK);
    let rz = client.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(rz.status(), StatusCode::OK);

    // Admin routes reject missing or wrong Bearer token with 401.
    let unauth = client
        .get(format!("{base}/v1/catalog"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let wrong = client
        .get(format!("{base}/v1/catalog"))
        .bearer_auth("wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    // Valid token accesses catalog & stats.
    let cat: Value = client
        .get(format!("{base}/v1/catalog"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cat["epoch"], 1);
    assert_eq!(cat["views"].as_array().unwrap().len(), 1);

    let stats: Value = client
        .get(format!("{base}/v1/stats"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["lifecycle"]["pending_tasks"], 0);

    // Create projects + duplicate 409 + keyset pagination.
    let r = client
        .post(format!("{base}/v1/projects"))
        .bearer_auth("secret-admin")
        .json(&json!({ "project_id": "p1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::CREATED);

    let dup = client
        .post(format!("{base}/v1/projects"))
        .bearer_auth("secret-admin")
        .json(&json!({ "project_id": "p1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);

    let r2 = client
        .post(format!("{base}/v1/projects"))
        .bearer_auth("secret-admin")
        .json(&json!({ "project_id": "p2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::CREATED);

    let page1: Value = client
        .get(format!("{base}/v1/projects?limit=1"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page1["projects"].as_array().unwrap().len(), 1);
    assert_eq!(page1["projects"][0]["id"], "p1");
    assert_eq!(page1["next_after"], "p1");

    let page2: Value = client
        .get(format!("{base}/v1/projects?limit=1&after=p1"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page2["projects"][0]["id"], "p2");
    assert!(page2.get("next_after").is_none());

    // Unknown view returns 400; valid enable returns 202 and submits Initialize task.
    let bad_view = client
        .post(format!(
            "{base}/v1/projects/p1/views/NoSuchView/instances/main/enable"
        ))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_view.status(), StatusCode::BAD_REQUEST);

    let en = client
        .post(format!(
            "{base}/v1/projects/p1/views/ProductView/instances/main/enable"
        ))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(en.status(), StatusCode::ACCEPTED);

    // Migrating while Initializing returns 409; deleting project while active returns 409.
    let mig = client
        .post(format!(
            "{base}/v1/projects/p1/views/ProductView/instances/main/migrate"
        ))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(mig.status(), StatusCode::CONFLICT);

    let del_active = client
        .delete(format!("{base}/v1/projects/p1"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(del_active.status(), StatusCode::CONFLICT);

    // Wait briefly for reconciler to submit Initialize task and inspect via /v1/lifecycle/tasks.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let tasks: Value = client
        .get(format!(
            "{base}/v1/lifecycle/tasks?project_id=p1&kind=initialize"
        ))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1);

    // Disable absent instance on p2 returns 200 OK; delete p2 returns 202 Accepted (idempotent).
    let dis_p2 = client
        .post(format!(
            "{base}/v1/projects/p2/views/ProductView/instances/main/disable"
        ))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(dis_p2.status(), StatusCode::OK);

    let del_p2 = client
        .delete(format!("{base}/v1/projects/p2"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(del_p2.status(), StatusCode::ACCEPTED);
    let del_p2_again = client
        .delete(format!("{base}/v1/projects/p2"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(del_p2_again.status(), StatusCode::ACCEPTED);

    // Failed entities endpoint returns empty lists cleanly.
    let failed: Value = client
        .get(format!("{base}/v1/projects/p1/failed"))
        .bearer_auth("secret-admin")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(failed["sources"].as_array().unwrap().is_empty());
    assert!(failed["views"].as_array().unwrap().is_empty());

    // Shut down cleanly and reboot against the same data_dir with auth disabled (None).
    server.shutdown().await.unwrap();

    let cfg2 = test_config(&data_dir, catalog, None);
    let server2 = RippleServer::start(cfg2).await.unwrap();
    let base2 = format!("http://{}", server2.http_addr());

    let p1_after: Value = client
        .get(format!("{base2}/v1/projects/p1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p1_after["project"]["id"], "p1");
    assert_eq!(
        p1_after["project"]["views"]["ProductView"]["instances"]["main"]["status"],
        "active"
    );

    let tasks_after: Value = client
        .get(format!("{base2}/v1/lifecycle/tasks?project_id=p1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tasks_after["tasks"].as_array().unwrap().len(), 1);

    server2.shutdown().await.unwrap();
}
