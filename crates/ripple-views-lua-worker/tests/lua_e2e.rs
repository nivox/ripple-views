use axum::{
    Json, Router,
    extract::{Path as AxumPath, State},
    http::StatusCode as AxumStatus,
    routing::{delete, get, post, put},
};
use reqwest::StatusCode;
use ripple_views_lua_worker::{LuaWorker, LuaWorkerConfig};
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tempfile::tempdir;

#[derive(Default)]
struct MockExternalState {
    /// Upstream relations: (relationship_id, source_id) -> target_ids
    relations: HashMap<(String, String), Vec<String>>,
    /// Upstream product documents: product_id -> JSON
    products: HashMap<String, Value>,
    /// Provisioned destinations
    destinations: HashSet<String>,
    /// Reclaimed destinations
    reclaimed: Vec<String>,
    /// Materialized view documents: (destination, entity_id) -> JSON
    materialized: HashMap<(String, String), Value>,
}

async fn start_mock_http_api(
    state: Arc<Mutex<MockExternalState>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route(
            "/relations/{rel_id}",
            post(
                |State(st): State<Arc<Mutex<MockExternalState>>>,
                 AxumPath(rel_id): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    let ids = body["ids"].as_array().cloned().unwrap_or_default();
                    let guard = st.lock().unwrap();
                    let mut out = serde_json::Map::new();
                    for id_val in ids {
                        if let Some(id) = id_val.as_str() {
                            let targets = guard
                                .relations
                                .get(&(rel_id.clone(), id.to_owned()))
                                .cloned()
                                .unwrap_or_default();
                            out.insert(id.to_owned(), json!(targets));
                        }
                    }
                    Json(Value::Object(out))
                },
            ),
        )
        .route(
            "/products/{id}",
            get(
                |State(st): State<Arc<Mutex<MockExternalState>>>,
                 AxumPath(id): AxumPath<String>| async move {
                    let guard = st.lock().unwrap();
                    match guard.products.get(&id) {
                        Some(doc) => (AxumStatus::OK, Json(doc.clone())),
                        None => (AxumStatus::NOT_FOUND, Json(json!({ "error": "not found" }))),
                    }
                },
            ),
        )
        .route(
            "/destinations/{dest}",
            put(
                |State(st): State<Arc<Mutex<MockExternalState>>>,
                 AxumPath(dest): AxumPath<String>| async move {
                    st.lock().unwrap().destinations.insert(dest);
                    AxumStatus::CREATED
                },
            ),
        )
        .route(
            "/destinations/{dest}",
            delete(
                |State(st): State<Arc<Mutex<MockExternalState>>>,
                 AxumPath(dest): AxumPath<String>| async move {
                    let mut guard = st.lock().unwrap();
                    guard.destinations.remove(&dest);
                    guard.reclaimed.push(dest);
                    AxumStatus::NO_CONTENT
                },
            ),
        )
        .route(
            "/destinations/{dest}/docs",
            post(
                |State(st): State<Arc<Mutex<MockExternalState>>>,
                 AxumPath(dest): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    let mut guard = st.lock().unwrap();
                    if let Some(docs) = body["docs"].as_array() {
                        for doc in docs {
                            if let Some(id) = doc["id"].as_str() {
                                guard
                                    .materialized
                                    .insert((dest.clone(), id.to_owned()), doc.clone());
                            }
                        }
                    }
                    AxumStatus::OK
                },
            ),
        )
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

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

async fn wait_for_project_state(
    http: &reqwest::Client,
    base: &str,
    project_id: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Value {
    for _ in 0..400 {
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
async fn lua_worker_single_script_multi_handler_e2e_with_http_and_migration() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());

    let mock_state = Arc::new(Mutex::new(MockExternalState {
        relations: HashMap::from([
            (
                ("product_prices".into(), "price-1".into()),
                vec!["prod-1".into()],
            ),
            (
                ("product_categories".into(), "cat-1".into()),
                vec!["prod-2".into()],
            ),
        ]),
        products: HashMap::from([
            (
                "prod-1".into(),
                json!({ "id": "prod-1", "name": "Widget", "price": 1999 }),
            ),
            (
                "prod-2".into(),
                json!({ "id": "prod-2", "name": "Gadget", "price": 4999 }),
            ),
        ]),
        ..Default::default()
    }));
    let (mock_url, mock_handle) = start_mock_http_api(mock_state.clone()).await;

    // Write shared Lua helper module + multi-handler entrypoint script using named functions!
    std::fs::write(
        dir.path().join("helpers.lua"),
        format!(
            r#"
local M = {{}}

M.API_URL = {mock_url:?}

function M.entity_ids(items)
  local ids = {{}}
  for i, item in ipairs(items) do
    ids[i] = item.entity.entity_id
  end
  return ids
end

function M.resolve_via_api(rel_id, batch, ctx)
  local covered_through = ctx:capture_freshness()
  local resp = http.post(M.API_URL .. "/relations/" .. rel_id, {{
    json = {{ ids = M.entity_ids(batch.items) }},
  }})
  if not resp.ok then
    error("relation API failed with status " .. tostring(resp.status))
  end
  local mapping = resp:json()
  for _, item in ipairs(batch.items) do
    local sid = item.entity.entity_id
    ctx:emit_targets(sid, mapping[sid] or {{}})
  end
  return {{ covered_through_ms = covered_through }}
end

return M
"#
        ),
    )
    .unwrap();

    let script_path = dir.path().join("worker.lua");
    std::fs::write(
        &script_path,
        r#"
local ripple  = require("ripple")
local helpers = require("helpers")

ripple.on_init(function(info)
  log.info("lua vm initialized", { role = info.role, pool = info.pool })
end)

local function resolve_product_prices(batch, ctx)
  return helpers.resolve_via_api("product_prices", batch, ctx)
end

local function resolve_product_categories(batch, ctx)
  return helpers.resolve_via_api("product_categories", batch, ctx)
end

local function refresh_product_view(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local reqs = {}
  for i, item in ipairs(batch.items) do
    reqs[i] = {
      method = "GET",
      url = helpers.API_URL .. "/products/" .. item.entity.entity_id,
    }
  end
  local responses = http.batch(reqs, { concurrency = 4 })
  local docs = {}
  local completions = {}
  local failures = {}
  for i, item in ipairs(batch.items) do
    local id = item.entity.entity_id
    local r = responses[i]
    if r.ok then
      docs[#docs + 1] = r:json()
      completions[id] = covered_through
    else
      failures[id] = "fetch failed: " .. tostring(r.status or r.error)
    end
  end
  if #docs > 0 then
    local push = http.post(helpers.API_URL .. "/destinations/" .. batch.destination .. "/docs", {
      json = { docs = docs },
    })
    if not push.ok then
      error("destination push failed: " .. tostring(push.status))
    end
  end
  return { completions = completions, failures = failures }
end

local function init_product_view(task, ctx)
  local dest = "prod_" .. task.project_id .. "_" .. task.incarnation
  ctx:checkpoint_destination(dest)
  local resp = http.put(helpers.API_URL .. "/destinations/" .. dest)
  if not resp.ok then
    error("create destination failed: " .. tostring(resp.status))
  end
  return { destination = dest }
end

local function backfill_product_view(task, ctx)
  ctx:checkpoint({ status = "complete", dest = task.destination })
end

local function reclaim_product_view(task, ctx)
  local resp = http.delete(helpers.API_URL .. "/destinations/" .. task.destination)
  if not resp.ok then
    error("delete destination failed: " .. tostring(resp.status))
  end
end

-- Both relationships share ONE ResolveStream + ONE VM pool by default!
ripple.resolver("product_prices", resolve_product_prices)
ripple.resolver("product_categories", resolve_product_categories)
ripple.refresher("ProductView", refresh_product_view)
ripple.lifecycle("ProductView", {
  initialize = init_product_view,
  backfill = backfill_product_view,
  reclaim = reclaim_product_view,
})
"#,
    )
    .unwrap();

    let mut server_cfg = ServerConfig::default();
    server_cfg.storage.mode = StorageMode::Sqlite { data_dir };
    server_cfg.catalog = catalog;
    server_cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    server_cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    server_cfg.lifecycle.reconciler_drift_ms = 50;
    server_cfg.lifecycle.default_acquire_wait_ms = 200;

    let server = RippleServer::start(server_cfg).await.unwrap();
    let base = format!("http://{}", server.http_addr());
    let grpc_url = format!("http://{}", server.grpc_addr());

    let mut worker_cfg = LuaWorkerConfig::from_script(script_path, grpc_url);
    worker_cfg.worker.default_concurrency = 2;
    worker_cfg.worker.pull_wait_timeout_ms = 200;
    worker_cfg.worker.lifecycle_acquire_wait_ms = 200;
    let worker = LuaWorker::start(worker_cfg).unwrap();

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

    let ready = wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["current"]["phase"] == "ready"
    })
    .await;
    let dest1 = ready["views"]["ProductView"]["instances"]["main"]["current"]["destination"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(mock_state.lock().unwrap().destinations.contains(&dest1));

    // Ingest changes across both relationships!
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

    // Wait for both products to be materialized to the mock HTTP destination.
    for _ in 0..120 {
        let ready = {
            let guard = mock_state.lock().unwrap();
            guard
                .materialized
                .contains_key(&(dest1.clone(), "prod-1".into()))
                && guard
                    .materialized
                    .contains_key(&(dest1.clone(), "prod-2".into()))
        };
        if ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    {
        let guard = mock_state.lock().unwrap();
        assert_eq!(
            guard.materialized[&(dest1.clone(), "prod-1".into())]["name"],
            "Widget"
        );
        assert_eq!(
            guard.materialized[&(dest1.clone(), "prod-2".into())]["name"],
            "Gadget"
        );
    }

    // Trigger live migration -> Initialize(dest2) + Backfill + Reclaim(dest1).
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

    let migrated = wait_for_project_state(&http, &base, "shop", |p| {
        p["views"]["ProductView"]["instances"]["main"]["status"] == "active"
            && p["views"]["ProductView"]["instances"]["main"]["current"]["destination"] != dest1
    })
    .await;
    let dest2 = migrated["views"]["ProductView"]["instances"]["main"]["current"]["destination"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(dest1, dest2);
    assert!(mock_state.lock().unwrap().reclaimed.contains(&dest1));
    assert!(mock_state.lock().unwrap().destinations.contains(&dest2));

    worker.shutdown().await;
    server.shutdown().await.unwrap();
    mock_handle.abort();
}

#[tokio::test]
async fn lua_worker_filters_and_isolated_pool() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let catalog = write_catalog(dir.path());

    let mock_state = Arc::new(Mutex::new(MockExternalState {
        relations: HashMap::from([
            (
                ("product_prices".into(), "price-1".into()),
                vec!["prod-1".into()],
            ),
            (
                ("product_categories".into(), "cat-1".into()),
                vec!["prod-2".into()],
            ),
        ]),
        ..Default::default()
    }));
    let (mock_url, mock_handle) = start_mock_http_api(mock_state.clone()).await;

    let script_path = dir.path().join("filtered_worker.lua");
    std::fs::write(
        &script_path,
        format!(
            r#"
local ripple = require("ripple")
local API_URL = {mock_url:?}

local function make_resolver(rel_id)
  return function(batch, ctx)
    local covered_through = ctx:capture_freshness()
    local ids = {{}}
    for i, item in ipairs(batch.items) do ids[i] = item.entity.entity_id end
    local resp = http.post(API_URL .. "/relations/" .. rel_id, {{ json = {{ ids = ids }} }})
    if not resp.ok then error("failed: " .. tostring(resp.status)) end
    local mapping = resp:json()
    for _, item in ipairs(batch.items) do
      ctx:emit_targets(item.entity.entity_id, mapping[item.entity.entity_id] or {{}})
    end
    return {{ covered_through_ms = covered_through }}
  end
end

ripple.resolver("product_prices", {{ pool = "isolated", concurrency = 1 }}, make_resolver("product_prices"))
ripple.resolver("product_categories", make_resolver("product_categories"))
ripple.refresher("ProductView", function() error("should be filtered out") end)
ripple.lifecycle("ProductView", {{
  initialize = function() error("should be filtered out") end,
}})
"#
        ),
    )
    .unwrap();

    let mut server_cfg = ServerConfig::default();
    server_cfg.storage.mode = StorageMode::Sqlite { data_dir };
    server_cfg.catalog = catalog;
    server_cfg.network.http_addr = "127.0.0.1:0".parse().unwrap();
    server_cfg.network.grpc_addr = "127.0.0.1:0".parse().unwrap();
    let server = RippleServer::start(server_cfg).await.unwrap();
    let grpc_url = format!("http://{}", server.grpc_addr());

    let mut worker_cfg = LuaWorkerConfig::from_script(script_path, grpc_url);
    worker_cfg.filters.only_relationships = vec!["product_prices".into()];
    worker_cfg.filters.enable_refreshers = false;
    worker_cfg.filters.enable_lifecycle = false;
    worker_cfg.worker.pull_wait_timeout_ms = 100;

    let worker = LuaWorker::start(worker_cfg).unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    worker.shutdown().await;
    server.shutdown().await.unwrap();
    mock_handle.abort();
}
