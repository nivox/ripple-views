//! Unrestricted LuaJIT VM creation and built-in host modules (`http`, `env`, `json`, `log`).

use crate::{config::HttpSection, error::LuaWorkerError};
use futures_util::stream::{self, StreamExt};
use mlua::{Lua, LuaSerdeExt, Table, Value};
use std::{path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

/// Active cancellation token stored in Lua `app_data` during handler execution so in-flight
/// `http.*` requests abort immediately if a lease is lost or the worker shuts down.
#[derive(Clone, Default)]
pub(crate) struct ActiveCancelToken(pub Option<CancellationToken>);

#[derive(Clone)]
pub(crate) struct HttpRuntime {
    pub client: Arc<reqwest::Client>,
    pub rt_handle: tokio::runtime::Handle,
    pub default_batch_concurrency: usize,
}

impl HttpRuntime {
    pub fn new(
        cfg: &HttpSection,
        rt_handle: tokio::runtime::Handle,
    ) -> Result<Self, LuaWorkerError> {
        let mut builder = reqwest::Client::builder()
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .connect_timeout(Duration::from_millis(cfg.connect_timeout_ms));
        if let Some(ua) = &cfg.user_agent {
            builder = builder.user_agent(ua.clone());
        }
        let client = builder
            .build()
            .map_err(|e| LuaWorkerError::Config(format!("failed to build HTTP client: {e}")))?;
        Ok(Self {
            client: Arc::new(client),
            rt_handle,
            default_batch_concurrency: cfg.default_batch_concurrency.max(1),
        })
    }
}

/// Create an unrestricted LuaJIT VM with `package.path`/`package.cpath` configured and
/// `http`, `env`, `json`, `log` installed as both globals and `package.loaded` modules.
pub(crate) fn create_lua_vm(
    script_path: &Path,
    lua_path: Option<&str>,
    lua_cpath: Option<&str>,
    http_rt: HttpRuntime,
) -> Result<Lua, LuaWorkerError> {
    // Unrestricted LuaJIT VM so users can load native C modules (e.g. `lua-mongo`) and FFI.
    let lua = unsafe { Lua::unsafe_new() };
    lua.set_app_data(ActiveCancelToken(None));

    configure_package_paths(&lua, script_path, lua_path, lua_cpath)?;
    install_env_module(&lua)?;
    install_json_module(&lua)?;
    install_log_module(&lua)?;
    install_http_module(&lua, http_rt)?;

    Ok(lua)
}

fn configure_package_paths(
    lua: &Lua,
    script_path: &Path,
    lua_path: Option<&str>,
    lua_cpath: Option<&str>,
) -> Result<(), LuaWorkerError> {
    let package: Table = lua.globals().get("package")?;
    let script_dir = script_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let mut path_parts = Vec::new();
    if let Some(extra) = lua_path
        && !extra.trim().is_empty()
    {
        path_parts.push(extra.to_owned());
    }
    let dir_str = script_dir.to_string_lossy();
    path_parts.push(format!("{dir_str}/?.lua;{dir_str}/?/init.lua"));
    let existing_path: String = package.get("path").unwrap_or_default();
    if !existing_path.is_empty() {
        path_parts.push(existing_path);
    }
    package.set("path", path_parts.join(";"))?;

    if let Some(extra_cpath) = lua_cpath
        && !extra_cpath.trim().is_empty()
    {
        let existing_cpath: String = package.get("cpath").unwrap_or_default();
        let combined = if existing_cpath.is_empty() {
            extra_cpath.to_owned()
        } else {
            format!("{extra_cpath};{existing_cpath}")
        };
        package.set("cpath", combined)?;
    }

    Ok(())
}

fn register_module(lua: &Lua, name: &str, tbl: Table) -> Result<(), LuaWorkerError> {
    lua.globals().set(name, tbl.clone())?;
    let package: Table = lua.globals().get("package")?;
    let loaded: Table = package.get("loaded")?;
    loaded.set(name, tbl)?;
    Ok(())
}

fn install_env_module(lua: &Lua) -> Result<(), LuaWorkerError> {
    let tbl = lua.create_table()?;
    tbl.set(
        "get",
        lua.create_function(|_, (name, default): (String, Option<String>)| {
            Ok(std::env::var(&name).ok().or(default))
        })?,
    )?;
    tbl.set(
        "require",
        lua.create_function(|_, name: String| {
            std::env::var(&name).map_err(|_| {
                mlua::Error::RuntimeError(format!(
                    "required environment variable {name:?} is not set"
                ))
            })
        })?,
    )?;
    register_module(lua, "env", tbl)
}

fn install_json_module(lua: &Lua) -> Result<(), LuaWorkerError> {
    let tbl = lua.create_table()?;
    tbl.set("null", lua.null())?;
    tbl.set(
        "array",
        lua.create_function(|lua, t: Option<Table>| {
            let tbl = match t {
                Some(existing) => existing,
                None => lua.create_table()?,
            };
            tbl.set_metatable(Some(lua.array_metatable()));
            Ok(tbl)
        })?,
    )?;
    tbl.set(
        "encode",
        lua.create_function(|lua, val: Value| {
            let json_val: serde_json::Value = lua.from_value(val)?;
            serde_json::to_string(&json_val)
                .map_err(|e| mlua::Error::RuntimeError(format!("json.encode failed: {e}")))
        })?,
    )?;
    tbl.set(
        "decode",
        lua.create_function(|lua, raw: String| {
            let json_val: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| mlua::Error::RuntimeError(format!("json.decode failed: {e}")))?;
            lua.to_value(&json_val)
        })?,
    )?;
    register_module(lua, "json", tbl)
}

fn install_log_module(lua: &Lua) -> Result<(), LuaWorkerError> {
    let tbl = lua.create_table()?;
    for level in ["trace", "debug", "info", "warn", "error"] {
        let lvl = level;
        tbl.set(
            level,
            lua.create_function(move |lua, (msg, fields): (String, Option<Value>)| {
                let fields_str = fields
                    .and_then(|v| lua.from_value::<serde_json::Value>(v).ok())
                    .map(|v| v.to_string())
                    .unwrap_or_default();
                match lvl {
                    "trace" => tracing::trace!(lua_fields = %fields_str, "{msg}"),
                    "debug" => tracing::debug!(lua_fields = %fields_str, "{msg}"),
                    "info" => tracing::info!(lua_fields = %fields_str, "{msg}"),
                    "warn" => tracing::warn!(lua_fields = %fields_str, "{msg}"),
                    _ => tracing::error!(lua_fields = %fields_str, "{msg}"),
                }
                Ok(())
            })?,
        )?;
    }
    register_module(lua, "log", tbl)
}

struct ParsedHttpRequest {
    method: reqwest::Method,
    url: String,
    headers: Vec<(String, String)>,
    query: Vec<(String, String)>,
    body: Option<String>,
    json_body: Option<serde_json::Value>,
    timeout: Option<Duration>,
}

struct HttpResponseData {
    status: u16,
    ok: bool,
    headers: Vec<(String, String)>,
    body: String,
}

fn parse_http_request(
    lua: &Lua,
    default_method: Option<&str>,
    default_url: Option<String>,
    opts: Option<Table>,
) -> mlua::Result<ParsedHttpRequest> {
    let method_str: String = opts
        .as_ref()
        .and_then(|t| t.get::<Option<String>>("method").ok().flatten())
        .or_else(|| default_method.map(ToOwned::to_owned))
        .unwrap_or_else(|| "GET".into());
    let method =
        reqwest::Method::from_bytes(method_str.to_uppercase().as_bytes()).map_err(|e| {
            mlua::Error::RuntimeError(format!("invalid HTTP method {method_str:?}: {e}"))
        })?;

    let url = opts
        .as_ref()
        .and_then(|t| t.get::<Option<String>>("url").ok().flatten())
        .or(default_url)
        .ok_or_else(|| mlua::Error::RuntimeError("http request missing 'url'".into()))?;

    let mut headers = Vec::new();
    let mut query = Vec::new();
    let mut body = None;
    let mut json_body = None;
    let mut timeout = None;

    if let Some(t) = opts {
        if let Some(h_tbl) = t.get::<Option<Table>>("headers")? {
            for pair in h_tbl.pairs::<String, String>() {
                let (k, v) = pair?;
                headers.push((k, v));
            }
        }
        if let Some(q_tbl) = t.get::<Option<Table>>("query")? {
            for pair in q_tbl.pairs::<String, Value>() {
                let (k, v) = pair?;
                let vs = match v {
                    Value::String(s) => s.to_str()?.to_owned(),
                    Value::Integer(i) => i.to_string(),
                    Value::Number(n) => n.to_string(),
                    Value::Boolean(b) => b.to_string(),
                    other => format!("{other:?}"),
                };
                query.push((k, vs));
            }
        }
        if let Some(b) = t.get::<Option<String>>("body")? {
            body = Some(b);
        }
        let j_val: Value = t.get("json")?;
        if !matches!(j_val, Value::Nil) {
            let parsed: serde_json::Value = lua.from_value(j_val)?;
            json_body = Some(parsed);
        }
        if let Some(ms) = t.get::<Option<u64>>("timeout_ms")? {
            timeout = Some(Duration::from_millis(ms));
        }
    }

    Ok(ParsedHttpRequest {
        method,
        url,
        headers,
        query,
        body,
        json_body,
        timeout,
    })
}

async fn execute_http_request(
    client: &reqwest::Client,
    req: ParsedHttpRequest,
    cancel: Option<CancellationToken>,
) -> Result<HttpResponseData, String> {
    let mut builder = client.request(req.method, &req.url);
    if !req.query.is_empty() {
        builder = builder.query(&req.query);
    }
    for (k, v) in &req.headers {
        builder = builder.header(k.as_str(), v.as_str());
    }
    if let Some(j) = req.json_body {
        builder = builder.json(&j);
    } else if let Some(b) = req.body {
        builder = builder.body(b);
    }
    if let Some(t) = req.timeout {
        builder = builder.timeout(t);
    }

    let send_fut = async {
        let resp = builder.send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let ok = resp.status().is_success();
        let headers = resp
            .headers()
            .iter()
            .filter_map(|(k, v)| {
                v.to_str()
                    .ok()
                    .map(|vs| (k.as_str().to_owned(), vs.to_owned()))
            })
            .collect();
        let body = resp.text().await.map_err(|e| e.to_string())?;
        Ok(HttpResponseData {
            status,
            ok,
            headers,
            body,
        })
    };

    if let Some(token) = cancel {
        tokio::select! {
            _ = token.cancelled() => Err("request cancelled".into()),
            res = send_fut => res,
        }
    } else {
        send_fut.await
    }
}

fn response_to_lua_table(lua: &Lua, resp: HttpResponseData) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("status", resp.status)?;
    tbl.set("ok", resp.ok)?;
    tbl.set("body", resp.body)?;

    let headers_tbl = lua.create_table()?;
    for (k, v) in resp.headers {
        headers_tbl.set(k, v)?;
    }
    tbl.set("headers", headers_tbl)?;

    let json_fn = lua.create_function(|lua, self_tbl: Table| {
        let body: String = self_tbl.get("body")?;
        let val: serde_json::Value = serde_json::from_str(&body)
            .map_err(|e| mlua::Error::RuntimeError(format!("resp:json() decode failed: {e}")))?;
        lua.to_value(&val)
    })?;
    tbl.set("json", json_fn)?;

    Ok(tbl)
}

fn install_http_module(lua: &Lua, http_rt: HttpRuntime) -> Result<(), LuaWorkerError> {
    let tbl = lua.create_table()?;

    // http.request(opts)
    {
        let rt = http_rt.clone();
        tbl.set(
            "request",
            lua.create_function(move |lua, opts: Table| {
                let req = parse_http_request(lua, None, None, Some(opts))?;
                let cancel = lua
                    .app_data_ref::<ActiveCancelToken>()
                    .and_then(|c| c.0.clone());
                let resp = rt
                    .rt_handle
                    .block_on(execute_http_request(&rt.client, req, cancel))
                    .map_err(mlua::Error::RuntimeError)?;
                response_to_lua_table(lua, resp)
            })?,
        )?;
    }

    // http.get / post / put / patch / delete (url, opts?)
    for (name, method) in [
        ("get", "GET"),
        ("post", "POST"),
        ("put", "PUT"),
        ("patch", "PATCH"),
        ("delete", "DELETE"),
    ] {
        let rt = http_rt.clone();
        tbl.set(
            name,
            lua.create_function(move |lua, (url, opts): (String, Option<Table>)| {
                let req = parse_http_request(lua, Some(method), Some(url), opts)?;
                let cancel = lua
                    .app_data_ref::<ActiveCancelToken>()
                    .and_then(|c| c.0.clone());
                let resp = rt
                    .rt_handle
                    .block_on(execute_http_request(&rt.client, req, cancel))
                    .map_err(mlua::Error::RuntimeError)?;
                response_to_lua_table(lua, resp)
            })?,
        )?;
    }

    // http.batch(requests, opts?)
    {
        let rt = http_rt;
        tbl.set(
            "batch",
            lua.create_function(move |lua, (requests, opts): (Table, Option<Table>)| {
                let concurrency = opts
                    .and_then(|t| t.get::<Option<usize>>("concurrency").ok().flatten())
                    .unwrap_or(rt.default_batch_concurrency)
                    .max(1);
                let mut parsed = Vec::new();
                for (idx, item) in requests.sequence_values::<Table>().enumerate() {
                    let req = parse_http_request(lua, None, None, Some(item?))?;
                    parsed.push((idx, req));
                }
                let cancel = lua
                    .app_data_ref::<ActiveCancelToken>()
                    .and_then(|c| c.0.clone());
                let client = rt.client.clone();

                let mut results: Vec<(usize, Result<HttpResponseData, String>)> =
                    rt.rt_handle.block_on(async move {
                        stream::iter(parsed)
                            .map(|(idx, req)| {
                                let client = client.clone();
                                let cancel = cancel.clone();
                                async move {
                                    (idx, execute_http_request(&client, req, cancel).await)
                                }
                            })
                            .buffer_unordered(concurrency)
                            .collect()
                            .await
                    });
                results.sort_by_key(|(idx, _)| *idx);

                let out = lua.create_table_with_capacity(results.len(), 0)?;
                for (idx, res) in results {
                    match res {
                        Ok(resp) => out.set(idx + 1, response_to_lua_table(lua, resp)?)?,
                        Err(err) => {
                            let err_tbl = lua.create_table()?;
                            err_tbl.set("ok", false)?;
                            err_tbl.set("error", err)?;
                            out.set(idx + 1, err_tbl)?;
                        }
                    }
                }
                Ok(out)
            })?,
        )?;
    }

    register_module(lua, "http", tbl)
}
