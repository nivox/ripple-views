//! TOML-loadable configuration for `ripple-views-lua-worker`.

use crate::error::LuaWorkerError;
use ripple_views_worker_sdk::WorkerConfig;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LuaWorkerConfig {
    pub worker: WorkerSection,
    #[serde(default)]
    pub http: HttpSection,
    #[serde(default)]
    pub filters: FilterSection,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerSection {
    pub script: PathBuf,
    #[serde(default = "default_demand_endpoints")]
    pub demand_endpoints: Vec<String>,
    #[serde(default)]
    pub lifecycle_endpoint: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub token_env: Option<String>,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub lua_path: Option<String>,
    #[serde(default)]
    pub lua_cpath: Option<String>,
    #[serde(default = "default_max_batch_size")]
    pub default_max_batch_size: u32,
    #[serde(default = "default_concurrency")]
    pub default_concurrency: usize,
    #[serde(default = "default_shutdown_grace_ms")]
    pub shutdown_grace_ms: u64,
    #[serde(default = "default_pull_wait_ms")]
    pub pull_wait_timeout_ms: u64,
    #[serde(default = "default_lifecycle_acquire_wait_ms")]
    pub lifecycle_acquire_wait_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HttpSection {
    #[serde(default = "default_http_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_http_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default = "default_batch_concurrency")]
    pub default_batch_concurrency: usize,
}

impl Default for HttpSection {
    fn default() -> Self {
        Self {
            timeout_ms: default_http_timeout_ms(),
            connect_timeout_ms: default_http_connect_timeout_ms(),
            user_agent: None,
            default_batch_concurrency: default_batch_concurrency(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FilterSection {
    #[serde(default)]
    pub project_ids: Vec<String>,
    #[serde(default)]
    pub only_relationships: Vec<String>,
    #[serde(default)]
    pub only_views: Vec<String>,
    #[serde(default = "default_true")]
    pub enable_resolvers: bool,
    #[serde(default = "default_true")]
    pub enable_refreshers: bool,
    #[serde(default = "default_true")]
    pub enable_lifecycle: bool,
}

impl Default for FilterSection {
    fn default() -> Self {
        Self {
            project_ids: Vec::new(),
            only_relationships: Vec::new(),
            only_views: Vec::new(),
            enable_resolvers: true,
            enable_refreshers: true,
            enable_lifecycle: true,
        }
    }
}

fn default_demand_endpoints() -> Vec<String> {
    vec!["http://127.0.0.1:50051".into()]
}
fn default_max_batch_size() -> u32 {
    64
}
fn default_concurrency() -> usize {
    4
}
fn default_shutdown_grace_ms() -> u64 {
    5_000
}
fn default_pull_wait_ms() -> u64 {
    5_000
}
fn default_lifecycle_acquire_wait_ms() -> u64 {
    5_000
}
fn default_http_timeout_ms() -> u64 {
    10_000
}
fn default_http_connect_timeout_ms() -> u64 {
    5_000
}
fn default_batch_concurrency() -> usize {
    8
}
fn default_true() -> bool {
    true
}

impl LuaWorkerConfig {
    pub fn from_script(script: PathBuf, endpoint: impl Into<String>) -> Self {
        let ep = endpoint.into();
        Self {
            worker: WorkerSection {
                script,
                demand_endpoints: vec![ep.clone()],
                lifecycle_endpoint: Some(ep),
                token: None,
                token_env: None,
                worker_id: None,
                lua_path: None,
                lua_cpath: None,
                default_max_batch_size: default_max_batch_size(),
                default_concurrency: default_concurrency(),
                shutdown_grace_ms: default_shutdown_grace_ms(),
                pull_wait_timeout_ms: default_pull_wait_ms(),
                lifecycle_acquire_wait_ms: default_lifecycle_acquire_wait_ms(),
            },
            http: HttpSection::default(),
            filters: FilterSection::default(),
        }
    }

    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self, LuaWorkerError> {
        let raw = std::fs::read_to_string(path.as_ref())?;
        toml::from_str(&raw).map_err(|e| LuaWorkerError::Config(format!("invalid TOML: {e}")))
    }

    pub fn resolve_auth_token(&self) -> Result<Option<String>, LuaWorkerError> {
        if let Some(tok) = &self.worker.token {
            return Ok(Some(tok.clone()));
        }
        if let Some(env_name) = &self.worker.token_env {
            let val = std::env::var(env_name).map_err(|_| {
                LuaWorkerError::Config(format!(
                    "worker.token_env {env_name:?} is not set in environment"
                ))
            })?;
            return Ok(Some(val));
        }
        Ok(None)
    }

    pub fn validate(&self) -> Result<(), LuaWorkerError> {
        if !self.worker.script.exists() {
            return Err(LuaWorkerError::Config(format!(
                "Lua script {:?} does not exist",
                self.worker.script
            )));
        }
        if self.worker.demand_endpoints.is_empty() && self.worker.lifecycle_endpoint.is_none() {
            return Err(LuaWorkerError::Config(
                "at least one demand_endpoint or lifecycle_endpoint must be configured".into(),
            ));
        }
        if self.worker.default_concurrency == 0 {
            return Err(LuaWorkerError::Config(
                "default_concurrency must be >= 1".into(),
            ));
        }
        let _ = self.resolve_auth_token()?;
        Ok(())
    }

    pub fn to_sdk_config(&self) -> Result<WorkerConfig, LuaWorkerError> {
        let mut sdk = WorkerConfig {
            demand_endpoints: self.worker.demand_endpoints.clone(),
            lifecycle_endpoint: self.worker.lifecycle_endpoint.clone(),
            worker_id: self
                .worker
                .worker_id
                .clone()
                .unwrap_or_else(|| format!("lua-worker-{}", Uuid::new_v4())),
            auth_token: self.resolve_auth_token()?,
            pull_wait_timeout: Duration::from_millis(self.worker.pull_wait_timeout_ms),
            lifecycle_acquire_wait: Duration::from_millis(self.worker.lifecycle_acquire_wait_ms),
            shutdown_grace: Duration::from_millis(self.worker.shutdown_grace_ms),
            ..WorkerConfig::new(
                self.worker
                    .demand_endpoints
                    .first()
                    .cloned()
                    .or_else(|| self.worker.lifecycle_endpoint.clone())
                    .unwrap_or_default(),
            )
        };
        sdk.demand_endpoints = self.worker.demand_endpoints.clone();
        sdk.lifecycle_endpoint = self.worker.lifecycle_endpoint.clone();
        sdk.validate()?;
        Ok(sdk)
    }
}
