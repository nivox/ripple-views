//! TOML-loadable `ServerConfig` with validation and sensible single-instance defaults.

use crate::error::ServerError;
use ripple_views::{
    batching::{BatchLimits, BatchingOptions, ReadBatchLimits},
    entities::{CoalescerConfig, GcConfig},
    model::MetadataLimits,
    sqlite::SqliteEntityStore,
    tasks::{BoundedHorizonConfig, DurableLifecycleConfig},
};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum StorageMode {
    Sqlite { data_dir: PathBuf },
    Memory,
}

impl Default for StorageMode {
    fn default() -> Self {
        Self::Sqlite {
            data_dir: PathBuf::from("./data"),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct BatchLaneConfig {
    pub queue_capacity: usize,
    pub max_items: usize,
    #[serde(default)]
    pub max_in_flight: Option<usize>,
    #[serde(default)]
    pub max_deferred: Option<usize>,
    #[serde(default)]
    pub direct_threshold: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ServerBatchingConfig {
    #[serde(default)]
    pub reads: Option<BatchLaneConfig>,
    #[serde(default)]
    pub writes: Option<BatchLaneConfig>,
}

impl ServerBatchingConfig {
    pub fn to_batching_options(self) -> BatchingOptions {
        let reads = self.reads.map(|cfg| {
            let mut limits = ReadBatchLimits::new(cfg.queue_capacity, cfg.max_items);
            if let Some(v) = cfg.max_in_flight {
                limits = limits.with_max_in_flight(v);
            }
            if let Some(v) = cfg.max_deferred {
                limits = limits.with_max_deferred(v);
            }
            if let Some(v) = cfg.direct_threshold {
                limits = limits.with_direct_threshold(v);
            }
            limits
        });
        let writes = self.writes.map(|cfg| {
            let mut limits = BatchLimits::new(cfg.queue_capacity, cfg.max_items);
            if let Some(v) = cfg.max_in_flight {
                limits = limits.with_max_in_flight(v);
            }
            if let Some(v) = cfg.max_deferred {
                limits = limits.with_max_deferred(v);
            }
            limits
        });
        BatchingOptions { reads, writes }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StorageConfig {
    #[serde(flatten, default)]
    pub mode: StorageMode,
    #[serde(default = "default_read_pool_size")]
    pub read_pool_size: usize,
    #[serde(default)]
    pub source_batching: ServerBatchingConfig,
    #[serde(default)]
    pub view_batching: ServerBatchingConfig,
}

fn default_read_pool_size() -> usize {
    SqliteEntityStore::DEFAULT_READ_POOL_SIZE
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            mode: StorageMode::default(),
            read_pool_size: default_read_pool_size(),
            source_batching: ServerBatchingConfig::default(),
            view_batching: ServerBatchingConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CatalogConfig {
    pub source_types: PathBuf,
    pub relationships: PathBuf,
    pub views: PathBuf,
}

impl CatalogConfig {
    pub fn from_dir(dir: impl AsRef<Path>) -> Self {
        let dir = dir.as_ref();
        Self {
            source_types: dir.join("source_types.json"),
            relationships: dir.join("relationships.json"),
            views: dir.join("views.json"),
        }
    }
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self::from_dir("./catalog")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetworkConfig {
    #[serde(default = "default_http_addr")]
    pub http_addr: SocketAddr,
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: SocketAddr,
}

fn default_http_addr() -> SocketAddr {
    "127.0.0.1:8080".parse().expect("valid default http_addr")
}

fn default_grpc_addr() -> SocketAddr {
    "127.0.0.1:50051".parse().expect("valid default grpc_addr")
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            http_addr: default_http_addr(),
            grpc_addr: default_grpc_addr(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AuthConfig {
    #[serde(default)]
    pub admin_tokens: Option<Vec<String>>,
    #[serde(default)]
    pub ingest_tokens: Option<Vec<String>>,
    #[serde(default)]
    pub worker_tokens: Option<Vec<String>>,
}

impl AuthConfig {
    pub fn validate(&self) -> Result<(), ServerError> {
        validate_token_list("auth.admin_tokens", self.admin_tokens.as_deref())?;
        validate_token_list("auth.ingest_tokens", self.ingest_tokens.as_deref())?;
        validate_token_list("auth.worker_tokens", self.worker_tokens.as_deref())?;
        Ok(())
    }
}

fn validate_token_list(name: &str, tokens: Option<&[String]>) -> Result<(), ServerError> {
    let Some(list) = tokens else {
        return Ok(());
    };
    if list.is_empty() {
        return Err(ServerError::Config(format!(
            "{name} must not be empty when configured (omit or set None to disable auth)"
        )));
    }
    if list.iter().any(|t| t.trim().is_empty()) {
        return Err(ServerError::Config(format!(
            "{name} must not contain empty or whitespace-only tokens"
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct IngestConfig {
    #[serde(default = "default_max_ingest_batch_size")]
    pub max_batch_size: usize,
}

fn default_max_ingest_batch_size() -> usize {
    1_000
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_batch_size: default_max_ingest_batch_size(),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct DemandServerConfig {
    #[serde(default = "default_lease_timeout_ms")]
    pub lease_timeout_ms: u64,
    #[serde(default = "default_drain_grace_ms")]
    pub drain_grace_ms: u64,
    #[serde(default = "default_max_pull_wait_ms")]
    pub max_pull_wait_ms: u64,
    #[serde(default = "default_max_in_flight_pulls")]
    pub max_in_flight_pulls_per_stream: usize,
    #[serde(default = "default_max_active_leases")]
    pub max_active_leases_per_stream: usize,
}

fn default_lease_timeout_ms() -> u64 {
    30_000
}
fn default_drain_grace_ms() -> u64 {
    5_000
}
fn default_max_pull_wait_ms() -> u64 {
    30_000
}
fn default_max_in_flight_pulls() -> usize {
    16
}
fn default_max_active_leases() -> usize {
    64
}

impl Default for DemandServerConfig {
    fn default() -> Self {
        Self {
            lease_timeout_ms: default_lease_timeout_ms(),
            drain_grace_ms: default_drain_grace_ms(),
            max_pull_wait_ms: default_max_pull_wait_ms(),
            max_in_flight_pulls_per_stream: default_max_in_flight_pulls(),
            max_active_leases_per_stream: default_max_active_leases(),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct LifecycleServerConfig {
    #[serde(default = "default_acquire_wait_ms")]
    pub default_acquire_wait_ms: u64,
    #[serde(default = "default_max_acquire_wait_ms")]
    pub max_acquire_wait_ms: u64,
    #[serde(default = "default_reconciler_drift_ms")]
    pub reconciler_drift_ms: u64,
    #[serde(default = "default_cleanup_batch_limit")]
    pub cleanup_batch_limit: usize,
    #[serde(default = "default_lifecycle_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    #[serde(default = "default_reattach_grace_ms")]
    pub reattach_grace_ms: u64,
    #[serde(default = "default_max_cas_retries")]
    pub max_cas_retries: usize,
}

fn default_acquire_wait_ms() -> u64 {
    5_000
}
fn default_max_acquire_wait_ms() -> u64 {
    30_000
}
fn default_reconciler_drift_ms() -> u64 {
    5_000
}
fn default_cleanup_batch_limit() -> usize {
    500
}
fn default_lifecycle_lease_ttl_ms() -> u64 {
    60_000
}
fn default_reattach_grace_ms() -> u64 {
    30_000
}
fn default_max_cas_retries() -> usize {
    16
}

impl Default for LifecycleServerConfig {
    fn default() -> Self {
        Self {
            default_acquire_wait_ms: default_acquire_wait_ms(),
            max_acquire_wait_ms: default_max_acquire_wait_ms(),
            reconciler_drift_ms: default_reconciler_drift_ms(),
            cleanup_batch_limit: default_cleanup_batch_limit(),
            lease_ttl_ms: default_lifecycle_lease_ttl_ms(),
            reattach_grace_ms: default_reattach_grace_ms(),
            max_cas_retries: default_max_cas_retries(),
        }
    }
}

impl LifecycleServerConfig {
    pub fn to_durable_config(self) -> DurableLifecycleConfig {
        DurableLifecycleConfig {
            lease_ttl: Duration::from_millis(self.lease_ttl_ms),
            reattach_grace: Duration::from_millis(self.reattach_grace_ms),
            max_cas_retries: self.max_cas_retries,
            ..Default::default()
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct GcServerConfig {
    #[serde(default = "default_gc_retention_ttl_secs")]
    pub retention_ttl_secs: u64,
    #[serde(default = "default_gc_sweep_interval_secs")]
    pub sweep_interval_secs: u64,
    #[serde(default = "default_gc_batch_limit")]
    pub batch_limit: usize,
}

fn default_gc_retention_ttl_secs() -> u64 {
    3_600
}
fn default_gc_sweep_interval_secs() -> u64 {
    60
}
fn default_gc_batch_limit() -> usize {
    256
}

impl Default for GcServerConfig {
    fn default() -> Self {
        Self {
            retention_ttl_secs: default_gc_retention_ttl_secs(),
            sweep_interval_secs: default_gc_sweep_interval_secs(),
            batch_limit: default_gc_batch_limit(),
        }
    }
}

impl GcServerConfig {
    pub fn to_gc_config(self) -> GcConfig {
        GcConfig {
            retention_ttl: Duration::from_secs(self.retention_ttl_secs),
            interval: Duration::from_secs(self.sweep_interval_secs),
            batch_limit: self.batch_limit,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    #[serde(default = "default_service_name")]
    pub service_name: String,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    #[serde(default = "default_metric_export_interval_ms")]
    pub metric_export_interval_ms: u64,
}

fn default_service_name() -> String {
    "ripple-views-server".to_string()
}

fn default_metric_export_interval_ms() -> u64 {
    60_000
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            service_name: default_service_name(),
            node_id: None,
            otlp_endpoint: None,
            metric_export_interval_ms: default_metric_export_interval_ms(),
        }
    }
}

impl ObservabilityConfig {
    pub fn validate(&self) -> Result<(), ServerError> {
        if self.service_name.trim().is_empty() {
            return Err(ServerError::Config(
                "observability.service_name must not be empty".into(),
            ));
        }
        if let Some(ep) = &self.otlp_endpoint
            && ep.trim().is_empty()
        {
            return Err(ServerError::Config(
                "observability.otlp_endpoint must not be empty when set".into(),
            ));
        }
        if self.metric_export_interval_ms < 100 {
            return Err(ServerError::Config(
                "observability.metric_export_interval_ms must be >= 100".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub catalog: CatalogConfig,
    #[serde(default)]
    pub network: NetworkConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub ingest: IngestConfig,
    #[serde(default)]
    pub demand: DemandServerConfig,
    #[serde(default)]
    pub lifecycle: LifecycleServerConfig,
    #[serde(default)]
    pub gc: GcServerConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
}

impl ServerConfig {
    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let raw = std::fs::read_to_string(path)?;
        Self::from_toml_str(&raw)
    }

    pub fn from_toml_str(raw: &str) -> Result<Self, ServerError> {
        let cfg: Self = toml::from_str(raw)
            .map_err(|e| ServerError::Config(format!("failed to parse TOML config: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ServerError> {
        self.auth.validate()?;
        self.observability.validate()?;
        if self.storage.read_pool_size == 0 {
            return Err(ServerError::Config(
                "storage.read_pool_size must be >= 1".into(),
            ));
        }
        if self.ingest.max_batch_size == 0 {
            return Err(ServerError::Config(
                "ingest.max_batch_size must be >= 1".into(),
            ));
        }
        if self.demand.max_in_flight_pulls_per_stream == 0 {
            return Err(ServerError::Config(
                "demand.max_in_flight_pulls_per_stream must be >= 1".into(),
            ));
        }
        if self.demand.max_active_leases_per_stream == 0 {
            return Err(ServerError::Config(
                "demand.max_active_leases_per_stream must be >= 1".into(),
            ));
        }
        Ok(())
    }

    pub fn coalescer_config(&self) -> CoalescerConfig {
        CoalescerConfig::default()
    }

    pub fn metadata_limits(&self) -> MetadataLimits {
        MetadataLimits::default()
    }

    pub fn bounded_horizon_config(&self) -> BoundedHorizonConfig {
        BoundedHorizonConfig::default()
    }
}
