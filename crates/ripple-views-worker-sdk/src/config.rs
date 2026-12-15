//! Configuration and capability specs for Ripple Views workers.

use crate::error::WorkerError;
use std::time::Duration;
use uuid::Uuid;

/// Runtime configuration shared by all worker loops in a [`crate::WorkerRuntime`].
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    /// Scheduler gRPC endpoints for `DemandWorkerService` (`ResolveStream`, `RefreshStream`).
    pub demand_endpoints: Vec<String>,
    /// Control-plane gRPC endpoint for `LifecycleWorkerService` (defaults to first demand endpoint).
    pub lifecycle_endpoint: Option<String>,
    /// Stable identifier sent in `AcquireLifecycleRequest.worker_id`.
    pub worker_id: String,
    /// Optional Bearer token matching server `auth.worker_tokens`.
    pub auth_token: Option<String>,
    /// Long-poll wait timeout sent in `PullWork`.
    pub pull_wait_timeout: Duration,
    /// Long-poll wait timeout sent in `AcquireLifecycleRequest`.
    pub lifecycle_acquire_wait: Duration,
    /// Grace period to finish in-flight work on graceful shutdown before neutral release.
    pub shutdown_grace: Duration,
    /// Initial reconnect backoff on stream/transport errors.
    pub reconnect_initial_backoff: Duration,
    /// Maximum reconnect backoff on stream/transport errors.
    pub reconnect_max_backoff: Duration,
    /// Auto-flush threshold (page count) for buffered `emit_targets` calls.
    pub target_flush_page_limit: usize,
    /// Auto-flush threshold (total target entity IDs) for buffered `emit_targets` calls.
    pub target_flush_id_limit: usize,
}

impl WorkerConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        let ep = endpoint.into();
        Self {
            demand_endpoints: vec![ep.clone()],
            lifecycle_endpoint: Some(ep),
            worker_id: format!("worker-{}", Uuid::new_v4()),
            auth_token: None,
            pull_wait_timeout: Duration::from_secs(5),
            lifecycle_acquire_wait: Duration::from_secs(5),
            shutdown_grace: Duration::from_secs(5),
            reconnect_initial_backoff: Duration::from_millis(200),
            reconnect_max_backoff: Duration::from_secs(10),
            target_flush_page_limit: 64,
            target_flush_id_limit: 512,
        }
    }

    pub fn with_demand_endpoints(mut self, endpoints: Vec<String>) -> Self {
        self.demand_endpoints = endpoints;
        self
    }

    pub fn with_lifecycle_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.lifecycle_endpoint = Some(endpoint.into());
        self
    }

    pub fn with_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        self.worker_id = worker_id.into();
        self
    }

    pub fn with_auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    pub fn with_pull_wait_timeout(mut self, timeout: Duration) -> Self {
        self.pull_wait_timeout = timeout;
        self
    }

    pub fn with_lifecycle_acquire_wait(mut self, timeout: Duration) -> Self {
        self.lifecycle_acquire_wait = timeout;
        self
    }

    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    pub fn with_reconnect_initial_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_initial_backoff = backoff;
        self
    }

    pub fn resolved_lifecycle_endpoint(&self) -> Option<&str> {
        self.lifecycle_endpoint
            .as_deref()
            .or_else(|| self.demand_endpoints.first().map(String::as_str))
    }

    pub fn validate(&self) -> Result<(), WorkerError> {
        if self.worker_id.trim().is_empty() {
            return Err(WorkerError::Config("worker_id must not be empty".into()));
        }
        if self.target_flush_page_limit == 0 || self.target_flush_id_limit == 0 {
            return Err(WorkerError::Config(
                "target flush limits must be greater than 0".into(),
            ));
        }
        crate::auth::BearerAuthInterceptor::new(self.auth_token.as_deref())?;
        Ok(())
    }
}

/// Capabilities and concurrency configuration for a `ResolveStream` worker registration.
#[derive(Clone, Debug)]
pub struct ResolveSpec {
    pub relationship_ids: Vec<String>,
    pub project_ids: Vec<String>,
    pub max_batch_size: u32,
    pub concurrency: usize,
}

impl Default for ResolveSpec {
    fn default() -> Self {
        Self {
            relationship_ids: Vec::new(),
            project_ids: Vec::new(),
            max_batch_size: 64,
            concurrency: 4,
        }
    }
}

impl ResolveSpec {
    pub fn new<I, S>(relationship_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            relationship_ids: relationship_ids.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    pub fn wildcard() -> Self {
        Self::default()
    }

    pub fn project_ids<I, S>(mut self, project_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.project_ids = project_ids.into_iter().map(Into::into).collect();
        self
    }

    pub fn max_batch_size(mut self, size: u32) -> Self {
        self.max_batch_size = size;
        self
    }

    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }
}

/// Capabilities and concurrency configuration for a `RefreshStream` worker registration.
#[derive(Clone, Debug)]
pub struct RefreshSpec {
    pub view_ids: Vec<String>,
    pub project_ids: Vec<String>,
    pub max_batch_size: u32,
    pub concurrency: usize,
}

impl Default for RefreshSpec {
    fn default() -> Self {
        Self {
            view_ids: Vec::new(),
            project_ids: Vec::new(),
            max_batch_size: 64,
            concurrency: 4,
        }
    }
}

impl RefreshSpec {
    pub fn new<I, S>(view_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            view_ids: view_ids.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    pub fn wildcard() -> Self {
        Self::default()
    }

    pub fn project_ids<I, S>(mut self, project_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.project_ids = project_ids.into_iter().map(Into::into).collect();
        self
    }

    pub fn max_batch_size(mut self, size: u32) -> Self {
        self.max_batch_size = size;
        self
    }

    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }
}

/// Capabilities and concurrency configuration for a `LifecycleWorkerService` registration.
#[derive(Clone, Debug)]
pub struct LifecycleSpec {
    pub view_ids: Vec<String>,
    pub project_ids: Vec<String>,
    pub allow_initialize: bool,
    pub allow_backfill: bool,
    pub allow_reclaim: bool,
    pub concurrency: usize,
}

impl Default for LifecycleSpec {
    fn default() -> Self {
        Self {
            view_ids: Vec::new(),
            project_ids: Vec::new(),
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
            concurrency: 2,
        }
    }
}

impl LifecycleSpec {
    pub fn new<I, S>(view_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            view_ids: view_ids.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    pub fn wildcard() -> Self {
        Self::default()
    }

    pub fn project_ids<I, S>(mut self, project_ids: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.project_ids = project_ids.into_iter().map(Into::into).collect();
        self
    }

    pub fn allow_initialize(mut self, allow: bool) -> Self {
        self.allow_initialize = allow;
        self
    }

    pub fn allow_backfill(mut self, allow: bool) -> Self {
        self.allow_backfill = allow;
        self
    }

    pub fn allow_reclaim(mut self, allow: bool) -> Self {
        self.allow_reclaim = allow;
        self
    }

    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }
}
