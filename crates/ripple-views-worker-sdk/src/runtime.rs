//! Unified `WorkerRuntime` orchestrating demand streams and lifecycle pollers.

use crate::{
    auth::BearerAuthInterceptor,
    config::{LifecycleSpec, RefreshSpec, ResolveSpec, WorkerConfig},
    demand::{run_refresh_loop, run_resolve_loop},
    error::WorkerError,
    handler::{LifecycleHandler, Refresher, Resolver},
    lifecycle::run_lifecycle_poller,
};
use std::sync::Arc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

/// Entry point for building and starting a Ripple Views worker process.
pub struct WorkerRuntime;

impl WorkerRuntime {
    pub fn builder(config: WorkerConfig) -> WorkerRuntimeBuilder {
        WorkerRuntimeBuilder {
            config,
            resolvers: Vec::new(),
            refreshers: Vec::new(),
            lifecycle: Vec::new(),
        }
    }
}

/// Builder registering one or more resolver, refresher, and lifecycle handlers.
pub struct WorkerRuntimeBuilder {
    config: WorkerConfig,
    resolvers: Vec<(ResolveSpec, Arc<dyn Resolver>)>,
    refreshers: Vec<(RefreshSpec, Arc<dyn Refresher>)>,
    lifecycle: Vec<(LifecycleSpec, Arc<dyn LifecycleHandler>)>,
}

impl WorkerRuntimeBuilder {
    pub fn with_resolver(mut self, spec: ResolveSpec, handler: Arc<dyn Resolver>) -> Self {
        self.resolvers.push((spec, handler));
        self
    }

    pub fn with_refresher(mut self, spec: RefreshSpec, handler: Arc<dyn Refresher>) -> Self {
        self.refreshers.push((spec, handler));
        self
    }

    pub fn with_lifecycle(
        mut self,
        spec: LifecycleSpec,
        handler: Arc<dyn LifecycleHandler>,
    ) -> Self {
        self.lifecycle.push((spec, handler));
        self
    }

    /// Validate configuration and start all registered worker loops in the background.
    pub fn start(self) -> Result<RunningWorker, WorkerError> {
        self.config.validate()?;
        if self.resolvers.is_empty() && self.refreshers.is_empty() && self.lifecycle.is_empty() {
            return Err(WorkerError::Config(
                "at least one resolver, refresher, or lifecycle handler must be registered".into(),
            ));
        }
        if (!self.resolvers.is_empty() || !self.refreshers.is_empty())
            && self.config.demand_endpoints.is_empty()
        {
            return Err(WorkerError::Config(
                "demand_endpoints must not be empty when demand handlers are registered".into(),
            ));
        }
        if !self.lifecycle.is_empty() && self.config.resolved_lifecycle_endpoint().is_none() {
            return Err(WorkerError::Config(
                "lifecycle_endpoint (or demand_endpoints) must be set when lifecycle handlers are registered".into(),
            ));
        }

        let auth = BearerAuthInterceptor::new(self.config.auth_token.as_deref())?;
        let shutdown = CancellationToken::new();
        let mut tasks = JoinSet::new();

        for (spec, handler) in self.resolvers {
            for endpoint in &self.config.demand_endpoints {
                tasks.spawn(run_resolve_loop(
                    endpoint.clone(),
                    self.config.clone(),
                    auth.clone(),
                    spec.clone(),
                    handler.clone(),
                    shutdown.clone(),
                ));
            }
        }

        for (spec, handler) in self.refreshers {
            for endpoint in &self.config.demand_endpoints {
                tasks.spawn(run_refresh_loop(
                    endpoint.clone(),
                    self.config.clone(),
                    auth.clone(),
                    spec.clone(),
                    handler.clone(),
                    shutdown.clone(),
                ));
            }
        }

        if let Some(lc_endpoint) = self.config.resolved_lifecycle_endpoint() {
            let lc_endpoint = lc_endpoint.to_owned();
            for (spec, handler) in self.lifecycle {
                for _ in 0..spec.concurrency.max(1) {
                    tasks.spawn(run_lifecycle_poller(
                        lc_endpoint.clone(),
                        self.config.clone(),
                        auth.clone(),
                        spec.clone(),
                        handler.clone(),
                        shutdown.clone(),
                    ));
                }
            }
        }

        Ok(RunningWorker { shutdown, tasks })
    }

    /// Start all registered worker loops and block until `SIGINT` or `SIGTERM`, then drain cleanly.
    pub async fn run_until_signal(self) -> Result<(), WorkerError> {
        let worker = self.start()?;
        wait_for_shutdown_signal().await;
        worker.shutdown().await;
        Ok(())
    }
}

/// Handle to a running [`WorkerRuntime`].
pub struct RunningWorker {
    shutdown: CancellationToken,
    tasks: JoinSet<()>,
}

impl RunningWorker {
    /// Request graceful shutdown and wait for all worker loops to drain and exit.
    pub async fn shutdown(mut self) {
        self.shutdown.cancel();
        while self.tasks.join_next().await.is_some() {}
    }

    /// Wait for all worker loops to exit (typically after external cancellation).
    pub async fn wait(mut self) {
        while self.tasks.join_next().await.is_some() {}
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
