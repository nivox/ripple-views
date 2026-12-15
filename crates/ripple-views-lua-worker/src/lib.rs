//! LuaJIT-powered Ripple Views worker built on `ripple-views-worker-sdk`.

pub mod config;
pub mod error;
mod handlers;
mod lua_env;
mod registry;
mod vm_pool;

pub use config::{FilterSection, HttpSection, LuaWorkerConfig, WorkerSection};
pub use error::LuaWorkerError;

use crate::{
    handlers::{LuaLifecycleHandler, LuaRefresher, LuaResolver},
    lua_env::HttpRuntime,
    registry::discover_plan,
    vm_pool::VmPool,
};
use ripple_views_worker_sdk::{
    LifecycleSpec, RefreshSpec, ResolveSpec, RunningWorker, WorkerRuntime,
};
use std::sync::Arc;

/// Entry point for starting a LuaJIT worker from a [`LuaWorkerConfig`].
pub struct LuaWorker;

impl LuaWorker {
    /// Discover registrations from the configured Lua script, spawn dedicated OS-thread
    /// LuaJIT VM pools per group, and start all `WorkerRuntime` loops.
    pub fn start(config: LuaWorkerConfig) -> Result<RunningLuaWorker, LuaWorkerError> {
        config.validate()?;
        let sdk_cfg = config.to_sdk_config()?;
        let rt_handle = tokio::runtime::Handle::current();
        let http_rt = HttpRuntime::new(&config.http, rt_handle)?;

        let plan = discover_plan(&config, http_rt.clone())?;
        if plan.resolvers.is_empty() && plan.refreshers.is_empty() && plan.lifecycle.is_empty() {
            return Err(LuaWorkerError::Config(
                "no enabled resolvers, refreshers, or lifecycle handlers registered by Lua script"
                    .into(),
            ));
        }

        let mut builder = WorkerRuntime::builder(sdk_cfg);

        for group in plan.resolvers {
            tracing::info!(
                pool = %group.pool,
                relationships = ?group.relationship_ids,
                projects = ?group.project_ids,
                max_batch_size = group.max_batch_size,
                concurrency = group.concurrency,
                "starting Lua resolver pool"
            );
            let pool = Arc::new(VmPool::spawn(
                "resolver",
                &group.pool,
                group.concurrency,
                &config,
                http_rt.clone(),
            )?);
            let spec = ResolveSpec::new(group.relationship_ids)
                .project_ids(group.project_ids)
                .max_batch_size(group.max_batch_size)
                .concurrency(group.concurrency);
            builder = builder.with_resolver(spec, Arc::new(LuaResolver { pool }));
        }

        for group in plan.refreshers {
            tracing::info!(
                pool = %group.pool,
                views = ?group.view_ids,
                projects = ?group.project_ids,
                max_batch_size = group.max_batch_size,
                concurrency = group.concurrency,
                "starting Lua refresher pool"
            );
            let pool = Arc::new(VmPool::spawn(
                "refresher",
                &group.pool,
                group.concurrency,
                &config,
                http_rt.clone(),
            )?);
            let spec = RefreshSpec::new(group.view_ids)
                .project_ids(group.project_ids)
                .max_batch_size(group.max_batch_size)
                .concurrency(group.concurrency);
            builder = builder.with_refresher(spec, Arc::new(LuaRefresher { pool }));
        }

        for group in plan.lifecycle {
            tracing::info!(
                pool = %group.pool,
                views = ?group.view_ids,
                projects = ?group.project_ids,
                concurrency = group.concurrency,
                allow_initialize = group.allow_initialize,
                allow_backfill = group.allow_backfill,
                allow_reclaim = group.allow_reclaim,
                "starting Lua lifecycle pool"
            );
            let pool = Arc::new(VmPool::spawn(
                "lifecycle",
                &group.pool,
                group.concurrency,
                &config,
                http_rt.clone(),
            )?);
            let spec = LifecycleSpec::new(group.view_ids)
                .project_ids(group.project_ids)
                .allow_initialize(group.allow_initialize)
                .allow_backfill(group.allow_backfill)
                .allow_reclaim(group.allow_reclaim)
                .concurrency(group.concurrency);
            builder = builder.with_lifecycle(spec, Arc::new(LuaLifecycleHandler { pool }));
        }

        let running = builder.start()?;
        Ok(RunningLuaWorker { running })
    }
}

/// Handle to a running [`LuaWorker`].
pub struct RunningLuaWorker {
    running: RunningWorker,
}

impl RunningLuaWorker {
    pub async fn shutdown(self) {
        self.running.shutdown().await;
    }

    pub async fn wait(self) {
        self.running.wait().await;
    }
}
