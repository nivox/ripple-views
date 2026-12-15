//! Adapters implementing `ripple-views-worker-sdk` traits over a [`VmPool`].

use crate::vm_pool::{VmJob, VmPool};
use async_trait::async_trait;
use ripple_views_worker_sdk::{
    BackfillTask, BatchOutcome, EntityRef, InitializeOutput, InitializeTask, LifecycleContext,
    LifecycleHandler, ReclaimTask, RefreshBatch, RefreshContext, Refresher, ResolutionBatch,
    ResolutionContext, Resolver, ViewEntityRef, WorkerError,
};
use std::sync::Arc;

pub(crate) struct LuaResolver {
    pub pool: Arc<VmPool>,
}

#[async_trait]
impl Resolver for LuaResolver {
    async fn resolve(
        &self,
        batch: ResolutionBatch,
        ctx: &ResolutionContext,
    ) -> Result<BatchOutcome<EntityRef>, WorkerError> {
        let ctx = Arc::new(ctx.clone());
        self.pool
            .execute(|reply| VmJob::Resolve { batch, ctx, reply })
            .await
    }
}

pub(crate) struct LuaRefresher {
    pub pool: Arc<VmPool>,
}

#[async_trait]
impl Refresher for LuaRefresher {
    async fn refresh(
        &self,
        batch: RefreshBatch,
        ctx: &RefreshContext,
    ) -> Result<BatchOutcome<ViewEntityRef>, WorkerError> {
        let ctx = Arc::new(ctx.clone());
        self.pool
            .execute(|reply| VmJob::Refresh { batch, ctx, reply })
            .await
    }
}

pub(crate) struct LuaLifecycleHandler {
    pub pool: Arc<VmPool>,
}

#[async_trait]
impl LifecycleHandler for LuaLifecycleHandler {
    async fn initialize(
        &self,
        task: InitializeTask,
        ctx: &LifecycleContext,
    ) -> Result<InitializeOutput, WorkerError> {
        let ctx = Arc::new(ctx.clone());
        self.pool
            .execute(|reply| VmJob::Initialize { task, ctx, reply })
            .await
    }

    async fn backfill(
        &self,
        task: BackfillTask,
        ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        let ctx = Arc::new(ctx.clone());
        self.pool
            .execute(|reply| VmJob::Backfill { task, ctx, reply })
            .await
    }

    async fn reclaim(&self, task: ReclaimTask, ctx: &LifecycleContext) -> Result<(), WorkerError> {
        let ctx = Arc::new(ctx.clone());
        self.pool
            .execute(|reply| VmJob::Reclaim { task, ctx, reply })
            .await
    }
}
