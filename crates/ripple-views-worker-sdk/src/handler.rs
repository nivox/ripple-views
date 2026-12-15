//! Batch-first worker handler traits and shared-stream routers.

use crate::{
    context::{LifecycleContext, RefreshContext, ResolutionContext},
    error::WorkerError,
    types::{
        BackfillTask, BatchOutcome, EntityRef, InitializeOutput, InitializeTask, ReclaimTask,
        RefreshBatch, ResolutionBatch, ViewEntityRef,
    },
};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Arc};

/// Batch-first impact resolution handler.
#[async_trait]
pub trait Resolver: Send + Sync + 'static {
    async fn resolve(
        &self,
        batch: ResolutionBatch,
        ctx: &ResolutionContext,
    ) -> Result<BatchOutcome<EntityRef>, WorkerError>;
}

/// Batch-first view materialization handler.
#[async_trait]
pub trait Refresher: Send + Sync + 'static {
    async fn refresh(
        &self,
        batch: RefreshBatch,
        ctx: &RefreshContext,
    ) -> Result<BatchOutcome<ViewEntityRef>, WorkerError>;
}

/// External view-incarnation lifecycle handler (`initialize`, `backfill`, `reclaim`).
#[async_trait]
pub trait LifecycleHandler: Send + Sync + 'static {
    async fn initialize(
        &self,
        _task: InitializeTask,
        _ctx: &LifecycleContext,
    ) -> Result<InitializeOutput, WorkerError> {
        Err(WorkerError::Handler(
            "initialize lifecycle handler not implemented".into(),
        ))
    }

    async fn backfill(
        &self,
        _task: BackfillTask,
        _ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        Err(WorkerError::Handler(
            "backfill lifecycle handler not implemented".into(),
        ))
    }

    async fn reclaim(
        &self,
        _task: ReclaimTask,
        _ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        Err(WorkerError::Handler(
            "reclaim lifecycle handler not implemented".into(),
        ))
    }
}

/// Shared-stream router dispatching resolution batches by `batch.relationship_id`.
#[derive(Default)]
pub struct ResolverRouter {
    routes: HashMap<String, Arc<dyn Resolver>>,
    fallback: Option<Arc<dyn Resolver>>,
}

impl ResolverRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn route(mut self, relationship_id: impl Into<String>, handler: Arc<dyn Resolver>) -> Self {
        self.routes.insert(relationship_id.into(), handler);
        self
    }

    pub fn fallback(mut self, handler: Arc<dyn Resolver>) -> Self {
        self.fallback = Some(handler);
        self
    }

    pub fn relationship_ids(&self) -> Vec<String> {
        if self.fallback.is_some() {
            return Vec::new();
        }
        let mut ids: Vec<String> = self.routes.keys().cloned().collect();
        ids.sort();
        ids
    }
}

#[async_trait]
impl Resolver for ResolverRouter {
    async fn resolve(
        &self,
        batch: ResolutionBatch,
        ctx: &ResolutionContext,
    ) -> Result<BatchOutcome<EntityRef>, WorkerError> {
        let handler = self
            .routes
            .get(batch.relationship_id.as_ref())
            .or(self.fallback.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no resolver registered for relationship {:?}",
                    batch.relationship_id
                ))
            })?;
        handler.resolve(batch, ctx).await
    }
}

/// Shared-stream router dispatching refresh batches by `batch.view_id`.
#[derive(Default)]
pub struct RefreshRouter {
    routes: HashMap<String, Arc<dyn Refresher>>,
    fallback: Option<Arc<dyn Refresher>>,
}

impl RefreshRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn route(mut self, view_id: impl Into<String>, handler: Arc<dyn Refresher>) -> Self {
        self.routes.insert(view_id.into(), handler);
        self
    }

    pub fn fallback(mut self, handler: Arc<dyn Refresher>) -> Self {
        self.fallback = Some(handler);
        self
    }

    pub fn view_ids(&self) -> Vec<String> {
        if self.fallback.is_some() {
            return Vec::new();
        }
        let mut ids: Vec<String> = self.routes.keys().cloned().collect();
        ids.sort();
        ids
    }
}

#[async_trait]
impl Refresher for RefreshRouter {
    async fn refresh(
        &self,
        batch: RefreshBatch,
        ctx: &RefreshContext,
    ) -> Result<BatchOutcome<ViewEntityRef>, WorkerError> {
        let handler = self
            .routes
            .get(batch.view_id.as_ref())
            .or(self.fallback.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no refresher registered for view {:?}",
                    batch.view_id
                ))
            })?;
        handler.refresh(batch, ctx).await
    }
}

/// Shared-poller router dispatching lifecycle tasks by `task.view_id`.
#[derive(Default)]
pub struct LifecycleRouter {
    routes: HashMap<String, Arc<dyn LifecycleHandler>>,
    fallback: Option<Arc<dyn LifecycleHandler>>,
}

impl LifecycleRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn route(mut self, view_id: impl Into<String>, handler: Arc<dyn LifecycleHandler>) -> Self {
        self.routes.insert(view_id.into(), handler);
        self
    }

    pub fn fallback(mut self, handler: Arc<dyn LifecycleHandler>) -> Self {
        self.fallback = Some(handler);
        self
    }

    pub fn view_ids(&self) -> Vec<String> {
        if self.fallback.is_some() {
            return Vec::new();
        }
        let mut ids: Vec<String> = self.routes.keys().cloned().collect();
        ids.sort();
        ids
    }
}

#[async_trait]
impl LifecycleHandler for LifecycleRouter {
    async fn initialize(
        &self,
        task: InitializeTask,
        ctx: &LifecycleContext,
    ) -> Result<InitializeOutput, WorkerError> {
        let handler = self
            .routes
            .get(task.view_id.as_ref())
            .or(self.fallback.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        handler.initialize(task, ctx).await
    }

    async fn backfill(
        &self,
        task: BackfillTask,
        ctx: &LifecycleContext,
    ) -> Result<(), WorkerError> {
        let handler = self
            .routes
            .get(task.view_id.as_ref())
            .or(self.fallback.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        handler.backfill(task, ctx).await
    }

    async fn reclaim(&self, task: ReclaimTask, ctx: &LifecycleContext) -> Result<(), WorkerError> {
        let handler = self
            .routes
            .get(task.view_id.as_ref())
            .or(self.fallback.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        handler.reclaim(task, ctx).await
    }
}
