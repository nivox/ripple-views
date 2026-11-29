//! Incarnation-level control-plane task coordination (`LifecycleTaskCoordinator` and leases).

pub mod in_memory;
pub mod lease;

use async_trait::async_trait;
use lease::LifecycleTaskLease;
use std::{collections::HashSet, sync::Arc};

/// Control-plane task for view onboarding and incarnation reclamation.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum LifecycleTask {
    /// Out-of-band backfill for a view instance incarnation
    /// (`Initializing` / `Refreshing` or `MigrationInitializing` / `MigrationRefreshing`).
    BackfillViewIncarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
    /// Bulk reclamation of a retired or disabled view instance incarnation.
    ReclaimViewIncarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
}

impl LifecycleTask {
    pub fn project_id(&self) -> &Arc<str> {
        match self {
            Self::BackfillViewIncarnation { project_id, .. }
            | Self::ReclaimViewIncarnation { project_id, .. } => project_id,
        }
    }

    pub fn view_id(&self) -> &Arc<str> {
        match self {
            Self::BackfillViewIncarnation { view_id, .. }
            | Self::ReclaimViewIncarnation { view_id, .. } => view_id,
        }
    }

    pub fn instance_id(&self) -> &Arc<str> {
        match self {
            Self::BackfillViewIncarnation { instance_id, .. }
            | Self::ReclaimViewIncarnation { instance_id, .. } => instance_id,
        }
    }

    pub fn incarnation(&self) -> &Arc<str> {
        match self {
            Self::BackfillViewIncarnation { incarnation, .. }
            | Self::ReclaimViewIncarnation { incarnation, .. } => incarnation,
        }
    }

    pub fn is_backfill(&self) -> bool {
        matches!(self, Self::BackfillViewIncarnation { .. })
    }

    pub fn is_reclaim(&self) -> bool {
        matches!(self, Self::ReclaimViewIncarnation { .. })
    }
}

/// Capabilities advertised by a lifecycle worker when acquiring a task.
#[derive(Clone, Debug)]
pub struct LifecycleCapabilities {
    pub project_ids: Option<HashSet<Arc<str>>>,
    pub view_ids: Option<HashSet<Arc<str>>>,
    pub allow_backfill: bool,
    pub allow_reclaim: bool,
}

impl Default for LifecycleCapabilities {
    fn default() -> Self {
        Self {
            project_ids: None,
            view_ids: None,
            allow_backfill: true,
            allow_reclaim: true,
        }
    }
}

/// Errors returned by `LifecycleTaskCoordinator` and `LifecycleTaskLease` operations.
#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    #[error("lifecycle task coordinator has shut down")]
    Shutdown,
    #[error("{message}")]
    Other { message: String },
}

impl LifecycleError {
    pub fn new(message: impl Into<String>) -> Self {
        Self::Other {
            message: message.into(),
        }
    }
}

/// Implementation-orthogonal counters exposed by any `LifecycleTaskCoordinator`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LifecycleCoordinatorStats {
    pub in_flight_tasks: usize,
    pub completed_tasks: u64,
    pub failed_tasks: u64,
    pub abandoned_tasks: u64,
}

/// Coordinates incarnation-level control-plane lifecycle tasks (`BackfillViewIncarnation`, `ReclaimViewIncarnation`).
#[async_trait]
pub trait LifecycleTaskCoordinator: Send + Sync {
    async fn submit(&self, task: LifecycleTask) -> Result<(), LifecycleError>;

    async fn acquire(
        &self,
        caps: LifecycleCapabilities,
    ) -> Result<LifecycleTaskLease, LifecycleError>;

    fn notify_clock_advanced(&self) {}

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError>;

    async fn shutdown(&self) -> Result<(), LifecycleError> {
        Ok(())
    }
}
