//! Incarnation-level control-plane task coordination (`LifecycleTaskCoordinator`,
//! `DurableLifecycleTaskCoordinator`, `InMemoryLifecycleTaskCoordinator`, and `LifecycleTaskLease`).

pub mod durable;
pub mod in_memory;
pub mod lease;
mod state;

use crate::{model::WallTime, store::StoreError};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, sync::Arc};

/// Kind of control-plane lifecycle task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleTaskKind {
    Initialize,
    Backfill,
    Reclaim,
    CleanupViewIncarnationEntities,
    CleanupProjectEntities,
}

impl LifecycleTaskKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::Backfill => "backfill",
            Self::Reclaim => "reclaim",
            Self::CleanupViewIncarnationEntities => "cleanup_view_incarnation_entities",
            Self::CleanupProjectEntities => "cleanup_project_entities",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "initialize" => Some(Self::Initialize),
            "backfill" => Some(Self::Backfill),
            "reclaim" => Some(Self::Reclaim),
            "cleanup_view_incarnation_entities" => Some(Self::CleanupViewIncarnationEntities),
            "cleanup_project_entities" => Some(Self::CleanupProjectEntities),
            _ => None,
        }
    }

    pub fn is_internal(self) -> bool {
        matches!(
            self,
            Self::CleanupViewIncarnationEntities | Self::CleanupProjectEntities
        )
    }
}

/// Typed scope identifying either a single view incarnation or an entire project.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum LifecycleTaskScope {
    Incarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
    Project {
        project_id: Arc<str>,
    },
}

impl LifecycleTaskScope {
    pub fn project_id(&self) -> &Arc<str> {
        match self {
            Self::Incarnation { project_id, .. } | Self::Project { project_id } => project_id,
        }
    }

    pub fn view_id(&self) -> Option<&Arc<str>> {
        match self {
            Self::Incarnation { view_id, .. } => Some(view_id),
            Self::Project { .. } => None,
        }
    }

    pub fn instance_id(&self) -> Option<&Arc<str>> {
        match self {
            Self::Incarnation { instance_id, .. } => Some(instance_id),
            Self::Project { .. } => None,
        }
    }

    pub fn incarnation(&self) -> Option<&Arc<str>> {
        match self {
            Self::Incarnation { incarnation, .. } => Some(incarnation),
            Self::Project { .. } => None,
        }
    }
}

/// Deduplication key for a lifecycle task, excluding physical `destination` payload.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LifecycleTaskKey {
    pub kind: LifecycleTaskKind,
    pub scope: LifecycleTaskScope,
}

impl LifecycleTaskKey {
    pub fn for_incarnation(
        kind: LifecycleTaskKind,
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    ) -> Self {
        Self {
            kind,
            scope: LifecycleTaskScope::Incarnation {
                project_id,
                view_id,
                instance_id,
                incarnation,
            },
        }
    }

    pub fn for_project(kind: LifecycleTaskKind, project_id: Arc<str>) -> Self {
        Self {
            kind,
            scope: LifecycleTaskScope::Project { project_id },
        }
    }

    pub fn project_id(&self) -> &Arc<str> {
        self.scope.project_id()
    }

    pub fn view_id(&self) -> Option<&Arc<str>> {
        self.scope.view_id()
    }

    pub fn instance_id(&self) -> Option<&Arc<str>> {
        self.scope.instance_id()
    }

    pub fn incarnation(&self) -> Option<&Arc<str>> {
        self.scope.incarnation()
    }

    pub fn is_internal(&self) -> bool {
        self.kind.is_internal()
    }
}

/// Control-plane task for view onboarding, backfill, reclamation, and internal entity cleanup.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LifecycleTask {
    /// Provision destination storage for a new view instance incarnation (`Initializing -> Refreshing`).
    InitializeViewIncarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
    /// Out-of-band backfill for a view instance incarnation (`Refreshing -> Ready`).
    BackfillViewIncarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
        destination: Arc<str>,
    },
    /// Bulk reclamation of a retired or orphaned view instance incarnation.
    ReclaimViewIncarnation {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
        destination: Arc<str>,
    },
    /// Internal housekeeper cleanup of `view_entities` rows for a retired incarnation.
    CleanupViewIncarnationEntities {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
    /// Internal housekeeper cleanup of `source_entities` and `view_entities` rows for a deleting project.
    CleanupProjectEntities { project_id: Arc<str> },
}

impl LifecycleTask {
    pub fn kind(&self) -> LifecycleTaskKind {
        match self {
            Self::InitializeViewIncarnation { .. } => LifecycleTaskKind::Initialize,
            Self::BackfillViewIncarnation { .. } => LifecycleTaskKind::Backfill,
            Self::ReclaimViewIncarnation { .. } => LifecycleTaskKind::Reclaim,
            Self::CleanupViewIncarnationEntities { .. } => {
                LifecycleTaskKind::CleanupViewIncarnationEntities
            }
            Self::CleanupProjectEntities { .. } => LifecycleTaskKind::CleanupProjectEntities,
        }
    }

    pub fn key(&self) -> LifecycleTaskKey {
        match self {
            Self::InitializeViewIncarnation {
                project_id,
                view_id,
                instance_id,
                incarnation,
            }
            | Self::BackfillViewIncarnation {
                project_id,
                view_id,
                instance_id,
                incarnation,
                ..
            }
            | Self::ReclaimViewIncarnation {
                project_id,
                view_id,
                instance_id,
                incarnation,
                ..
            }
            | Self::CleanupViewIncarnationEntities {
                project_id,
                view_id,
                instance_id,
                incarnation,
            } => LifecycleTaskKey::for_incarnation(
                self.kind(),
                project_id.clone(),
                view_id.clone(),
                instance_id.clone(),
                incarnation.clone(),
            ),
            Self::CleanupProjectEntities { project_id } => {
                LifecycleTaskKey::for_project(self.kind(), project_id.clone())
            }
        }
    }

    pub fn project_id(&self) -> &Arc<str> {
        match self {
            Self::InitializeViewIncarnation { project_id, .. }
            | Self::BackfillViewIncarnation { project_id, .. }
            | Self::ReclaimViewIncarnation { project_id, .. }
            | Self::CleanupViewIncarnationEntities { project_id, .. }
            | Self::CleanupProjectEntities { project_id } => project_id,
        }
    }

    pub fn view_id(&self) -> Option<&Arc<str>> {
        match self {
            Self::InitializeViewIncarnation { view_id, .. }
            | Self::BackfillViewIncarnation { view_id, .. }
            | Self::ReclaimViewIncarnation { view_id, .. }
            | Self::CleanupViewIncarnationEntities { view_id, .. } => Some(view_id),
            Self::CleanupProjectEntities { .. } => None,
        }
    }

    pub fn instance_id(&self) -> Option<&Arc<str>> {
        match self {
            Self::InitializeViewIncarnation { instance_id, .. }
            | Self::BackfillViewIncarnation { instance_id, .. }
            | Self::ReclaimViewIncarnation { instance_id, .. }
            | Self::CleanupViewIncarnationEntities { instance_id, .. } => Some(instance_id),
            Self::CleanupProjectEntities { .. } => None,
        }
    }

    pub fn incarnation(&self) -> Option<&Arc<str>> {
        match self {
            Self::InitializeViewIncarnation { incarnation, .. }
            | Self::BackfillViewIncarnation { incarnation, .. }
            | Self::ReclaimViewIncarnation { incarnation, .. }
            | Self::CleanupViewIncarnationEntities { incarnation, .. } => Some(incarnation),
            Self::CleanupProjectEntities { .. } => None,
        }
    }

    pub fn destination(&self) -> Option<&Arc<str>> {
        match self {
            Self::InitializeViewIncarnation { .. }
            | Self::CleanupViewIncarnationEntities { .. }
            | Self::CleanupProjectEntities { .. } => None,
            Self::BackfillViewIncarnation { destination, .. }
            | Self::ReclaimViewIncarnation { destination, .. } => Some(destination),
        }
    }

    pub fn is_internal(&self) -> bool {
        self.kind().is_internal()
    }

    pub fn is_initialize(&self) -> bool {
        matches!(self, Self::InitializeViewIncarnation { .. })
    }

    pub fn is_backfill(&self) -> bool {
        matches!(self, Self::BackfillViewIncarnation { .. })
    }

    pub fn is_reclaim(&self) -> bool {
        matches!(self, Self::ReclaimViewIncarnation { .. })
    }

    pub fn is_cleanup_view_incarnation(&self) -> bool {
        matches!(self, Self::CleanupViewIncarnationEntities { .. })
    }

    pub fn is_cleanup_project_entities(&self) -> bool {
        matches!(self, Self::CleanupProjectEntities { .. })
    }
}

/// Policy controlling how `submit` behaves when a record for the same `LifecycleTaskKey` already exists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubmitPolicy {
    /// No-op if `Pending`, `Running`, or unacked `Completed`; re-opens `Cancelled` or absent.
    #[default]
    Idempotent,
    /// Cancel any active `Running` worker (`cancel_requested = true, rerun_requested = true`)
    /// and start a fresh `Pending` run without checkpoint once it stops.
    Supersede,
    /// Let any active `Running` worker finish (`cancel_requested = false, rerun_requested = true`)
    /// and coalesce follow-up submissions into a single fresh `Pending` run without checkpoint.
    Repeat,
}

/// Durable execution state of a `LifecycleTaskRecord`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum LifecycleTaskState {
    Pending {
        eligible_at: WallTime,
    },
    Running {
        worker_id: Arc<str>,
        lease_id: String,
        assigned_at: WallTime,
        last_heartbeat_at: WallTime,
        lease_expires_at: WallTime,
        cancel_requested: bool,
        rerun_requested: bool,
    },
    Completed {
        completed_at: WallTime,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<serde_json::Value>,
    },
    Cancelled {
        cancelled_at: WallTime,
    },
}

/// Durable record for a lifecycle task stored in `LifecycleTaskStore`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleTaskRecord {
    pub task: LifecycleTask,
    pub state: LifecycleTaskState,
    pub run_id: u64,
    pub attempt: u64,
    pub created_at: WallTime,
    pub updated_at: WallTime,
    pub consecutive_failures: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<serde_json::Value>,
}

/// Serializable fencing token held by a lifecycle worker across engine restarts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleLeaseToken {
    pub key: LifecycleTaskKey,
    pub worker_id: Arc<str>,
    pub run_id: u64,
    pub attempt: u64,
    pub lease_id: String,
}

/// Claim returned by `acquire` or `reattach` containing the fencing token, task payload,
/// lease expiration, and any persisted checkpoint from an earlier attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleClaim {
    pub token: LifecycleLeaseToken,
    pub task: LifecycleTask,
    pub lease_expires_at: WallTime,
    pub consecutive_failures: u32,
    pub checkpoint: Option<serde_json::Value>,
}

/// Result of a worker `heartbeat` call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    Renewed { lease_expires_at: WallTime },
    CancelRequested { lease_expires_at: WallTime },
}

/// Mutually exclusive capabilities advertised by an external or internal lifecycle worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleCapabilities {
    External {
        project_ids: Option<HashSet<Arc<str>>>,
        view_ids: Option<HashSet<Arc<str>>>,
        allow_initialize: bool,
        allow_backfill: bool,
        allow_reclaim: bool,
    },
    Internal {
        allow_cleanup_view_incarnation: bool,
        allow_cleanup_project_entities: bool,
    },
}

impl LifecycleCapabilities {
    pub fn external_all() -> Self {
        Self::External {
            project_ids: None,
            view_ids: None,
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: true,
        }
    }

    pub fn internal_all() -> Self {
        Self::Internal {
            allow_cleanup_view_incarnation: true,
            allow_cleanup_project_entities: true,
        }
    }
}

impl Default for LifecycleCapabilities {
    fn default() -> Self {
        Self::external_all()
    }
}

/// Errors returned by `LifecycleTaskCoordinator` and `LifecycleTaskLease` operations.
#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    #[error("lifecycle task coordinator has shut down")]
    Shutdown,
    #[error("lifecycle task lease was lost, expired, or superseded")]
    LeaseLost,
    #[error("checkpoint size {size} bytes exceeds limit {limit} bytes")]
    CheckpointTooLarge { size: usize, limit: usize },
    #[error("invalid lifecycle task output: {message}")]
    InvalidOutput { message: String },
    #[error("lifecycle task store error: {0}")]
    Store(#[from] StoreError),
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
    pub pending_tasks: usize,
    pub in_flight_tasks: usize,
    pub unacked_terminal_tasks: usize,
    pub completed_tasks: u64,
    pub cancelled_tasks: u64,
    pub failed_tasks: u64,
    pub abandoned_tasks: u64,
    pub expired_leases: u64,
}

/// Coordinates incarnation-level control-plane lifecycle tasks (`InitializeViewIncarnation`,
/// `BackfillViewIncarnation`, `ReclaimViewIncarnation`) with durable restart survival.
#[async_trait]
pub trait LifecycleTaskCoordinator: Send + Sync {
    async fn submit(
        &self,
        task: LifecycleTask,
        policy: SubmitPolicy,
    ) -> Result<u64, LifecycleError>;

    async fn cancel(&self, key: &LifecycleTaskKey) -> Result<(), LifecycleError>;

    async fn acquire(
        &self,
        worker_id: Arc<str>,
        caps: LifecycleCapabilities,
    ) -> Result<LifecycleClaim, LifecycleError>;

    async fn reattach(&self, token: &LifecycleLeaseToken)
    -> Result<LifecycleClaim, LifecycleError>;

    async fn heartbeat(
        &self,
        token: &LifecycleLeaseToken,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatOutcome, LifecycleError>;

    async fn complete(
        &self,
        token: &LifecycleLeaseToken,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError>;

    async fn fail(
        &self,
        token: &LifecycleLeaseToken,
        last_error: Option<String>,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError>;

    async fn abandon(&self, token: &LifecycleLeaseToken) -> Result<(), LifecycleError>;

    async fn get_task(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<LifecycleTaskRecord>, LifecycleError>;

    async fn list_tasks(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError>;

    async fn list_unacked_terminal(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError>;

    async fn ack_terminal(
        &self,
        key: &LifecycleTaskKey,
        run_id: u64,
    ) -> Result<bool, LifecycleError>;

    fn terminal_notify(&self) -> Arc<tokio::sync::Notify>;

    fn notify_clock_advanced(&self) {}

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError>;

    async fn shutdown(&self) -> Result<(), LifecycleError> {
        Ok(())
    }
}
