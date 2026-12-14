//! Pure-Rust control-plane domain layer: `ProjectLifecycleController` (CAS-only intent API)
//! and level-triggered `LifecycleReconciler` (sole writer to `LifecycleTaskCoordinator`).

pub mod controller;
pub mod reconciler;

pub use controller::{DisableInstanceOutcome, ProjectLifecycleController};
pub use reconciler::{LifecycleReconciler, ReconcilerConfig, ReconcilerHandle};

use crate::{config::ConfigStoreError, tasks::LifecycleError};

/// Domain and storage errors returned by control-plane operations.
#[derive(Debug, thiserror::Error)]
pub enum ControlPlaneError {
    #[error("invalid identifier: {0}")]
    InvalidInput(String),
    #[error("project {0:?} not found")]
    ProjectNotFound(String),
    #[error("project {0:?} already exists")]
    ProjectAlreadyExists(String),
    #[error("project {0:?} is deleting")]
    ProjectDeleting(String),
    #[error("unknown view {0:?} in catalog")]
    UnknownView(String),
    #[error("invalid state transition: {0}")]
    Conflict(String),
    #[error("exceeded max CAS retries ({retries}) updating project {project_id:?}")]
    CasRetriesExhausted { project_id: String, retries: usize },
    #[error("configuration store error: {0}")]
    ConfigStore(#[from] ConfigStoreError),
    #[error("lifecycle coordinator error: {0}")]
    Lifecycle(#[from] LifecycleError),
}
