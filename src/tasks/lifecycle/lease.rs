//! Pull-first `LifecycleTaskLease` and `LifecycleTaskLeaseBackend` trait.

use super::{LifecycleError, LifecycleTask};
use async_trait::async_trait;

/// Coordinator-owned backend handling lifecycle lease completion, failure, and abandonment.
#[async_trait]
pub trait LifecycleTaskLeaseBackend: Send + Sync {
    async fn complete(self: Box<Self>) -> Result<(), LifecycleError>;
    async fn fail(self: Box<Self>, last_error: Option<String>) -> Result<(), LifecycleError>;
    /// Non-blocking release called from `Drop` if neither `complete` nor `fail` was called.
    fn abandon(self: Box<Self>);
}

/// Typed pull-first lease for a single `LifecycleTask`.
///
/// Dropping the lease without calling `complete` or `fail` automatically calls
/// `LifecycleTaskLeaseBackend::abandon`.
pub struct LifecycleTaskLease {
    pub task: LifecycleTask,
    pub consecutive_failures: u32,
    backend: Option<Box<dyn LifecycleTaskLeaseBackend>>,
}

impl LifecycleTaskLease {
    pub fn new(
        task: LifecycleTask,
        consecutive_failures: u32,
        backend: Box<dyn LifecycleTaskLeaseBackend>,
    ) -> Self {
        Self {
            task,
            consecutive_failures,
            backend: Some(backend),
        }
    }

    pub async fn complete(mut self) -> Result<(), LifecycleError> {
        let backend = self
            .backend
            .take()
            .expect("lifecycle lease backend already consumed");
        backend.complete().await
    }

    pub async fn fail(mut self, last_error: Option<String>) -> Result<(), LifecycleError> {
        let backend = self
            .backend
            .take()
            .expect("lifecycle lease backend already consumed");
        backend.fail(last_error).await
    }
}

impl Drop for LifecycleTaskLease {
    fn drop(&mut self) {
        if let Some(backend) = self.backend.take() {
            backend.abandon();
        }
    }
}
