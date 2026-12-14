//! Ergonomic RAII `LifecycleTaskLease` wrapper around `Arc<dyn LifecycleTaskCoordinator>`.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleError, LifecycleLeaseToken,
    LifecycleTask, LifecycleTaskCoordinator,
};
use crate::model::WallTime;
use std::sync::Arc;

/// Pull-first RAII lease handle for a single `LifecycleTask` in-process.
///
/// Dropping the lease without calling `complete`, `fail`, or `detach` spawns a
/// best-effort `abandon` call on the active Tokio runtime. Call `detach()` to
/// release the local handle while keeping the durable lease alive across
/// process or engine restarts.
pub struct LifecycleTaskLease {
    coordinator: Arc<dyn LifecycleTaskCoordinator>,
    claim: Option<LifecycleClaim>,
}

impl LifecycleTaskLease {
    pub fn from_claim(
        coordinator: Arc<dyn LifecycleTaskCoordinator>,
        claim: LifecycleClaim,
    ) -> Self {
        Self {
            coordinator,
            claim: Some(claim),
        }
    }

    pub async fn acquire(
        coordinator: Arc<dyn LifecycleTaskCoordinator>,
        worker_id: Arc<str>,
        caps: LifecycleCapabilities,
    ) -> Result<Self, LifecycleError> {
        let claim = coordinator.acquire(worker_id, caps).await?;
        Ok(Self::from_claim(coordinator, claim))
    }

    pub async fn reattach(
        coordinator: Arc<dyn LifecycleTaskCoordinator>,
        token: &LifecycleLeaseToken,
    ) -> Result<Self, LifecycleError> {
        let claim = coordinator.reattach(token).await?;
        Ok(Self::from_claim(coordinator, claim))
    }

    fn claim_ref(&self) -> &LifecycleClaim {
        self.claim
            .as_ref()
            .expect("lifecycle lease already consumed or detached")
    }

    pub fn token(&self) -> &LifecycleLeaseToken {
        &self.claim_ref().token
    }

    pub fn task(&self) -> &LifecycleTask {
        &self.claim_ref().task
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.claim_ref().consecutive_failures
    }

    pub fn lease_expires_at(&self) -> WallTime {
        self.claim_ref().lease_expires_at
    }

    pub fn checkpoint(&self) -> Option<&serde_json::Value> {
        self.claim_ref().checkpoint.as_ref()
    }

    pub async fn heartbeat(
        &mut self,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatOutcome, LifecycleError> {
        let token = self.claim_ref().token.clone();
        let outcome = self
            .coordinator
            .heartbeat(&token, checkpoint.clone())
            .await?;
        if let Some(claim) = self.claim.as_mut() {
            let (HeartbeatOutcome::Renewed { lease_expires_at }
            | HeartbeatOutcome::CancelRequested { lease_expires_at }) = outcome;
            claim.lease_expires_at = lease_expires_at;
            if checkpoint.is_some() {
                claim.checkpoint = checkpoint;
            }
        }
        Ok(outcome)
    }

    pub async fn complete(
        mut self,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let claim = self
            .claim
            .take()
            .expect("lifecycle lease already consumed or detached");
        self.coordinator.complete(&claim.token, output).await
    }

    pub async fn fail(
        mut self,
        last_error: Option<String>,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let claim = self
            .claim
            .take()
            .expect("lifecycle lease already consumed or detached");
        self.coordinator
            .fail(&claim.token, last_error, checkpoint)
            .await
    }

    /// Drop this local handle without abandoning the durable lease.
    pub fn detach(mut self) -> LifecycleLeaseToken {
        self.claim
            .take()
            .expect("lifecycle lease already consumed or detached")
            .token
    }
}

impl Drop for LifecycleTaskLease {
    fn drop(&mut self) {
        if let Some(claim) = self.claim.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let coordinator = self.coordinator.clone();
            handle.spawn(async move {
                let _ = coordinator.abandon(&claim.token).await;
            });
        }
    }
}
