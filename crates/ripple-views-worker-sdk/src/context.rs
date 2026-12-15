//! Execution contexts passed to `Resolver`, `Refresher`, and `LifecycleHandler` callbacks.

use crate::{
    error::WorkerError,
    types::{LifecycleHeartbeatResult, ResolutionTargetPage, Timestamp},
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

/// Current wall-clock time in epoch milliseconds.
pub fn current_epoch_ms() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Capture a freshness boundary `covered_through_ms` guaranteed to be strictly greater than
/// `max_latest_ms` (sleeping past the current millisecond if needed, cancellable via `cancel`).
pub async fn capture_freshness_boundary(
    max_latest_ms: Option<Timestamp>,
    cancel: &CancellationToken,
) -> Result<Timestamp, WorkerError> {
    let now = current_epoch_ms();
    if let Some(latest) = max_latest_ms
        && now <= latest
    {
        let wait_ms = (latest - now).saturating_add(1);
        tokio::select! {
            _ = cancel.cancelled() => return Err(WorkerError::Cancelled),
            _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
        }
        return Ok(current_epoch_ms().max(latest.saturating_add(1)));
    }
    Ok(now)
}

pub(crate) struct ApplyTargetsCommand {
    pub lease_id: String,
    pub pages: Vec<ResolutionTargetPage>,
    pub reply: oneshot::Sender<Result<(), WorkerError>>,
}

struct TargetBuffer {
    pages: Vec<ResolutionTargetPage>,
    buffered_ids: usize,
}

/// Context passed to [`crate::Resolver::resolve`].
///
/// Provides cancellation awareness, exclusive freshness boundary capture, and
/// target-before-source `apply_targets` / buffered `emit_targets` helpers.
#[derive(Clone)]
pub struct ResolutionContext {
    lease_id: String,
    max_latest_ms: Option<Timestamp>,
    cancel: CancellationToken,
    apply_tx: mpsc::Sender<ApplyTargetsCommand>,
    buffer: Arc<Mutex<TargetBuffer>>,
    page_limit: usize,
    id_limit: usize,
}

impl ResolutionContext {
    pub(crate) fn new(
        lease_id: String,
        max_latest_ms: Option<Timestamp>,
        cancel: CancellationToken,
        apply_tx: mpsc::Sender<ApplyTargetsCommand>,
        page_limit: usize,
        id_limit: usize,
    ) -> Self {
        Self {
            lease_id,
            max_latest_ms,
            cancel,
            apply_tx,
            buffer: Arc::new(Mutex::new(TargetBuffer {
                pages: Vec::new(),
                buffered_ids: 0,
            })),
            page_limit,
            id_limit,
        }
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Capture a `covered_through_ms` boundary strictly greater than `batch.max_latest_ms()`.
    pub async fn capture_freshness(&self) -> Result<Timestamp, WorkerError> {
        capture_freshness_boundary(self.max_latest_ms, &self.cancel).await
    }

    /// Send `ApplyResolutionTargets` and strictly await the server's `TargetsApplied` ack.
    pub async fn apply_targets(&self, pages: Vec<ResolutionTargetPage>) -> Result<(), WorkerError> {
        if pages.is_empty() {
            return Ok(());
        }
        if self.cancel.is_cancelled() {
            return Err(WorkerError::Cancelled);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.apply_tx
            .send(ApplyTargetsCommand {
                lease_id: self.lease_id.clone(),
                pages,
                reply: reply_tx,
            })
            .await
            .map_err(|_| WorkerError::LeaseLost)?;
        tokio::select! {
            _ = self.cancel.cancelled() => Err(WorkerError::Cancelled),
            res = reply_rx => res.unwrap_or(Err(WorkerError::LeaseLost)),
        }
    }

    /// Buffer a target page and automatically flush via [`Self::apply_targets`] when configured
    /// page or ID thresholds are reached.
    pub async fn emit_targets(
        &self,
        source_entity_id: impl Into<String>,
        target_entity_ids: Vec<String>,
    ) -> Result<(), WorkerError> {
        if target_entity_ids.is_empty() {
            return Ok(());
        }
        let to_flush = {
            let mut guard = self.buffer.lock().await;
            guard.buffered_ids += target_entity_ids.len();
            guard.pages.push(ResolutionTargetPage {
                source_entity_id: source_entity_id.into(),
                target_entity_ids,
            });
            if guard.pages.len() >= self.page_limit || guard.buffered_ids >= self.id_limit {
                guard.buffered_ids = 0;
                Some(std::mem::take(&mut guard.pages))
            } else {
                None
            }
        };
        if let Some(pages) = to_flush {
            self.apply_targets(pages).await?;
        }
        Ok(())
    }

    /// Flush all buffered target pages and await `TargetsApplied`.
    pub async fn flush_targets(&self) -> Result<(), WorkerError> {
        let pages = {
            let mut guard = self.buffer.lock().await;
            guard.buffered_ids = 0;
            std::mem::take(&mut guard.pages)
        };
        if !pages.is_empty() {
            self.apply_targets(pages).await?;
        }
        Ok(())
    }
}

/// Context passed to [`crate::Refresher::refresh`].
#[derive(Clone)]
pub struct RefreshContext {
    max_latest_ms: Option<Timestamp>,
    cancel: CancellationToken,
}

impl RefreshContext {
    pub(crate) fn new(max_latest_ms: Option<Timestamp>, cancel: CancellationToken) -> Self {
        Self {
            max_latest_ms,
            cancel,
        }
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Capture a `covered_through_ms` boundary strictly greater than `batch.max_latest_ms()`.
    pub async fn capture_freshness(&self) -> Result<Timestamp, WorkerError> {
        capture_freshness_boundary(self.max_latest_ms, &self.cancel).await
    }
}

pub(crate) type LifecycleHeartbeatFn = Arc<
    dyn Fn(
            Option<serde_json::Value>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<LifecycleHeartbeatResult, WorkerError>>
                    + Send,
            >,
        > + Send
        + Sync,
>;

/// Context passed to [`crate::LifecycleHandler`] callbacks.
#[derive(Clone)]
pub struct LifecycleContext {
    cancel: CancellationToken,
    heartbeat_fn: LifecycleHeartbeatFn,
}

impl LifecycleContext {
    pub(crate) fn new(cancel: CancellationToken, heartbeat_fn: LifecycleHeartbeatFn) -> Self {
        Self {
            cancel,
            heartbeat_fn,
        }
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Renew the lease and persist an opaque JSON checkpoint.
    pub async fn checkpoint(
        &self,
        value: serde_json::Value,
    ) -> Result<LifecycleHeartbeatResult, WorkerError> {
        (self.heartbeat_fn)(Some(value)).await
    }

    /// Persist `{"destination": "<non-empty>"}` before provisioning external resources in `initialize`.
    pub async fn checkpoint_destination(
        &self,
        destination: &str,
    ) -> Result<LifecycleHeartbeatResult, WorkerError> {
        if destination.trim().is_empty() {
            return Err(WorkerError::Handler("destination must not be empty".into()));
        }
        self.checkpoint(serde_json::json!({ "destination": destination }))
            .await
    }

    /// Send an explicit heartbeat without changing the persisted checkpoint.
    pub async fn heartbeat(&self) -> Result<LifecycleHeartbeatResult, WorkerError> {
        (self.heartbeat_fn)(None).await
    }
}
