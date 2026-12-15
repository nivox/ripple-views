//! Error types for `ripple-views-worker-sdk`.

use thiserror::Error;

/// Errors returned by worker SDK configuration, transport, protocol, or handler execution.
#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("worker configuration error: {0}")]
    Config(String),
    #[error("worker transport error: {0}")]
    Transport(String),
    #[error("worker protocol error: {0}")]
    Protocol(String),
    #[error("apply_targets failed ({code}): {message}")]
    ApplyTargetsFailed { code: String, message: String },
    #[error("worker lease was lost or expired")]
    LeaseLost,
    #[error("worker operation was cancelled")]
    Cancelled,
    #[error("worker handler error: {0}")]
    Handler(String),
}

impl WorkerError {
    pub fn handler(msg: impl Into<String>) -> Self {
        Self::Handler(msg.into())
    }
}

impl From<String> for WorkerError {
    fn from(value: String) -> Self {
        Self::Handler(value)
    }
}

impl From<&str> for WorkerError {
    fn from(value: &str) -> Self {
        Self::Handler(value.to_owned())
    }
}
