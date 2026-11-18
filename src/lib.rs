//! Durable demand, ephemeral or checkpointed execution, and backend-neutral tooling.
pub mod batching;
pub mod cache;
pub mod concurrent;
pub mod engine;
mod ingestion;
pub mod journal;
pub mod model;
pub mod observations;
mod pending_cache;
pub mod ready;
pub mod scenario;
mod scheduling;
mod source_tracking;
pub mod storage;
mod task_controller;
mod task_store;
pub mod telemetry;
pub mod traits;
pub mod worker;

pub use engine::Engine;
pub use model::*;
pub use scheduling::SchedulingPolicy;
pub use traits::*;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization: {0}")]
    Json(#[from] serde_json::Error),
    #[error("runtime: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("invalid operation: {0}")]
    Invalid(String),
    #[error("worker submission is busy")]
    WorkerBusy,
    #[error("worker submission failed; stop and reopen the owner: {0}")]
    WorkerSubmissionFailed(String),
    #[error("backend unavailable: {0}")]
    Backend(String),
    #[error("multi_get response exceeds its byte budget")]
    ReadBatchTooLarge,
}

pub type Result<T> = std::result::Result<T, Error>;
