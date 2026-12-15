//! Error types for `ripple-views-lua-worker`.

use ripple_views_worker_sdk::WorkerError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LuaWorkerError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Lua error: {0}")]
    Lua(String),
    #[error("worker SDK error: {0}")]
    Sdk(#[from] WorkerError),
}

impl From<mlua::Error> for LuaWorkerError {
    fn from(value: mlua::Error) -> Self {
        Self::Lua(value.to_string())
    }
}
