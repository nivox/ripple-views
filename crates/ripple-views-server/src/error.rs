//! Top-level server startup and runtime errors.

use ripple_views::{
    config::{ConfigError, ConfigStoreError},
    store::StoreError,
    tasks::{DemandTaskCoordinatorError, LifecycleError},
};

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("invalid server configuration: {0}")]
    Config(String),
    #[error("catalog initialization failed: {0}")]
    Catalog(#[from] ConfigError),
    #[error("config store error: {0}")]
    ConfigStore(#[from] ConfigStoreError),
    #[error("entity store error: {0}")]
    Store(#[from] StoreError),
    #[error("lifecycle coordinator error: {0}")]
    Lifecycle(#[from] LifecycleError),
    #[error("demand coordinator error: {0}")]
    Demand(#[from] DemandTaskCoordinatorError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("server runtime error: {0}")]
    Serve(String),
}
