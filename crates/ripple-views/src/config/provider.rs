//! Authoritative catalog provider boundary owned by `control-plane` and consumed by sibling roles.

use super::{
    compiled::{CatalogSnapshot, CompiledCatalog, ConfigError},
    manager::{CatalogManager, CompiledCatalogHandle},
    store::CatalogStores,
};
use std::sync::Arc;

/// Read-only boundary exposing compiled catalog snapshots and handles without exposing raw files.
pub trait CatalogProvider: Send + Sync {
    fn catalog_handle(&self) -> CompiledCatalogHandle;
    fn compiled(&self) -> Arc<CompiledCatalog>;
    fn snapshot(&self) -> CatalogSnapshot;
}

/// In-process `CatalogProvider` backed by a `CatalogManager`.
#[derive(Clone)]
pub struct LocalCatalogProvider {
    manager: Arc<CatalogManager>,
}

impl LocalCatalogProvider {
    pub fn new(manager: Arc<CatalogManager>) -> Self {
        Self { manager }
    }

    pub async fn from_stores(stores: CatalogStores) -> Result<Self, ConfigError> {
        let manager = Arc::new(CatalogManager::new(stores).await?);
        Ok(Self { manager })
    }

    pub fn manager(&self) -> &Arc<CatalogManager> {
        &self.manager
    }
}

impl CatalogProvider for LocalCatalogProvider {
    fn catalog_handle(&self) -> CompiledCatalogHandle {
        self.manager.handle()
    }

    fn compiled(&self) -> Arc<CompiledCatalog> {
        self.manager.current()
    }

    fn snapshot(&self) -> CatalogSnapshot {
        self.manager.current().to_snapshot()
    }
}
