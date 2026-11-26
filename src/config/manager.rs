//! Catalog refresh coordinator (`CatalogManager`), change signal, and lock-free snapshot handle.

use super::{
    compiled::{CompiledCatalog, ConfigError},
    store::CatalogStores,
};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc, watch};

/// Signal indicating that catalog configuration (source types, relationships, or views) changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CatalogChanged;

/// Lock-free handle for reading consistent `Arc<CompiledCatalog>` snapshots.
#[derive(Clone)]
pub struct CompiledCatalogHandle {
    rx: watch::Receiver<Arc<CompiledCatalog>>,
}

impl CompiledCatalogHandle {
    /// Capture the current compiled catalog snapshot.
    pub fn current(&self) -> Arc<CompiledCatalog> {
        self.rx.borrow().clone()
    }

    /// Current monotonic catalog epoch.
    pub fn epoch(&self) -> u64 {
        self.rx.borrow().epoch()
    }

    /// Wait until a newer catalog epoch is published and return it.
    pub async fn changed(&mut self) -> Result<Arc<CompiledCatalog>, watch::error::RecvError> {
        self.rx.changed().await?;
        Ok(self.rx.borrow_and_update().clone())
    }
}

/// Coordinates catalog store reads, validation, compilation, and atomic snapshot publication.
pub struct CatalogManager {
    stores: CatalogStores,
    tx: watch::Sender<Arc<CompiledCatalog>>,
    compile_lock: Mutex<()>,
}

impl CatalogManager {
    /// Perform the initial catalog compilation at `epoch = 1`.
    pub async fn new(stores: CatalogStores) -> Result<Self, ConfigError> {
        let compiled = compile_catalog(&stores, 1, None).await?;
        let (tx, _rx) = watch::channel(Arc::new(compiled));
        Ok(Self {
            stores,
            tx,
            compile_lock: Mutex::new(()),
        })
    }

    pub fn handle(&self) -> CompiledCatalogHandle {
        CompiledCatalogHandle {
            rx: self.tx.subscribe(),
        }
    }

    pub fn current(&self) -> Arc<CompiledCatalog> {
        self.tx.borrow().clone()
    }

    /// Refresh compiled catalog configuration.
    ///
    /// Fail-closed: if validation fails, the previous `Arc<CompiledCatalog>` remains active
    /// and the error is returned.
    pub async fn refresh(&self) -> Result<u64, ConfigError> {
        let _guard = self.compile_lock.lock().await;
        let prev = self.tx.borrow().clone();
        let next_epoch = prev.epoch() + 1;
        let next = compile_catalog(&self.stores, next_epoch, Some(&prev)).await?;
        let _ = self.tx.send_replace(Arc::new(next));
        Ok(next_epoch)
    }

    /// Spawn a background loop that coalesces bursts of `CatalogChanged` signals into
    /// a single compilation per batch.
    pub fn spawn_refresh_loop(
        self: Arc<Self>,
        buffer: usize,
    ) -> (mpsc::Sender<CatalogChanged>, tokio::task::JoinHandle<()>) {
        let (tx, mut rx) = mpsc::channel::<CatalogChanged>(buffer);
        let handle = tokio::spawn(async move {
            while rx.recv().await.is_some() {
                while rx.try_recv().is_ok() {}
                let _ = self.refresh().await;
            }
        });
        (tx, handle)
    }
}

async fn compile_catalog(
    stores: &CatalogStores,
    epoch: u64,
    previous_catalog: Option<&CompiledCatalog>,
) -> Result<CompiledCatalog, ConfigError> {
    let (source_types, relationships, views) = tokio::try_join!(
        stores.source_types.list_source_types(),
        stores.relationships.list_relationships(),
        stores.views.list_views(),
    )?;

    CompiledCatalog::compile(epoch, source_types, relationships, views, previous_catalog)
}
