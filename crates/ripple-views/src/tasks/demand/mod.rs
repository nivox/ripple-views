//! Entity-level demand task coordination (`DemandTaskCoordinator`, typed leases, and strategies).

pub mod bounded_horizon;
pub mod hydrator;
pub mod lease;
pub mod observer;

use crate::{
    config::{CompiledCatalogHandle, ConfigStoreError, ProjectStore},
    entities::{EntityManager, GcCandidateObserver},
    model::{SourceClock, SystemWallClock, WallClockSourceClock},
    store::{SourceEntityStore, StoreError, ViewEntityStore},
};
use async_trait::async_trait;
use lease::{RefreshCapabilities, RefreshLease, ResolutionCapabilities, ResolutionLease};
use std::sync::Arc;

/// Shared dependencies used by store-backed `DemandTaskCoordinator` implementations.
#[derive(Clone)]
pub struct DemandTaskCoordinatorDeps {
    pub entities: Arc<EntityManager>,
    pub catalog: CompiledCatalogHandle,
    pub projects: Arc<dyn ProjectStore>,
    pub sources: Arc<dyn SourceEntityStore>,
    pub views: Arc<dyn ViewEntityStore>,
    pub source_clock: Arc<dyn SourceClock>,
    pub gc_observer: Arc<dyn GcCandidateObserver>,
    #[cfg(feature = "opentelemetry")]
    pub meter: Option<opentelemetry::metrics::Meter>,
}

impl DemandTaskCoordinatorDeps {
    pub fn new(
        entities: Arc<EntityManager>,
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
    ) -> Self {
        let gc_observer = entities.gc_observer();
        Self {
            entities,
            catalog,
            projects,
            sources,
            views,
            source_clock: Arc::new(WallClockSourceClock::millis(Arc::new(SystemWallClock))),
            gc_observer,
            #[cfg(feature = "opentelemetry")]
            meter: None,
        }
    }

    pub fn with_source_clock(mut self, clock: Arc<dyn SourceClock>) -> Self {
        self.source_clock = clock;
        self
    }

    pub fn with_gc_observer(mut self, gc_observer: Arc<dyn GcCandidateObserver>) -> Self {
        self.gc_observer = gc_observer;
        self
    }

    #[cfg(feature = "opentelemetry")]
    pub fn with_meter(mut self, meter: opentelemetry::metrics::Meter) -> Self {
        self.meter = Some(meter);
        self
    }
}

/// Errors returned by `DemandTaskCoordinator` operations.
#[derive(Debug, thiserror::Error)]
pub enum DemandTaskCoordinatorError {
    #[error("task coordinator has shut down")]
    Shutdown,
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("config store error: {0}")]
    ConfigStore(#[from] ConfigStoreError),
}

/// Implementation-orthogonal counters exposed by any `DemandTaskCoordinator`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DemandTaskCoordinatorStats {
    pub in_flight_resolutions: usize,
    pub in_flight_refreshes: usize,
    pub completed_resolutions: u64,
    pub failed_resolutions: u64,
    pub abandoned_resolutions: u64,
    pub completed_refreshes: u64,
    pub failed_refreshes: u64,
    pub abandoned_refreshes: u64,
}

/// Coordinates entity-level work selection and lease lifecycles for resolution and refresh tasks.
#[async_trait]
pub trait DemandTaskCoordinator: Send + Sync {
    /// Pull a compatible batch of pending source resolutions matching `caps`.
    /// Parks asynchronously until matching eligible work is available or the coordinator shuts down.
    async fn acquire_resolution(
        &self,
        caps: ResolutionCapabilities,
    ) -> Result<ResolutionLease, DemandTaskCoordinatorError>;

    /// Pull a compatible batch of pending view refreshes matching `caps`.
    /// Parks asynchronously until matching eligible work is available or the coordinator shuts down.
    async fn acquire_refresh(
        &self,
        caps: RefreshCapabilities,
    ) -> Result<RefreshLease, DemandTaskCoordinatorError>;

    /// Hint that `SourceClock` advanced externally (useful for logical clocks and tests).
    fn notify_clock_advanced(&self) {}

    /// Inspect implementation-orthogonal task coordinator statistics.
    async fn stats(&self) -> Result<DemandTaskCoordinatorStats, DemandTaskCoordinatorError>;

    /// Gracefully stop background tasks owned by this coordinator.
    async fn shutdown(&self) -> Result<(), DemandTaskCoordinatorError> {
        Ok(())
    }
}
