//! Demand and lifecycle task coordination (`DemandTaskCoordinator`, `LifecycleTaskCoordinator`,
//! typed pull-first `Lease`s, and reusable scheduling primitives).

pub mod circuit_breaker;
pub mod demand;
pub mod lifecycle;
pub mod retry;

pub use circuit_breaker::{CircuitBreakerConfig, GroupCircuitBreaker};
pub use demand::{
    DemandTaskCoordinator, DemandTaskCoordinatorDeps, DemandTaskCoordinatorError,
    DemandTaskCoordinatorStats,
    bounded_horizon::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, BoundedHorizonIndexStats,
        pending_index::{PendingIndex, SortKey},
    },
    hydrator::WorkHydrator,
    lease::{
        EngineLeaseDriver, RefreshCapabilities, RefreshLease, RefreshLeaseBackend, RefreshWorkItem,
        ResolutionCapabilities, ResolutionLease, ResolutionLeaseBackend, ResolutionWorkItem,
    },
    observer::CoordinatorDemandObserver,
};
pub use lifecycle::{
    LifecycleCapabilities, LifecycleCoordinatorStats, LifecycleError, LifecycleTask,
    LifecycleTaskCoordinator,
    in_memory::{InMemoryLifecycleConfig, InMemoryLifecycleTaskCoordinator},
    lease::{LifecycleTaskLease, LifecycleTaskLeaseBackend},
};
pub use retry::{LeaseFailure, RetryPolicy};
