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
        EntityLeaseDriver, RefreshBatchSettleOutcome, RefreshCapabilities, RefreshLease,
        RefreshLeaseBackend, RefreshLeaseTarget, RefreshWorkItem, ResolutionBatchSettleOutcome,
        ResolutionCapabilities, ResolutionLease, ResolutionLeaseBackend, ResolutionWorkItem,
    },
    observer::CoordinatorDemandObserver,
};
pub use lifecycle::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleCoordinatorStats,
    LifecycleError, LifecycleLeaseToken, LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey,
    LifecycleTaskKind, LifecycleTaskRecord, LifecycleTaskScope, LifecycleTaskState, SubmitPolicy,
    durable::{DurableLifecycleConfig, DurableLifecycleTaskCoordinator},
    in_memory::{InMemoryLifecycleConfig, InMemoryLifecycleTaskCoordinator},
    lease::LifecycleTaskLease,
};
pub use retry::{LeaseFailure, RetryPolicy};
