//! Rust SDK for building custom Ripple Views demand and lifecycle workers.

pub mod auth;
pub mod config;
pub mod context;
mod convert;
mod demand;
pub mod error;
pub mod handler;
mod lifecycle;
pub mod runtime;
pub mod types;

pub use config::{LifecycleSpec, RefreshSpec, ResolveSpec, WorkerConfig};
pub use context::{
    LifecycleContext, RefreshContext, ResolutionContext, capture_freshness_boundary,
    current_epoch_ms,
};
pub use error::WorkerError;
pub use handler::{
    LifecycleHandler, LifecycleRouter, RefreshRouter, Refresher, Resolver, ResolverRouter,
};
pub use runtime::{RunningWorker, WorkerRuntime, WorkerRuntimeBuilder};
pub use types::{
    BackfillTask, BatchOutcome, Bounds, EntityRef, ImpactContinuation, InitializeOutput,
    InitializeTask, LifecycleHeartbeatResult, Metadata, MetadataEntry, ReclaimTask, RefreshBatch,
    RefreshDemand, RefreshWorkItem, ResolutionBatch, ResolutionTargetPage, ResolutionWorkItem,
    Timestamp, ViewCoverage, ViewEntityRef,
};
