//! Observer and generation-token traits for the coordination engine.

use crate::{
    config::ProjectViewError,
    model::{EntityRef, Timestamp, ViewEntityRef},
};
use std::sync::Arc;

/// Per-relationship pending status emitted after a durable `SourceEntityState` write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationshipDemandUpdate {
    pub relationship_id: Arc<str>,
    pub pending_since: Option<Timestamp>,
}

/// Durable source demand update emitted to `DemandObserver` after `WriteOutcome::Success`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceDemandUpdate {
    pub entity: EntityRef,
    pub pending_since: Option<Timestamp>,
    pub relationships: Vec<RelationshipDemandUpdate>,
}

/// Pending scheduling metadata for a view entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ViewPendingSchedule {
    pub eligible_at: Timestamp,
    pub pending_since: Timestamp,
}

/// Durable view demand update emitted to `DemandObserver` after `WriteOutcome::Success`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewDemandUpdate {
    pub entity: ViewEntityRef,
    pub pending: Option<ViewPendingSchedule>,
}

/// Receives batched notifications strictly after durable source/view writes commit.
pub trait DemandObserver: Send + Sync {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]);
    fn on_views_updated(&self, updates: &[ViewDemandUpdate]);
}

/// Default no-op `DemandObserver`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopDemandObserver;

impl DemandObserver for NoopDemandObserver {
    fn on_sources_updated(&self, _updates: &[SourceDemandUpdate]) {}
    fn on_views_updated(&self, _updates: &[ViewDemandUpdate]) {}
}

/// Receives per-view/per-instance configuration errors discovered during `resolve_project`
/// without surfacing them to external change producers.
pub trait ProjectErrorObserver: Send + Sync {
    fn on_project_errors(&self, errors: &[ProjectViewError]);
}

/// Default no-op `ProjectErrorObserver`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopProjectErrorObserver;

impl ProjectErrorObserver for NoopProjectErrorObserver {
    fn on_project_errors(&self, _errors: &[ProjectViewError]) {}
}

/// Generates fresh, non-repeating record generation tokens on entity creation.
pub trait GenerationGenerator: Send + Sync {
    fn next_generation(&self) -> String;
}

/// Default `GenerationGenerator` backed by random UUIDv4 strings.
#[derive(Clone, Copy, Debug, Default)]
pub struct UuidGenerationGenerator;

impl GenerationGenerator for UuidGenerationGenerator {
    fn next_generation(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
