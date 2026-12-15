//! Ergonomic domain types exposed to Rust worker implementations.

pub use ripple_views_types::{
    Bounds, EntityRef, ImpactContinuation, Metadata, MetadataEntry, Timestamp, ViewCoverage,
    ViewEntityRef,
};
use std::{collections::BTreeMap, sync::Arc};

/// Validated source resolution work item inside a [`ResolutionBatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionWorkItem {
    pub entity: EntityRef,
    pub captured_generation: String,
    pub continuations: BTreeMap<ImpactContinuation, Bounds>,
    pub metadata: Metadata,
    pub consecutive_failures: u32,
}

impl ResolutionWorkItem {
    /// Latest source change timestamp across all continuations on this item.
    pub fn max_latest_ms(&self) -> Option<Timestamp> {
        self.continuations.values().map(|b| b.latest).max()
    }

    /// Aggregate `[min(earliest), max(latest)]` bounds across all continuations on this item.
    pub fn aggregate_bounds(&self) -> Option<Bounds> {
        self.continuations.values().copied().reduce(Bounds::merge)
    }
}

/// Homogeneous batch of pending source resolution items for one `(project_id, relationship_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionBatch {
    pub lease_id: String,
    pub project_id: Arc<str>,
    pub relationship_id: Arc<str>,
    pub lease_timeout_ms: u64,
    pub items: Vec<ResolutionWorkItem>,
}

impl ResolutionBatch {
    /// Maximum `latest` timestamp across all items and continuations in this batch.
    pub fn max_latest_ms(&self) -> Option<Timestamp> {
        self.items
            .iter()
            .filter_map(ResolutionWorkItem::max_latest_ms)
            .max()
    }
}

/// Lean target page emitted during impact resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionTargetPage {
    pub source_entity_id: String,
    pub target_entity_ids: Vec<String>,
}

/// Pending refresh demand metadata for a view entity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshDemand {
    pub bounds: Bounds,
    pub eligible_at_ms: Timestamp,
    pub metadata: Metadata,
}

/// Validated view refresh work item inside a [`RefreshBatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshWorkItem {
    pub entity: ViewEntityRef,
    pub captured_generation: String,
    pub demand: RefreshDemand,
    pub coverage: Option<ViewCoverage>,
    pub consecutive_failures: u32,
}

/// Homogeneous batch of pending view refresh items for one view incarnation and destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshBatch {
    pub lease_id: String,
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub lease_timeout_ms: u64,
    pub items: Vec<RefreshWorkItem>,
}

impl RefreshBatch {
    /// Maximum `demand.bounds.latest` timestamp across all items in this batch.
    pub fn max_latest_ms(&self) -> Option<Timestamp> {
        self.items.iter().map(|i| i.demand.bounds.latest).max()
    }
}

/// Mixed settlement outcome for a resolution or refresh batch.
///
/// Items omitted from both `completions` and `failures` are neutrally released
/// back to pending by the server.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchOutcome<K> {
    pub completions: Vec<(K, Timestamp)>,
    pub failures: Vec<(K, Option<String>)>,
}

impl<K> BatchOutcome<K> {
    pub fn new() -> Self {
        Self {
            completions: Vec::new(),
            failures: Vec::new(),
        }
    }

    pub fn complete(&mut self, entity: K, covered_through_ms: Timestamp) -> &mut Self {
        self.completions.push((entity, covered_through_ms));
        self
    }

    pub fn fail(&mut self, entity: K, error: impl Into<String>) -> &mut Self {
        self.failures.push((entity, Some(error.into())));
        self
    }
}

impl BatchOutcome<EntityRef> {
    pub fn complete_all_resolution(batch: &ResolutionBatch, covered_through_ms: Timestamp) -> Self {
        Self {
            completions: batch
                .items
                .iter()
                .map(|item| (item.entity.clone(), covered_through_ms))
                .collect(),
            failures: Vec::new(),
        }
    }

    pub fn fail_all_resolution(batch: &ResolutionBatch, error: impl Into<String>) -> Self {
        let msg = error.into();
        Self {
            completions: Vec::new(),
            failures: batch
                .items
                .iter()
                .map(|item| (item.entity.clone(), Some(msg.clone())))
                .collect(),
        }
    }
}

impl BatchOutcome<ViewEntityRef> {
    pub fn complete_all_refresh(batch: &RefreshBatch, covered_through_ms: Timestamp) -> Self {
        Self {
            completions: batch
                .items
                .iter()
                .map(|item| (item.entity.clone(), covered_through_ms))
                .collect(),
            failures: Vec::new(),
        }
    }

    pub fn fail_all_refresh(batch: &RefreshBatch, error: impl Into<String>) -> Self {
        let msg = error.into();
        Self {
            completions: Vec::new(),
            failures: batch
                .items
                .iter()
                .map(|item| (item.entity.clone(), Some(msg.clone())))
                .collect(),
        }
    }
}

/// Payload for an external `InitializeViewIncarnation` lifecycle task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitializeTask {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub consecutive_failures: u32,
    pub checkpoint: Option<serde_json::Value>,
}

/// Required output of `InitializeViewIncarnation`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitializeOutput {
    pub destination: String,
}

impl InitializeOutput {
    pub fn new(destination: impl Into<String>) -> Self {
        Self {
            destination: destination.into(),
        }
    }
}

/// Payload for an external `BackfillViewIncarnation` lifecycle task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackfillTask {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub consecutive_failures: u32,
    pub checkpoint: Option<serde_json::Value>,
}

/// Payload for an external `ReclaimViewIncarnation` lifecycle task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimTask {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub consecutive_failures: u32,
    pub checkpoint: Option<serde_json::Value>,
}

/// Outcome of a lifecycle `Heartbeat` RPC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleHeartbeatResult {
    pub cancel_requested: bool,
    pub lease_expires_at_ms: u64,
}
