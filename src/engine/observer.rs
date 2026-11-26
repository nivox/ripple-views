//! Observer and generation-token traits for the coordination engine.

use crate::{
    config::ProjectViewError,
    model::{EntityRef, Timestamp, ViewEntityRef},
};
use std::{collections::HashSet, sync::Arc};
use tokio::sync::{Mutex, mpsc};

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

/// Non-fatal operational or configuration diagnostic emitted out-of-band without
/// failing hot-path callers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineDiagnostic {
    ProjectView(ProjectViewError),
    UnknownRelationshipInResolution {
        source: EntityRef,
        relationship_id: Arc<str>,
    },
    UnknownViewInRefreshSettlement {
        entity: ViewEntityRef,
    },
}

/// Receives non-fatal operational and configuration diagnostics.
pub trait EngineDiagnosticReporter: Send + Sync {
    fn report(&self, diagnostics: &[EngineDiagnostic]);
}

/// Default no-op `EngineDiagnosticReporter`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopEngineDiagnosticReporter;

impl EngineDiagnosticReporter for NoopEngineDiagnosticReporter {
    fn report(&self, _diagnostics: &[EngineDiagnostic]) {}
}

/// Dangling or retired entity candidate reported for reactive garbage collection.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum GcCandidate {
    Source(EntityRef),
    View(ViewEntityRef),
}

/// Receives reactive GC candidate notifications when components encounter
/// dangling or retired demand.
pub trait GcCandidateObserver: Send + Sync {
    fn report_candidates(&self, candidates: &[GcCandidate]);
}

/// Default no-op `GcCandidateObserver`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopGcCandidateObserver;

impl GcCandidateObserver for NoopGcCandidateObserver {
    fn report_candidates(&self, _candidates: &[GcCandidate]) {}
}

pub const DEFAULT_GC_CANDIDATE_CAPACITY: usize = 10_000;

/// Non-blocking sender half of the reactive GC candidate channel.
#[derive(Clone, Debug)]
pub struct GcCandidateSender {
    tx: mpsc::Sender<GcCandidate>,
}

impl GcCandidateObserver for GcCandidateSender {
    fn report_candidates(&self, candidates: &[GcCandidate]) {
        for candidate in candidates {
            let _ = self.tx.try_send(candidate.clone());
        }
    }
}

/// Receiver half of the reactive GC candidate channel, deduplicating on drain.
#[derive(Debug)]
pub struct GcCandidateReceiver {
    rx: Mutex<mpsc::Receiver<GcCandidate>>,
}

impl GcCandidateReceiver {
    /// Drain up to `limit` immediately available candidates, deduplicating on the GC side.
    pub async fn drain_ready(&self, limit: usize) -> Vec<GcCandidate> {
        if limit == 0 {
            return Vec::new();
        }
        let mut rx = self.rx.lock().await;
        drain_dedup(&mut rx, Vec::new(), limit)
    }

    /// Wait for at least one candidate, then drain up to `limit` total deduplicated candidates.
    /// Returns `None` when all senders have been dropped.
    pub async fn recv_batch(&self, limit: usize) -> Option<Vec<GcCandidate>> {
        if limit == 0 {
            return Some(Vec::new());
        }
        let mut rx = self.rx.lock().await;
        let first = rx.recv().await?;
        Some(drain_dedup(&mut rx, vec![first], limit))
    }
}

fn drain_dedup(
    rx: &mut mpsc::Receiver<GcCandidate>,
    initial: Vec<GcCandidate>,
    limit: usize,
) -> Vec<GcCandidate> {
    let mut seen = HashSet::with_capacity(limit.min(64));
    let mut batch = Vec::with_capacity(limit.min(64));
    for item in initial {
        if seen.insert(item.clone()) {
            batch.push(item);
        }
    }
    while batch.len() < limit {
        match rx.try_recv() {
            Ok(item) => {
                if seen.insert(item.clone()) {
                    batch.push(item);
                }
            }
            Err(_) => break,
        }
    }
    batch
}

/// Create a bounded reactive GC candidate channel.
pub fn gc_candidate_channel(capacity: usize) -> (GcCandidateSender, Arc<GcCandidateReceiver>) {
    let (tx, rx) = mpsc::channel(capacity.max(1));
    (
        GcCandidateSender { tx },
        Arc::new(GcCandidateReceiver { rx: Mutex::new(rx) }),
    )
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
