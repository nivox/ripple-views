//! Observer and generation-token traits for entity management.

use crate::{
    config::ProjectViewError,
    model::{EntityRef, SourceEntityState, Timestamp, ViewEntityRef, ViewEntityState},
    store::StoreRevision,
};
use std::{
    collections::{BTreeSet, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{Mutex, mpsc};

/// Pending scheduling metadata for a source or view entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PendingSchedule {
    pub eligible_at: Timestamp,
    pub pending_since: Timestamp,
}

/// Backward-compatible alias for `PendingSchedule`.
pub type ViewPendingSchedule = PendingSchedule;

/// Outcome of recording a CAS-guarded failure on a source or view entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordFailureOutcome {
    Recorded {
        consecutive_failures: u32,
        retry_after: Timestamp,
    },
    NoLongerPending,
    StaleGeneration,
    NotFound,
}

/// Per-relationship pending status emitted after a durable `SourceEntityState` write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationshipDemandUpdate {
    pub relationship_id: Arc<str>,
    pub pending: Option<PendingSchedule>,
}

/// Durable source demand update emitted to `DemandObserver` after `WriteOutcome::Success`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceDemandUpdate {
    pub entity: EntityRef,
    pub revision: StoreRevision,
    pub pending: Option<PendingSchedule>,
    pub relationships: Vec<RelationshipDemandUpdate>,
}

/// Durable view demand update emitted to `DemandObserver` after `WriteOutcome::Success`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewDemandUpdate {
    pub entity: ViewEntityRef,
    pub revision: StoreRevision,
    pub pending: Option<PendingSchedule>,
}

impl SourceDemandUpdate {
    pub(crate) fn from_diff(
        entity: EntityRef,
        prev: Option<&SourceEntityState>,
        next: &SourceEntityState,
        rel_ids: impl IntoIterator<Item = Arc<str>>,
    ) -> Self {
        let mut relationships = Vec::new();
        for rel_id in rel_ids {
            let prev_impact = prev.and_then(|s| s.impacts.get(&rel_id));
            let next_impact = next.impacts.get(&rel_id);
            if prev_impact != next_impact {
                relationships.push(RelationshipDemandUpdate {
                    relationship_id: rel_id,
                    pending: next_impact.and_then(|impact| {
                        Some(PendingSchedule {
                            eligible_at: impact.eligible_at()?,
                            pending_since: impact.pending_since()?,
                        })
                    }),
                });
            }
        }
        let pending = match (next.eligible_at(), next.pending_since()) {
            (Some(eligible_at), Some(pending_since)) => Some(PendingSchedule {
                eligible_at,
                pending_since,
            }),
            _ => None,
        };
        Self {
            entity,
            revision: StoreRevision::new(Vec::new()),
            pending,
            relationships,
        }
    }

    pub(crate) fn with_revision(mut self, revision: StoreRevision) -> Self {
        self.revision = revision;
        self
    }

    pub(crate) fn from_full_diff(
        entity: EntityRef,
        prev: &SourceEntityState,
        next: &SourceEntityState,
    ) -> Self {
        let mut all_rels: BTreeSet<Arc<str>> = BTreeSet::new();
        all_rels.extend(prev.impacts.keys().cloned());
        all_rels.extend(next.impacts.keys().cloned());
        Self::from_diff(entity, Some(prev), next, all_rels)
    }

    pub(crate) fn from_deleted(entity: EntityRef, prev: &SourceEntityState) -> Option<Self> {
        if !prev.has_pending() {
            return None;
        }
        let relationships = prev
            .impacts
            .iter()
            .filter(|(_, impact)| impact.has_pending())
            .map(|(rel_id, _)| RelationshipDemandUpdate {
                relationship_id: rel_id.clone(),
                pending: None,
            })
            .collect();
        Some(Self {
            entity,
            revision: StoreRevision::new(Vec::new()),
            pending: None,
            relationships,
        })
    }
}

impl ViewDemandUpdate {
    pub(crate) fn from_state(entity: ViewEntityRef, next: &ViewEntityState) -> Self {
        let pending = next.pending_demand().map(|d| PendingSchedule {
            eligible_at: d.effective_eligible_at(),
            pending_since: d.bounds.earliest,
        });
        Self {
            entity,
            revision: StoreRevision::new(Vec::new()),
            pending,
        }
    }

    pub(crate) fn cleared(entity: ViewEntityRef) -> Self {
        Self {
            entity,
            revision: StoreRevision::new(Vec::new()),
            pending: None,
        }
    }

    pub(crate) fn with_revision(mut self, revision: StoreRevision) -> Self {
        self.revision = revision;
        self
    }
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

/// Fan-out `DemandObserver` hub allowing runtime attachment/detachment of observers
/// (e.g. event-driven `DemandTaskCoordinator` implementations) with RAII cleanup.
pub(crate) struct DemandObserverHub {
    base: Arc<dyn DemandObserver>,
    next_id: AtomicU64,
    attached: RwLock<Vec<(u64, Arc<dyn DemandObserver>)>>,
}

impl DemandObserverHub {
    pub(crate) fn new(base: Arc<dyn DemandObserver>) -> Self {
        Self {
            base,
            next_id: AtomicU64::new(1),
            attached: RwLock::new(Vec::new()),
        }
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        observer: Arc<dyn DemandObserver>,
    ) -> DemandObserverGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.attached.write().unwrap_or_else(|e| e.into_inner());
        guard.push((id, observer));
        DemandObserverGuard {
            hub: self.clone(),
            id,
        }
    }
}

impl DemandObserver for DemandObserverHub {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]) {
        self.base.on_sources_updated(updates);
        let guard = self.attached.read().unwrap_or_else(|e| e.into_inner());
        for (_, obs) in guard.iter() {
            obs.on_sources_updated(updates);
        }
    }

    fn on_views_updated(&self, updates: &[ViewDemandUpdate]) {
        self.base.on_views_updated(updates);
        let guard = self.attached.read().unwrap_or_else(|e| e.into_inner());
        for (_, obs) in guard.iter() {
            obs.on_views_updated(updates);
        }
    }
}

/// RAII guard that detaches a dynamically attached `DemandObserver` when dropped.
pub struct DemandObserverGuard {
    hub: Arc<DemandObserverHub>,
    id: u64,
}

impl Drop for DemandObserverGuard {
    fn drop(&mut self) {
        let mut guard = self.hub.attached.write().unwrap_or_else(|e| e.into_inner());
        guard.retain(|(id, _)| *id != self.id);
    }
}

/// Non-fatal operational or configuration diagnostic emitted out-of-band without
/// failing hot-path callers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityDiagnostic {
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
pub trait EntityDiagnosticReporter: Send + Sync {
    fn report(&self, diagnostics: &[EntityDiagnostic]);
}

/// Default no-op `EntityDiagnosticReporter`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopEntityDiagnosticReporter;

impl EntityDiagnosticReporter for NoopEntityDiagnosticReporter {
    fn report(&self, _diagnostics: &[EntityDiagnostic]) {}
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
