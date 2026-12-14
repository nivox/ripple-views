//! View refresh settlement protocol: exclusive coverage watermarks and generation fencing.

use super::{
    conditional_batch::{self, StateTransition},
    demand::{DEFAULT_MAX_CAS_RETRIES, DemandWriteError},
    observer::{
        DemandObserver, EntityDiagnostic, EntityDiagnosticReporter, GcCandidate,
        GcCandidateObserver, NoopDemandObserver, NoopEntityDiagnosticReporter,
        NoopGcCandidateObserver, RecordFailureOutcome, ViewDemandUpdate,
    },
};
use crate::{
    config::CompiledCatalogHandle,
    model::{SystemWallClock, Timestamp, ViewEntityRef, ViewStatus, WallClock},
    store::ViewEntityStore,
};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Arc};

/// Completion reported by a view materializer after ordered destination write or
/// confirmed root-source absence + destination deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewRefreshCompletion {
    pub entity: ViewEntityRef,
    pub captured_generation: String,
    pub covered_through: Timestamp,
}

/// Failure reported by a view materializer for a `ViewEntityRef`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewRefreshFailure {
    pub entity: ViewEntityRef,
    pub captured_generation: String,
    pub retry_after: Timestamp,
    pub last_error: Option<String>,
}

/// Per-completion outcome of `settle_view_refreshes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewRefreshSettleOutcome {
    Settled,
    PartiallyCovered {
        eligible_at: Timestamp,
        remaining_pending_since: Timestamp,
    },
    StaleGeneration,
    NotFound,
    RetiredView,
}

/// Errors encountered while settling view refreshes.
#[derive(Debug, thiserror::Error)]
pub enum RefreshError {
    #[error("failed to settle view refreshes: {0}")]
    Store(#[from] DemandWriteError<ViewEntityRef>),
    #[error("invalid view refresh settle input: {0}")]
    InvalidSettleInput(String),
}

/// Coordinates CAS-guarded view refresh coverage settlement.
#[async_trait]
pub trait RefreshCoordinator: Send + Sync {
    async fn settle_view_refreshes(
        &self,
        completions: &[ViewRefreshCompletion],
    ) -> Result<Vec<ViewRefreshSettleOutcome>, RefreshError>;

    async fn record_view_refresh_failures(
        &self,
        failures: &[ViewRefreshFailure],
    ) -> Result<Vec<RecordFailureOutcome>, RefreshError>;
}

/// Default `RefreshCoordinator` backed by `ViewEntityStore` and `CompiledCatalogHandle`.
pub struct DefaultRefreshCoordinator {
    catalog: CompiledCatalogHandle,
    views: Arc<dyn ViewEntityStore>,
    observer: Arc<dyn DemandObserver>,
    diagnostics: Arc<dyn EntityDiagnosticReporter>,
    gc_observer: Arc<dyn GcCandidateObserver>,
    clock: Arc<dyn WallClock>,
    max_cas_retries: usize,
}

impl DefaultRefreshCoordinator {
    pub fn new(catalog: CompiledCatalogHandle, views: Arc<dyn ViewEntityStore>) -> Self {
        Self {
            catalog,
            views,
            observer: Arc::new(NoopDemandObserver),
            diagnostics: Arc::new(NoopEntityDiagnosticReporter),
            gc_observer: Arc::new(NoopGcCandidateObserver),
            clock: Arc::new(SystemWallClock),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn DemandObserver>) -> Self {
        self.observer = observer;
        self
    }

    pub fn with_diagnostics(mut self, diagnostics: Arc<dyn EntityDiagnosticReporter>) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    pub fn with_gc_observer(mut self, gc_observer: Arc<dyn GcCandidateObserver>) -> Self {
        self.gc_observer = gc_observer;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_max_cas_retries(mut self, max_cas_retries: usize) -> Self {
        self.max_cas_retries = max_cas_retries;
        self
    }
}

#[async_trait]
impl RefreshCoordinator for DefaultRefreshCoordinator {
    async fn settle_view_refreshes(
        &self,
        completions: &[ViewRefreshCompletion],
    ) -> Result<Vec<ViewRefreshSettleOutcome>, RefreshError> {
        if completions.is_empty() {
            return Ok(Vec::new());
        }

        let catalog = self.catalog.current();
        let settled_at = self.clock.now();

        let mut indices_by_key: HashMap<ViewEntityRef, Vec<usize>> = HashMap::new();
        for (idx, completion) in completions.iter().enumerate() {
            indices_by_key
                .entry(completion.entity.clone())
                .or_default()
                .push(idx);
        }

        let mut outcomes = vec![ViewRefreshSettleOutcome::NotFound; completions.len()];
        let mut diagnostics = Vec::new();
        let mut gc_candidates = Vec::new();
        let pending_keys: Vec<ViewEntityRef> = indices_by_key
            .iter()
            .filter_map(|(key, indices)| {
                if catalog.view(&key.view_id).is_none() {
                    for &idx in indices {
                        outcomes[idx] = ViewRefreshSettleOutcome::RetiredView;
                    }
                    diagnostics.push(EntityDiagnostic::UnknownViewInRefreshSettlement {
                        entity: key.clone(),
                    });
                    gc_candidates.push(GcCandidate::View(key.clone()));
                    None
                } else {
                    Some(key.clone())
                }
            })
            .collect();

        if !diagnostics.is_empty() {
            self.diagnostics.report(&diagnostics);
        }
        if !gc_candidates.is_empty() {
            self.gc_observer.report_candidates(&gc_candidates);
        }

        let batch_outcome = conditional_batch::attempt_write_with_retries(
            &*self.views,
            pending_keys,
            self.max_cas_retries,
            |key, current| {
                let Some(prev_state) = current else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = ViewRefreshSettleOutcome::NotFound;
                    }
                    return StateTransition::Unchanged;
                };

                let Some(compiled_view) = catalog.view(&key.view_id) else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = ViewRefreshSettleOutcome::RetiredView;
                    }
                    return StateTransition::Unchanged;
                };

                let mut next_state = prev_state.clone();
                let mut any_matched_generation = false;

                for &idx in &indices_by_key[key] {
                    let completion = &completions[idx];
                    if completion.captured_generation != prev_state.generation {
                        outcomes[idx] = ViewRefreshSettleOutcome::StaleGeneration;
                        continue;
                    }
                    any_matched_generation = true;
                    next_state.apply_refresh_coverage(
                        completion.covered_through,
                        &compiled_view.timing,
                        settled_at,
                    );
                }

                if any_matched_generation {
                    let outcome = match &next_state.status {
                        ViewStatus::Settled { .. } => ViewRefreshSettleOutcome::Settled,
                        ViewStatus::Pending { demand, .. } => {
                            ViewRefreshSettleOutcome::PartiallyCovered {
                                eligible_at: demand.eligible_at,
                                remaining_pending_since: demand.bounds.earliest,
                            }
                        }
                    };
                    for &idx in &indices_by_key[key] {
                        if completions[idx].captured_generation == prev_state.generation {
                            outcomes[idx] = outcome;
                        }
                    }
                }

                if next_state == prev_state {
                    return StateTransition::Unchanged;
                }

                let update = ViewDemandUpdate::from_state(key.clone(), &next_state);
                StateTransition::Put {
                    state: next_state,
                    committed: Some(update),
                }
            },
        )
        .await;

        if !batch_outcome.committed.is_empty() {
            let updates: Vec<ViewDemandUpdate> = batch_outcome
                .committed
                .iter()
                .map(|(rev, u)| u.clone().with_revision(rev.clone()))
                .collect();
            self.observer.on_views_updated(&updates);
        }
        batch_outcome.into_demand_write_result()?;
        Ok(outcomes)
    }

    async fn record_view_refresh_failures(
        &self,
        failures: &[ViewRefreshFailure],
    ) -> Result<Vec<RecordFailureOutcome>, RefreshError> {
        if failures.is_empty() {
            return Ok(Vec::new());
        }

        let mut indices_by_key: HashMap<ViewEntityRef, Vec<usize>> = HashMap::new();
        for (idx, failure) in failures.iter().enumerate() {
            indices_by_key
                .entry(failure.entity.clone())
                .or_default()
                .push(idx);
        }

        let mut outcomes = vec![RecordFailureOutcome::NotFound; failures.len()];
        let pending_keys: Vec<ViewEntityRef> = indices_by_key.keys().cloned().collect();

        let batch_outcome = conditional_batch::attempt_write_with_retries(
            &*self.views,
            pending_keys,
            self.max_cas_retries,
            |key, current| {
                let Some(prev_state) = current else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = RecordFailureOutcome::NotFound;
                    }
                    return StateTransition::Unchanged;
                };

                let mut next_state = prev_state.clone();

                for &idx in &indices_by_key[key] {
                    let failure = &failures[idx];
                    if failure.captured_generation != prev_state.generation {
                        outcomes[idx] = RecordFailureOutcome::StaleGeneration;
                        continue;
                    }
                    outcomes[idx] = match next_state
                        .record_refresh_failure(failure.retry_after, failure.last_error.clone())
                    {
                        Some(recorded) => RecordFailureOutcome::Recorded {
                            consecutive_failures: recorded.consecutive_failures,
                            retry_after: recorded.retry_after,
                        },
                        None => RecordFailureOutcome::NoLongerPending,
                    };
                }

                if next_state == prev_state {
                    return StateTransition::Unchanged;
                }

                let update = ViewDemandUpdate::from_state(key.clone(), &next_state);
                StateTransition::Put {
                    state: next_state,
                    committed: Some(update),
                }
            },
        )
        .await;

        if !batch_outcome.committed.is_empty() {
            let updates: Vec<ViewDemandUpdate> = batch_outcome
                .committed
                .iter()
                .map(|(rev, u)| u.clone().with_revision(rev.clone()))
                .collect();
            self.observer.on_views_updated(&updates);
        }
        batch_outcome.into_demand_write_result()?;
        Ok(outcomes)
    }
}
