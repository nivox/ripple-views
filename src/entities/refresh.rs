//! View refresh settlement protocol: exclusive coverage watermarks and generation fencing.

use super::{
    demand::DemandWriteError,
    observer::{
        DemandObserver, EntityDiagnostic, EntityDiagnosticReporter, GcCandidate,
        GcCandidateObserver, PendingSchedule, RecordFailureOutcome, ViewDemandUpdate,
    },
};
use crate::{
    config::CompiledCatalogHandle,
    model::{Timestamp, ViewEntityRef, ViewEntityState, ViewStatus, WallClock},
    store::{ConditionalWrite, StoreError, Versioned, ViewEntityStore},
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
#[error("failed to settle view refreshes: {0}")]
pub struct RefreshError(#[from] pub DemandWriteError<ViewEntityRef>);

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
    pub fn new(
        catalog: CompiledCatalogHandle,
        views: Arc<dyn ViewEntityStore>,
        observer: Arc<dyn DemandObserver>,
        diagnostics: Arc<dyn EntityDiagnosticReporter>,
        gc_observer: Arc<dyn GcCandidateObserver>,
        clock: Arc<dyn WallClock>,
        max_cas_retries: usize,
    ) -> Self {
        Self {
            catalog,
            views,
            observer,
            diagnostics,
            gc_observer,
            clock,
            max_cas_retries,
        }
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
        let mut pending_keys: Vec<ViewEntityRef> = Vec::new();
        let mut diagnostics = Vec::new();
        let mut gc_candidates = Vec::new();

        for (key, indices) in &indices_by_key {
            if catalog.view(&key.view_id).is_none() {
                for &idx in indices {
                    outcomes[idx] = ViewRefreshSettleOutcome::RetiredView;
                }
                diagnostics.push(EntityDiagnostic::UnknownViewInRefreshSettlement {
                    entity: key.clone(),
                });
                gc_candidates.push(GcCandidate::View(key.clone()));
            } else {
                pending_keys.push(key.clone());
            }
        }

        if !diagnostics.is_empty() {
            self.diagnostics.report(&diagnostics);
        }
        if !gc_candidates.is_empty() {
            self.gc_observer.report_candidates(&gc_candidates);
        }

        let mut store_errors: Vec<(ViewEntityRef, StoreError)> = Vec::new();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.views.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    let msg = err.to_string();
                    store_errors.push((pending_keys[0].clone(), err));
                    for key in pending_keys.into_iter().skip(1) {
                        store_errors.push((key, StoreError::new(msg.clone())));
                    }
                    return Err(RefreshError(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            let mut existing_by_key: HashMap<ViewEntityRef, Option<Versioned<ViewEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<ViewEntityRef, ViewEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<ViewEntityRef, ViewDemandUpdate> = HashMap::new();

            for key in &pending_keys {
                let Some(versioned) = existing_by_key.remove(key).flatten() else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = ViewRefreshSettleOutcome::NotFound;
                    }
                    continue;
                };

                let Some(compiled_view) = catalog.view(&key.view_id) else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = ViewRefreshSettleOutcome::RetiredView;
                    }
                    continue;
                };

                let prev_state = versioned.state;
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
                    continue;
                }

                let pending = next_state.pending_demand().map(|d| PendingSchedule {
                    eligible_at: d.effective_eligible_at(),
                    pending_since: d.bounds.earliest,
                });

                updates_by_key.insert(
                    key.clone(),
                    ViewDemandUpdate {
                        entity: key.clone(),
                        pending,
                    },
                );
                writes.push(ConditionalWrite::Put {
                    expected: Some(versioned.revision),
                    state: next_state,
                });
            }

            if writes.is_empty() {
                break;
            }

            let outcome = match self.views.write_many(&writes).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    let msg = err.to_string();
                    let mut iter = writes.into_iter().map(|w| match w {
                        ConditionalWrite::Put { state, .. } => state.entity,
                        ConditionalWrite::Delete { entity, .. } => entity,
                    });
                    if let Some(first) = iter.next() {
                        store_errors.push((first, err));
                        for key in iter {
                            store_errors.push((key, StoreError::new(msg.clone())));
                        }
                    }
                    return Err(RefreshError(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            if !outcome.successes.is_empty() {
                let confirmed: Vec<ViewDemandUpdate> = outcome
                    .successes
                    .iter()
                    .filter_map(|k| updates_by_key.remove(k))
                    .collect();
                if !confirmed.is_empty() {
                    self.observer.on_views_updated(&confirmed);
                }
            }

            store_errors.extend(outcome.store_errors);

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                return Err(RefreshError(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                }));
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(outcomes)
        } else {
            Err(RefreshError(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            }))
        }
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
        let mut pending_keys: Vec<ViewEntityRef> = indices_by_key.keys().cloned().collect();
        let mut store_errors: Vec<(ViewEntityRef, StoreError)> = Vec::new();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.views.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    let msg = err.to_string();
                    store_errors.push((pending_keys[0].clone(), err));
                    for key in pending_keys.into_iter().skip(1) {
                        store_errors.push((key, StoreError::new(msg.clone())));
                    }
                    return Err(RefreshError(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            let mut existing_by_key: HashMap<ViewEntityRef, Option<Versioned<ViewEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<ViewEntityRef, ViewEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<ViewEntityRef, ViewDemandUpdate> = HashMap::new();

            for key in &pending_keys {
                let Some(versioned) = existing_by_key.remove(key).flatten() else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = RecordFailureOutcome::NotFound;
                    }
                    continue;
                };

                let prev_state = versioned.state;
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
                    continue;
                }

                let pending = next_state.pending_demand().map(|d| PendingSchedule {
                    eligible_at: d.effective_eligible_at(),
                    pending_since: d.bounds.earliest,
                });
                updates_by_key.insert(
                    key.clone(),
                    ViewDemandUpdate {
                        entity: key.clone(),
                        pending,
                    },
                );
                writes.push(ConditionalWrite::Put {
                    expected: Some(versioned.revision),
                    state: next_state,
                });
            }

            if writes.is_empty() {
                break;
            }

            let outcome = match self.views.write_many(&writes).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    let msg = err.to_string();
                    let mut iter = writes.into_iter().map(|w| match w {
                        ConditionalWrite::Put { state, .. } => state.entity,
                        ConditionalWrite::Delete { entity, .. } => entity,
                    });
                    if let Some(first) = iter.next() {
                        store_errors.push((first, err));
                        for key in iter {
                            store_errors.push((key, StoreError::new(msg.clone())));
                        }
                    }
                    return Err(RefreshError(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            if !outcome.successes.is_empty() {
                let confirmed: Vec<ViewDemandUpdate> = outcome
                    .successes
                    .iter()
                    .filter_map(|k| updates_by_key.remove(k))
                    .collect();
                if !confirmed.is_empty() {
                    self.observer.on_views_updated(&confirmed);
                }
            }

            store_errors.extend(outcome.store_errors);

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                return Err(RefreshError(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                }));
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(outcomes)
        } else {
            Err(RefreshError(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            }))
        }
    }
}
