//! Impact resolution protocol: target page expansion and source coverage settlement.

use super::{
    demand::{DemandWriteError, DemandWriter, SourceDemandDelta, ViewDemandDelta},
    observer::{
        DemandObserver, EngineDiagnostic, EngineDiagnosticReporter, GcCandidate,
        GcCandidateObserver, PendingSchedule, RecordFailureOutcome, RelationshipDemandUpdate,
        SourceDemandUpdate,
    },
};
use crate::{
    config::{
        CompiledCatalog, CompiledCatalogHandle, CompiledProgress, ConfigStoreError, ProjectStore,
    },
    model::{
        Bounds, EntityRef, ImpactContinuation, Metadata, Project, SourceEntityState, Timestamp,
        ViewEntityRef, WallClock,
    },
    store::{ConditionalWrite, SourceEntityStore, StoreError, Versioned},
};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};

/// One page of target entity IDs returned by an impact resolver for `(source, relationship_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionTargetPage {
    pub source: EntityRef,
    pub relationship_id: Arc<str>,
    pub continuations: BTreeMap<ImpactContinuation, Bounds>,
    pub target_entity_ids: Vec<String>,
}

/// Completion reported by an impact resolver after all target pages are durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionCompletion {
    pub entity: EntityRef,
    pub captured_generation: String,
    pub relationship_id: Arc<str>,
    pub continuations: Vec<ImpactContinuation>,
    pub covered_through: Timestamp,
}

/// Failure reported by an impact resolver for a `(entity, relationship_id)` obligation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolutionFailure {
    pub entity: EntityRef,
    pub captured_generation: String,
    pub relationship_id: Arc<str>,
    pub retry_after: Timestamp,
    pub last_error: Option<String>,
}

/// Per-completion outcome of `settle_resolutions`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionSettleOutcome {
    Settled,
    PartiallyCovered { remaining_pending_since: Timestamp },
    StaleGeneration,
    NotFound,
}

/// Errors encountered during impact resolution target application or settlement.
#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error("failed to load project configuration: {0}")]
    ConfigStore(#[from] ConfigStoreError),
    #[error("failed to persist target source demand: {0}")]
    SourceStore(DemandWriteError<EntityRef>),
    #[error("failed to persist target view demand: {0}")]
    ViewStore(DemandWriteError<ViewEntityRef>),
    #[error("failed to persist target source and view demand: {source_error}; {view_error}")]
    PartialFailure {
        source_error: DemandWriteError<EntityRef>,
        view_error: DemandWriteError<ViewEntityRef>,
    },
    #[error("failed to settle source resolutions: {0}")]
    SettleStore(DemandWriteError<EntityRef>),
}

/// Coordinates target-before-source impact propagation and source coverage settlement.
#[async_trait]
pub trait ResolutionCoordinator: Send + Sync {
    async fn apply_resolution_targets(
        &self,
        pages: &[ResolutionTargetPage],
    ) -> Result<(), ResolveError>;

    async fn settle_resolutions(
        &self,
        completions: &[ResolutionCompletion],
    ) -> Result<Vec<ResolutionSettleOutcome>, ResolveError>;

    async fn record_resolution_failures(
        &self,
        failures: &[ResolutionFailure],
    ) -> Result<Vec<RecordFailureOutcome>, ResolveError>;
}

/// Pure output of expanding `ResolutionTargetPage`s against `CompiledCatalog` and `Project`s.
#[derive(Debug, Default)]
pub struct ResolutionTargetPlan {
    pub source_deltas: HashMap<EntityRef, SourceDemandDelta>,
    pub view_deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
    pub diagnostics: Vec<EngineDiagnostic>,
    pub gc_candidates: Vec<GcCandidate>,
}

/// Expand `pages` into durable source and view target demand deltas without forwarding
/// source `Metadata` across hops.
pub fn plan_resolution_targets(
    pages: &[ResolutionTargetPage],
    catalog: &CompiledCatalog,
    projects: &HashMap<Arc<str>, Project>,
) -> ResolutionTargetPlan {
    let mut plan = ResolutionTargetPlan::default();
    let mut resolved_projects = HashMap::new();

    for page in pages {
        let Some(rel) = catalog.relationship(&page.relationship_id) else {
            plan.diagnostics
                .push(EngineDiagnostic::UnknownRelationshipInResolution {
                    source: page.source.clone(),
                    relationship_id: page.relationship_id.clone(),
                });
            plan.gc_candidates
                .push(GcCandidate::Source(page.source.clone()));
            continue;
        };

        if !resolved_projects.contains_key(&page.source.project_id) {
            if let Some(project) = projects.get(&page.source.project_id) {
                let resolved = catalog.resolve_project(project);
                if resolved.has_errors() {
                    plan.diagnostics.extend(
                        resolved
                            .errors()
                            .iter()
                            .cloned()
                            .map(EngineDiagnostic::ProjectView),
                    );
                }
                resolved_projects.insert(page.source.project_id.clone(), resolved);
            } else {
                plan.gc_candidates
                    .push(GcCandidate::Source(page.source.clone()));
                continue;
            }
        }

        let resolved = &resolved_projects[&page.source.project_id];
        let mut flagged_source = false;

        for (continuation, &bounds) in &page.continuations {
            if !resolved.is_view_active(&continuation.view_id) {
                if !flagged_source {
                    plan.gc_candidates
                        .push(GcCandidate::Source(page.source.clone()));
                    flagged_source = true;
                }
                continue;
            }
            let Some(expansion) = catalog.expand(
                &continuation.view_id,
                &continuation.view_dependency_id,
                &page.relationship_id,
            ) else {
                if !flagged_source {
                    plan.gc_candidates
                        .push(GcCandidate::Source(page.source.clone()));
                    flagged_source = true;
                }
                continue;
            };

            for target_id in &page.target_entity_ids {
                if let Some(repeat_rel) = &expansion.repeat_relationship {
                    let target_key = EntityRef {
                        project_id: page.source.project_id.clone(),
                        entity_type: rel.owner_type.clone(),
                        entity_id: target_id.clone(),
                    };
                    plan.source_deltas
                        .entry(target_key)
                        .or_default()
                        .impacts
                        .entry(repeat_rel.clone())
                        .or_default()
                        .push((continuation.clone(), bounds));
                }

                match &expansion.next {
                    CompiledProgress::Resolve { relationship_id } => {
                        let target_key = EntityRef {
                            project_id: page.source.project_id.clone(),
                            entity_type: rel.owner_type.clone(),
                            entity_id: target_id.clone(),
                        };
                        plan.source_deltas
                            .entry(target_key)
                            .or_default()
                            .impacts
                            .entry(relationship_id.clone())
                            .or_default()
                            .push((continuation.clone(), bounds));
                    }
                    CompiledProgress::Refresh => {
                        for inc in resolved.active_view_incarnations(&continuation.view_id) {
                            let view_key = ViewEntityRef {
                                project_id: page.source.project_id.clone(),
                                view_id: continuation.view_id.clone(),
                                instance_id: inc.instance_id.clone(),
                                incarnation: inc.incarnation.clone(),
                                entity_id: target_id.clone(),
                            };
                            plan.view_deltas
                                .entry(view_key)
                                .and_modify(|existing| {
                                    existing.bounds = existing.bounds.merge(bounds);
                                })
                                .or_insert_with(|| ViewDemandDelta {
                                    bounds,
                                    timing: inc.timing,
                                    metadata: Metadata::new(),
                                });
                        }
                    }
                }
            }
        }
    }

    plan
}

/// Default `ResolutionCoordinator` backed by `SourceEntityStore`, `DemandWriter`, and `CompiledCatalogHandle`.
pub struct DefaultResolutionCoordinator {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    sources: Arc<dyn SourceEntityStore>,
    demand_writer: DemandWriter,
    observer: Arc<dyn DemandObserver>,
    diagnostics: Arc<dyn EngineDiagnosticReporter>,
    gc_observer: Arc<dyn GcCandidateObserver>,
    clock: Arc<dyn WallClock>,
    max_cas_retries: usize,
}

impl DefaultResolutionCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        demand_writer: DemandWriter,
        observer: Arc<dyn DemandObserver>,
        diagnostics: Arc<dyn EngineDiagnosticReporter>,
        gc_observer: Arc<dyn GcCandidateObserver>,
        clock: Arc<dyn WallClock>,
        max_cas_retries: usize,
    ) -> Self {
        Self {
            catalog,
            projects,
            sources,
            demand_writer,
            observer,
            diagnostics,
            gc_observer,
            clock,
            max_cas_retries,
        }
    }
}

#[async_trait]
impl ResolutionCoordinator for DefaultResolutionCoordinator {
    async fn apply_resolution_targets(
        &self,
        pages: &[ResolutionTargetPage],
    ) -> Result<(), ResolveError> {
        if pages.is_empty() {
            return Ok(());
        }

        let catalog = self.catalog.current();
        let mut unique_projects: HashSet<&str> = HashSet::new();
        for page in pages {
            unique_projects.insert(page.source.project_id.as_ref());
        }
        let project_ids: Vec<&str> = unique_projects.into_iter().collect();
        let projects = self.projects.get_projects(&project_ids).await?;

        let plan = plan_resolution_targets(pages, &catalog, &projects);
        if !plan.diagnostics.is_empty() {
            self.diagnostics.report(&plan.diagnostics);
        }
        if !plan.gc_candidates.is_empty() {
            self.gc_observer.report_candidates(&plan.gc_candidates);
        }

        if plan.source_deltas.is_empty() && plan.view_deltas.is_empty() {
            return Ok(());
        }

        let (src_res, view_res) = tokio::join!(
            self.demand_writer.apply_source_demands(plan.source_deltas),
            self.demand_writer.apply_view_demands(plan.view_deltas),
        );

        match (src_res, view_res) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(source_error), Ok(())) => Err(ResolveError::SourceStore(source_error)),
            (Ok(()), Err(view_error)) => Err(ResolveError::ViewStore(view_error)),
            (Err(source_error), Err(view_error)) => Err(ResolveError::PartialFailure {
                source_error,
                view_error,
            }),
        }
    }

    async fn settle_resolutions(
        &self,
        completions: &[ResolutionCompletion],
    ) -> Result<Vec<ResolutionSettleOutcome>, ResolveError> {
        if completions.is_empty() {
            return Ok(Vec::new());
        }

        let catalog = self.catalog.current();
        let settled_at = self.clock.now();

        let mut indices_by_key: HashMap<EntityRef, Vec<usize>> = HashMap::new();
        for (idx, completion) in completions.iter().enumerate() {
            indices_by_key
                .entry(completion.entity.clone())
                .or_default()
                .push(idx);
        }

        let mut outcomes = vec![ResolutionSettleOutcome::NotFound; completions.len()];
        let mut pending_keys: Vec<EntityRef> = indices_by_key.keys().cloned().collect();
        let mut store_errors: Vec<(EntityRef, StoreError)> = Vec::new();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.sources.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    let msg = err.to_string();
                    store_errors.push((pending_keys[0].clone(), err));
                    for key in pending_keys.into_iter().skip(1) {
                        store_errors.push((key, StoreError::new(msg.clone())));
                    }
                    return Err(ResolveError::SettleStore(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            let mut existing_by_key: HashMap<EntityRef, Option<Versioned<SourceEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<EntityRef, SourceEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<EntityRef, SourceDemandUpdate> = HashMap::new();

            for key in &pending_keys {
                let Some(versioned) = existing_by_key.remove(key).flatten() else {
                    for &idx in &indices_by_key[key] {
                        outcomes[idx] = ResolutionSettleOutcome::NotFound;
                    }
                    continue;
                };

                let prev_state = versioned.state;
                let mut next_state = prev_state.clone();
                let mut any_matched_generation = false;

                for &idx in &indices_by_key[key] {
                    let completion = &completions[idx];
                    if completion.captured_generation != prev_state.generation {
                        outcomes[idx] = ResolutionSettleOutcome::StaleGeneration;
                        continue;
                    }
                    any_matched_generation = true;
                    next_state.apply_resolution_coverage(
                        &completion.relationship_id,
                        &completion.continuations,
                        completion.covered_through,
                        settled_at,
                    );
                }

                if any_matched_generation {
                    next_state.retain_continuations(
                        |rel_id, cont| {
                            catalog
                                .expand(&cont.view_id, &cont.view_dependency_id, rel_id)
                                .is_some()
                        },
                        settled_at,
                    );

                    for &idx in &indices_by_key[key] {
                        let completion = &completions[idx];
                        if completion.captured_generation != prev_state.generation {
                            continue;
                        }
                        let remaining = next_state
                            .impacts
                            .get(&completion.relationship_id)
                            .and_then(|impact| {
                                completion
                                    .continuations
                                    .iter()
                                    .filter_map(|c| impact.pending.get(c).map(|b| b.earliest))
                                    .min()
                            });
                        outcomes[idx] = match remaining {
                            Some(remaining_pending_since) => {
                                ResolutionSettleOutcome::PartiallyCovered {
                                    remaining_pending_since,
                                }
                            }
                            None => ResolutionSettleOutcome::Settled,
                        };
                    }
                }

                if next_state == prev_state {
                    continue;
                }

                let mut all_rels: BTreeSet<Arc<str>> = BTreeSet::new();
                all_rels.extend(prev_state.impacts.keys().cloned());
                all_rels.extend(next_state.impacts.keys().cloned());

                let mut rel_updates = Vec::new();
                for rel_id in all_rels {
                    let prev_impact = prev_state.impacts.get(&rel_id);
                    let next_impact = next_state.impacts.get(&rel_id);
                    if prev_impact != next_impact {
                        rel_updates.push(RelationshipDemandUpdate {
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

                let pending = match (next_state.eligible_at(), next_state.pending_since()) {
                    (Some(eligible_at), Some(pending_since)) => Some(PendingSchedule {
                        eligible_at,
                        pending_since,
                    }),
                    _ => None,
                };
                updates_by_key.insert(
                    key.clone(),
                    SourceDemandUpdate {
                        entity: key.clone(),
                        pending,
                        relationships: rel_updates,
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

            let outcome = match self.sources.write_many(&writes).await {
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
                    return Err(ResolveError::SettleStore(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            if !outcome.successes.is_empty() {
                let confirmed: Vec<SourceDemandUpdate> = outcome
                    .successes
                    .iter()
                    .filter_map(|k| updates_by_key.remove(k))
                    .collect();
                if !confirmed.is_empty() {
                    self.observer.on_sources_updated(&confirmed);
                }
            }

            store_errors.extend(outcome.store_errors);

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                return Err(ResolveError::SettleStore(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                }));
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(outcomes)
        } else {
            Err(ResolveError::SettleStore(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            }))
        }
    }

    async fn record_resolution_failures(
        &self,
        failures: &[ResolutionFailure],
    ) -> Result<Vec<RecordFailureOutcome>, ResolveError> {
        if failures.is_empty() {
            return Ok(Vec::new());
        }

        let mut indices_by_key: HashMap<EntityRef, Vec<usize>> = HashMap::new();
        for (idx, failure) in failures.iter().enumerate() {
            indices_by_key
                .entry(failure.entity.clone())
                .or_default()
                .push(idx);
        }

        let mut outcomes = vec![RecordFailureOutcome::NotFound; failures.len()];
        let mut pending_keys: Vec<EntityRef> = indices_by_key.keys().cloned().collect();
        let mut store_errors: Vec<(EntityRef, StoreError)> = Vec::new();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.sources.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    let msg = err.to_string();
                    store_errors.push((pending_keys[0].clone(), err));
                    for key in pending_keys.into_iter().skip(1) {
                        store_errors.push((key, StoreError::new(msg.clone())));
                    }
                    return Err(ResolveError::SettleStore(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            let mut existing_by_key: HashMap<EntityRef, Option<Versioned<SourceEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<EntityRef, SourceEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<EntityRef, SourceDemandUpdate> = HashMap::new();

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
                    outcomes[idx] = match next_state.record_resolution_failure(
                        &failure.relationship_id,
                        failure.retry_after,
                        failure.last_error.clone(),
                    ) {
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

                let mut rel_updates = Vec::new();
                for &idx in &indices_by_key[key] {
                    let rel_id = &failures[idx].relationship_id;
                    let prev_impact = prev_state.impacts.get(rel_id);
                    let next_impact = next_state.impacts.get(rel_id);
                    if prev_impact != next_impact {
                        rel_updates.push(RelationshipDemandUpdate {
                            relationship_id: rel_id.clone(),
                            pending: next_impact.and_then(|impact| {
                                Some(PendingSchedule {
                                    eligible_at: impact.eligible_at()?,
                                    pending_since: impact.pending_since()?,
                                })
                            }),
                        });
                    }
                }

                let pending = match (next_state.eligible_at(), next_state.pending_since()) {
                    (Some(eligible_at), Some(pending_since)) => Some(PendingSchedule {
                        eligible_at,
                        pending_since,
                    }),
                    _ => None,
                };
                updates_by_key.insert(
                    key.clone(),
                    SourceDemandUpdate {
                        entity: key.clone(),
                        pending,
                        relationships: rel_updates,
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

            let outcome = match self.sources.write_many(&writes).await {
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
                    return Err(ResolveError::SettleStore(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    }));
                }
            };

            if !outcome.successes.is_empty() {
                let confirmed: Vec<SourceDemandUpdate> = outcome
                    .successes
                    .iter()
                    .filter_map(|k| updates_by_key.remove(k))
                    .collect();
                if !confirmed.is_empty() {
                    self.observer.on_sources_updated(&confirmed);
                }
            }

            store_errors.extend(outcome.store_errors);

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                return Err(ResolveError::SettleStore(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                }));
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(outcomes)
        } else {
            Err(ResolveError::SettleStore(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            }))
        }
    }
}
