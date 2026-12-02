//! Shared CAS read-modify-write demand merger for ingestion and resolution.

use super::{
    coalescer::{CoalescerConfig, KeyedCoalescer, WaveHandle},
    observer::{
        DemandObserver, GenerationGenerator, PendingSchedule, RelationshipDemandUpdate,
        SourceDemandUpdate, ViewDemandUpdate,
    },
};
use crate::{
    model::{
        Bounds, EntityRef, ImpactContinuation, Metadata, MetadataLimits, RefreshDemand,
        RefreshTiming, SourceEntityState, ViewEntityRef, ViewEntityState, ViewStatus,
    },
    store::{
        ConditionalWrite, SourceEntityStore, StoreError, StoreErrorKind, Versioned, ViewEntityStore,
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

pub const DEFAULT_MAX_CAS_RETRIES: usize = 8;

/// Pending source demand delta for a single `EntityRef`, grouped by `relationship_id`
/// and deduplicated by `ImpactContinuation`.
#[derive(Clone, Debug, Default)]
pub struct SourceDemandDelta {
    pub impacts: BTreeMap<Arc<str>, BTreeMap<ImpactContinuation, Bounds>>,
    pub metadata: Metadata,
}

impl SourceDemandDelta {
    pub fn insert_impact(
        &mut self,
        relationship_id: Arc<str>,
        continuation: ImpactContinuation,
        bounds: Bounds,
    ) {
        self.impacts
            .entry(relationship_id)
            .or_default()
            .entry(continuation)
            .and_modify(|existing| *existing = existing.merge(bounds))
            .or_insert(bounds);
    }

    pub fn merge(&mut self, other: Self, limits: &MetadataLimits) {
        for (rel_id, continuations) in other.impacts {
            let target = self.impacts.entry(rel_id).or_default();
            for (continuation, bounds) in continuations {
                target
                    .entry(continuation)
                    .and_modify(|existing| *existing = existing.merge(bounds))
                    .or_insert(bounds);
            }
        }
        if !other.metadata.is_empty() {
            self.metadata.merge(other.metadata, limits);
        }
    }
}

/// Pending view refresh demand delta for a single `ViewEntityRef`.
#[derive(Clone, Debug)]
pub struct ViewDemandDelta {
    pub bounds: Bounds,
    pub timing: RefreshTiming,
    pub metadata: Metadata,
}

impl ViewDemandDelta {
    pub fn merge(&mut self, other: Self, limits: &MetadataLimits) {
        self.bounds = self.bounds.merge(other.bounds);
        if !other.metadata.is_empty() {
            self.metadata.merge(other.metadata, limits);
        }
        self.timing = other.timing;
    }
}

#[derive(Clone, Debug)]
pub(crate) enum KeyDemandFailure {
    Store(StoreErrorKind, String),
    CasExhausted,
}

impl KeyDemandFailure {
    fn into_demand_write_error<K>(errors: Vec<(K, Self)>) -> DemandWriteError<K> {
        let mut store_errors = Vec::new();
        let mut cas_exhausted = Vec::new();
        for (key, err) in errors {
            match err {
                Self::Store(kind, msg) => {
                    store_errors.push((key, StoreError::with_kind(kind, msg)))
                }
                Self::CasExhausted => cas_exhausted.push(key),
            }
        }
        DemandWriteError {
            store_errors,
            cas_exhausted,
        }
    }
}

/// Errors encountered while durably applying demand deltas.
#[derive(Debug, thiserror::Error)]
#[error(
    "demand write failed ({} store error(s), {} CAS conflict(s) exhausted)",
    store_errors.len(),
    cas_exhausted.len()
)]
pub struct DemandWriteError<K> {
    pub store_errors: Vec<(K, StoreError)>,
    pub cas_exhausted: Vec<K>,
}

impl<K> DemandWriteError<K> {
    pub fn is_empty(&self) -> bool {
        self.store_errors.is_empty() && self.cas_exhausted.is_empty()
    }
}

/// Shared CAS RMW helper for merging source and view demand and notifying `DemandObserver`.
#[derive(Clone)]
pub struct DemandWriter {
    inner: Arc<DemandWriterInner>,
    source_coalescer: Option<Arc<KeyedCoalescer<EntityRef, SourceDemandDelta, KeyDemandFailure>>>,
    view_coalescer: Option<Arc<KeyedCoalescer<ViewEntityRef, ViewDemandDelta, KeyDemandFailure>>>,
}

struct DemandWriterInner {
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    observer: Arc<dyn DemandObserver>,
    generations: Arc<dyn GenerationGenerator>,
    metadata_limits: MetadataLimits,
    max_cas_retries: usize,
}

impl DemandWriter {
    pub fn new(
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
        observer: Arc<dyn DemandObserver>,
        generations: Arc<dyn GenerationGenerator>,
        metadata_limits: MetadataLimits,
        max_cas_retries: usize,
    ) -> Self {
        Self::with_coalescing(
            sources,
            views,
            observer,
            generations,
            metadata_limits,
            max_cas_retries,
            CoalescerConfig::default(),
        )
    }

    pub fn with_coalescing(
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
        observer: Arc<dyn DemandObserver>,
        generations: Arc<dyn GenerationGenerator>,
        metadata_limits: MetadataLimits,
        max_cas_retries: usize,
        coalescing: CoalescerConfig,
    ) -> Self {
        let inner = Arc::new(DemandWriterInner {
            sources,
            views,
            observer,
            generations,
            metadata_limits,
            max_cas_retries,
        });

        let (source_coalescer, view_coalescer) = if coalescing.enabled {
            let src_limits = metadata_limits;
            let src_inner = inner.clone();
            let src = KeyedCoalescer::new(
                coalescing,
                move |acc: &mut SourceDemandDelta, next| acc.merge(next, &src_limits),
                move |deltas, handle| {
                    let inner = src_inner.clone();
                    Box::pin(async move {
                        inner.execute_source_wave(deltas, handle).await;
                    })
                },
                || {
                    KeyDemandFailure::Store(
                        StoreErrorKind::Backend,
                        "coalescer wave panicked".into(),
                    )
                },
            );

            let view_limits = metadata_limits;
            let view_inner = inner.clone();
            let view = KeyedCoalescer::new(
                coalescing,
                move |acc: &mut ViewDemandDelta, next| acc.merge(next, &view_limits),
                move |deltas, handle| {
                    let inner = view_inner.clone();
                    Box::pin(async move {
                        inner.execute_view_wave(deltas, handle).await;
                    })
                },
                || {
                    KeyDemandFailure::Store(
                        StoreErrorKind::Backend,
                        "coalescer wave panicked".into(),
                    )
                },
            );
            (Some(src), Some(view))
        } else {
            (None, None)
        };

        Self {
            inner,
            source_coalescer,
            view_coalescer,
        }
    }

    /// Durably merge source demand deltas into `SourceEntityStore`, retrying CAS conflicts
    /// and notifying `DemandObserver` strictly for confirmed `WriteOutcome::Success` keys.
    pub async fn apply_source_demands(
        &self,
        deltas: HashMap<EntityRef, SourceDemandDelta>,
    ) -> Result<(), DemandWriteError<EntityRef>> {
        if deltas.is_empty() {
            return Ok(());
        }
        if let Some(coalescer) = &self.source_coalescer {
            let errors = coalescer.submit(deltas).await;
            if errors.is_empty() {
                Ok(())
            } else {
                Err(KeyDemandFailure::into_demand_write_error(errors))
            }
        } else {
            self.inner.apply_source_demands_direct(deltas).await
        }
    }

    /// Durably merge view refresh demand deltas into `ViewEntityStore`, retrying CAS conflicts
    /// and notifying `DemandObserver` strictly for confirmed `WriteOutcome::Success` keys.
    pub async fn apply_view_demands(
        &self,
        deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
    ) -> Result<(), DemandWriteError<ViewEntityRef>> {
        if deltas.is_empty() {
            return Ok(());
        }
        if let Some(coalescer) = &self.view_coalescer {
            let errors = coalescer.submit(deltas).await;
            if errors.is_empty() {
                Ok(())
            } else {
                Err(KeyDemandFailure::into_demand_write_error(errors))
            }
        } else {
            self.inner.apply_view_demands(deltas).await
        }
    }
}

impl DemandWriterInner {
    async fn execute_source_wave(
        &self,
        deltas: HashMap<EntityRef, SourceDemandDelta>,
        mut handle: WaveHandle<EntityRef, SourceDemandDelta, KeyDemandFailure>,
    ) {
        let mut pending_keys: Vec<EntityRef> = deltas.keys().cloned().collect();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.sources.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    handle.complete_all_err(KeyDemandFailure::Store(err.kind(), err.to_string()));
                    return;
                }
            };

            let mut existing_by_key: HashMap<EntityRef, Option<Versioned<SourceEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<EntityRef, SourceEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<EntityRef, SourceDemandUpdate> = HashMap::new();
            let mut no_op_keys: Vec<EntityRef> = Vec::new();

            for key in &pending_keys {
                let delta = &deltas[key];
                let existing = existing_by_key.remove(key).flatten();

                let (expected, prev_state, mut next_state) = match existing {
                    Some(versioned) => {
                        let next = versioned.state.clone();
                        (Some(versioned.revision), Some(versioned.state), next)
                    }
                    None => {
                        let fresh = SourceEntityState {
                            entity: key.clone(),
                            generation: self.generations.next_generation(),
                            metadata: Metadata::new(),
                            impacts: BTreeMap::new(),
                            settled_at: None,
                        };
                        (None, None, fresh)
                    }
                };

                let mut any_applied = false;
                for (rel_id, continuations) in &delta.impacts {
                    for (continuation, bounds) in continuations {
                        if next_state.apply_demand(
                            rel_id.clone(),
                            continuation.clone(),
                            *bounds,
                            Metadata::new(),
                            &self.metadata_limits,
                        ) {
                            any_applied = true;
                        }
                    }
                }
                if any_applied && !delta.metadata.is_empty() {
                    next_state
                        .metadata
                        .merge(delta.metadata.clone(), &self.metadata_limits);
                    if let Some(min_earliest) = next_state.pending_since() {
                        next_state.metadata.prune_before(min_earliest);
                    }
                }

                if let Some(prev) = &prev_state
                    && &next_state == prev
                {
                    no_op_keys.push(key.clone());
                    continue;
                }

                let mut rel_updates = Vec::new();
                for rel_id in delta.impacts.keys() {
                    let prev_impact = prev_state.as_ref().and_then(|s| s.impacts.get(rel_id));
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
                    expected,
                    state: next_state,
                });
            }

            if !no_op_keys.is_empty() {
                handle.complete_ok(no_op_keys);
            }

            if writes.is_empty() {
                break;
            }

            let outcome = match self.sources.write_many(&writes).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    handle.complete_all_err(KeyDemandFailure::Store(err.kind(), err.to_string()));
                    return;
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
                handle.complete_ok(outcome.successes);
            }

            if !outcome.store_errors.is_empty() {
                handle.complete_err(
                    outcome
                        .store_errors
                        .into_iter()
                        .map(|(k, e)| (k, KeyDemandFailure::Store(e.kind(), e.to_string()))),
                );
            }

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                handle.complete_err(
                    outcome
                        .conflicts
                        .into_iter()
                        .map(|k| (k, KeyDemandFailure::CasExhausted)),
                );
                return;
            }
            pending_keys = outcome.conflicts;
        }
    }

    async fn execute_view_wave(
        &self,
        deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
        mut handle: WaveHandle<ViewEntityRef, ViewDemandDelta, KeyDemandFailure>,
    ) {
        let mut pending_keys: Vec<ViewEntityRef> = deltas.keys().cloned().collect();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let read_results = match self.views.read_many(&pending_keys).await {
                Ok(results) => results,
                Err(err) => {
                    handle.complete_all_err(KeyDemandFailure::Store(err.kind(), err.to_string()));
                    return;
                }
            };

            let mut existing_by_key: HashMap<ViewEntityRef, Option<Versioned<ViewEntityState>>> =
                HashMap::with_capacity(read_results.len());
            for (key, value) in read_results {
                existing_by_key.insert(key, value);
            }

            let mut writes: Vec<ConditionalWrite<ViewEntityRef, ViewEntityState>> = Vec::new();
            let mut updates_by_key: HashMap<ViewEntityRef, ViewDemandUpdate> = HashMap::new();
            let mut no_op_keys: Vec<ViewEntityRef> = Vec::new();

            for key in &pending_keys {
                let delta = &deltas[key];
                let existing = existing_by_key.remove(key).flatten();

                let (expected, next_state) = match existing {
                    Some(versioned) => {
                        let mut next = versioned.state.clone();
                        next.apply_demand(
                            delta.bounds,
                            delta.metadata.clone(),
                            &delta.timing,
                            &self.metadata_limits,
                        );
                        if next == versioned.state {
                            no_op_keys.push(key.clone());
                            continue;
                        }
                        (Some(versioned.revision), next)
                    }
                    None => {
                        let mut md = Metadata::new();
                        if !delta.metadata.is_empty() {
                            md.merge(delta.metadata.clone(), &self.metadata_limits);
                            md.prune_before(delta.bounds.earliest);
                        }
                        let fresh = ViewEntityState {
                            entity: key.clone(),
                            generation: self.generations.next_generation(),
                            status: ViewStatus::Pending {
                                demand: RefreshDemand::new(delta.bounds, md, &delta.timing),
                                coverage: None,
                            },
                        };
                        (None, fresh)
                    }
                };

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
                    expected,
                    state: next_state,
                });
            }

            if !no_op_keys.is_empty() {
                handle.complete_ok(no_op_keys);
            }

            if writes.is_empty() {
                break;
            }

            let outcome = match self.views.write_many(&writes).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    handle.complete_all_err(KeyDemandFailure::Store(err.kind(), err.to_string()));
                    return;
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
                handle.complete_ok(outcome.successes);
            }

            if !outcome.store_errors.is_empty() {
                handle.complete_err(
                    outcome
                        .store_errors
                        .into_iter()
                        .map(|(k, e)| (k, KeyDemandFailure::Store(e.kind(), e.to_string()))),
                );
            }

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                handle.complete_err(
                    outcome
                        .conflicts
                        .into_iter()
                        .map(|k| (k, KeyDemandFailure::CasExhausted)),
                );
                return;
            }
            pending_keys = outcome.conflicts;
        }
    }

    async fn apply_source_demands_direct(
        &self,
        deltas: HashMap<EntityRef, SourceDemandDelta>,
    ) -> Result<(), DemandWriteError<EntityRef>> {
        let mut pending_keys: Vec<EntityRef> = deltas.keys().cloned().collect();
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
                    return Err(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    });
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
                let delta = &deltas[key];
                let existing = existing_by_key.remove(key).flatten();

                let (expected, prev_state, mut next_state) = match existing {
                    Some(versioned) => {
                        let next = versioned.state.clone();
                        (Some(versioned.revision), Some(versioned.state), next)
                    }
                    None => {
                        let fresh = SourceEntityState {
                            entity: key.clone(),
                            generation: self.generations.next_generation(),
                            metadata: Metadata::new(),
                            impacts: BTreeMap::new(),
                            settled_at: None,
                        };
                        (None, None, fresh)
                    }
                };

                let mut any_applied = false;
                for (rel_id, continuations) in &delta.impacts {
                    for (continuation, bounds) in continuations {
                        if next_state.apply_demand(
                            rel_id.clone(),
                            continuation.clone(),
                            *bounds,
                            Metadata::new(),
                            &self.metadata_limits,
                        ) {
                            any_applied = true;
                        }
                    }
                }
                if any_applied && !delta.metadata.is_empty() {
                    next_state
                        .metadata
                        .merge(delta.metadata.clone(), &self.metadata_limits);
                    if let Some(min_earliest) = next_state.pending_since() {
                        next_state.metadata.prune_before(min_earliest);
                    }
                }

                if let Some(prev) = &prev_state
                    && &next_state == prev
                {
                    continue;
                }

                let mut rel_updates = Vec::new();
                for rel_id in delta.impacts.keys() {
                    let prev_impact = prev_state.as_ref().and_then(|s| s.impacts.get(rel_id));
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
                    expected,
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
                    return Err(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    });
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
                return Err(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                });
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(())
        } else {
            Err(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            })
        }
    }

    /// Durably merge view refresh demand deltas into `ViewEntityStore`, retrying CAS conflicts
    /// and notifying `DemandObserver` strictly for confirmed `WriteOutcome::Success` keys.
    pub async fn apply_view_demands(
        &self,
        deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
    ) -> Result<(), DemandWriteError<ViewEntityRef>> {
        if deltas.is_empty() {
            return Ok(());
        }

        let mut pending_keys: Vec<ViewEntityRef> = deltas.keys().cloned().collect();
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
                    return Err(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    });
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
                let delta = &deltas[key];
                let existing = existing_by_key.remove(key).flatten();

                let (expected, next_state) = match existing {
                    Some(versioned) => {
                        let mut next = versioned.state.clone();
                        next.apply_demand(
                            delta.bounds,
                            delta.metadata.clone(),
                            &delta.timing,
                            &self.metadata_limits,
                        );
                        if next == versioned.state {
                            continue;
                        }
                        (Some(versioned.revision), next)
                    }
                    None => {
                        let mut md = Metadata::new();
                        if !delta.metadata.is_empty() {
                            md.merge(delta.metadata.clone(), &self.metadata_limits);
                            md.prune_before(delta.bounds.earliest);
                        }
                        let fresh = ViewEntityState {
                            entity: key.clone(),
                            generation: self.generations.next_generation(),
                            status: ViewStatus::Pending {
                                demand: RefreshDemand::new(delta.bounds, md, &delta.timing),
                                coverage: None,
                            },
                        };
                        (None, fresh)
                    }
                };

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
                    expected,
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
                    return Err(DemandWriteError {
                        store_errors,
                        cas_exhausted: Vec::new(),
                    });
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
                return Err(DemandWriteError {
                    store_errors,
                    cas_exhausted: outcome.conflicts,
                });
            }
            pending_keys = outcome.conflicts;
        }

        if store_errors.is_empty() {
            Ok(())
        } else {
            Err(DemandWriteError {
                store_errors,
                cas_exhausted: Vec::new(),
            })
        }
    }
}
