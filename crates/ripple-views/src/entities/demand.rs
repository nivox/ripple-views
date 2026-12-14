//! Shared CAS read-modify-write demand merger for ingestion and resolution.

use super::{
    coalescer::{CoalescerConfig, KeyedCoalescer, WaveHandle},
    conditional_batch::{self, StateTransition},
    observer::{
        DemandObserver, GenerationGenerator, NoopDemandObserver, SourceDemandUpdate,
        UuidGenerationGenerator, ViewDemandUpdate,
    },
};
use crate::{
    model::{
        Bounds, EntityRef, ImpactContinuation, Metadata, MetadataLimits, RefreshDemand,
        RefreshTiming, SourceEntityState, ViewEntityRef, ViewEntityState, ViewStatus,
    },
    store::{
        EntityStateStore, SourceEntityStore, StoreError, StoreErrorKind, StoreRevision,
        ViewEntityStore,
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    hash::Hash,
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

/// Builder for `DemandWriter` with sensible defaults for optional collaborators and config.
pub struct DemandWriterBuilder {
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    observer: Arc<dyn DemandObserver>,
    generations: Arc<dyn GenerationGenerator>,
    metadata_limits: MetadataLimits,
    max_cas_retries: usize,
    coalescing: CoalescerConfig,
}

impl DemandWriterBuilder {
    pub fn new(sources: Arc<dyn SourceEntityStore>, views: Arc<dyn ViewEntityStore>) -> Self {
        Self {
            sources,
            views,
            observer: Arc::new(NoopDemandObserver),
            generations: Arc::new(UuidGenerationGenerator),
            metadata_limits: MetadataLimits::default(),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
            coalescing: CoalescerConfig::default(),
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn DemandObserver>) -> Self {
        self.observer = observer;
        self
    }

    pub fn with_generations(mut self, generations: Arc<dyn GenerationGenerator>) -> Self {
        self.generations = generations;
        self
    }

    pub fn with_metadata_limits(mut self, metadata_limits: MetadataLimits) -> Self {
        self.metadata_limits = metadata_limits;
        self
    }

    pub fn with_max_cas_retries(mut self, max_cas_retries: usize) -> Self {
        self.max_cas_retries = max_cas_retries;
        self
    }

    pub fn with_coalescing(mut self, coalescing: CoalescerConfig) -> Self {
        self.coalescing = coalescing;
        self
    }

    pub fn build(self) -> DemandWriter {
        let metadata_limits = self.metadata_limits;
        let coalescing = self.coalescing;
        let inner = Arc::new(DemandWriterInner {
            sources: self.sources,
            views: self.views,
            observer: self.observer,
            generations: self.generations,
            metadata_limits,
            max_cas_retries: self.max_cas_retries,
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

        DemandWriter {
            inner,
            source_coalescer,
            view_coalescer,
        }
    }
}

impl DemandWriter {
    pub fn new(sources: Arc<dyn SourceEntityStore>, views: Arc<dyn ViewEntityStore>) -> Self {
        Self::builder(sources, views).build()
    }

    pub fn builder(
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
    ) -> DemandWriterBuilder {
        DemandWriterBuilder::new(sources, views)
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
    fn plan_source_demand_write(
        &self,
        key: &EntityRef,
        delta: &SourceDemandDelta,
        current: Option<SourceEntityState>,
    ) -> StateTransition<SourceEntityState, SourceDemandUpdate> {
        let mut next_state = current.clone().unwrap_or_else(|| SourceEntityState {
            entity: key.clone(),
            generation: self.generations.next_generation(),
            metadata: Metadata::new(),
            impacts: BTreeMap::new(),
            settled_at: None,
        });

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

        if current.as_ref() == Some(&next_state) {
            return StateTransition::Unchanged;
        }

        let update = SourceDemandUpdate::from_diff(
            key.clone(),
            current.as_ref(),
            &next_state,
            delta.impacts.keys().cloned(),
        );

        StateTransition::Put {
            state: next_state,
            committed: Some(update),
        }
    }

    fn plan_view_demand_write(
        &self,
        key: &ViewEntityRef,
        delta: &ViewDemandDelta,
        current: Option<ViewEntityState>,
    ) -> StateTransition<ViewEntityState, ViewDemandUpdate> {
        let next_state = match current {
            Some(prev) => {
                let mut next = prev.clone();
                next.apply_demand(
                    delta.bounds,
                    delta.metadata.clone(),
                    &delta.timing,
                    &self.metadata_limits,
                );
                if next == prev {
                    return StateTransition::Unchanged;
                }
                next
            }
            None => {
                let mut md = Metadata::new();
                if !delta.metadata.is_empty() {
                    md.merge(delta.metadata.clone(), &self.metadata_limits);
                    md.prune_before(delta.bounds.earliest);
                }
                ViewEntityState {
                    entity: key.clone(),
                    generation: self.generations.next_generation(),
                    status: ViewStatus::Pending {
                        demand: RefreshDemand::new(delta.bounds, md, &delta.timing),
                        coverage: None,
                    },
                }
            }
        };

        let update = ViewDemandUpdate::from_state(key.clone(), &next_state);
        StateTransition::Put {
            state: next_state,
            committed: Some(update),
        }
    }

    async fn execute_wave<K, S, D, M, Store, Plan, Notify>(
        &self,
        store: &Store,
        deltas: HashMap<K, D>,
        mut handle: WaveHandle<K, D, KeyDemandFailure>,
        mut plan_write: Plan,
        mut notify: Notify,
    ) where
        K: Eq + Hash + Clone + Send + Sync + 'static,
        D: Send + 'static,
        Store: EntityStateStore<K, S> + ?Sized,
        Plan: FnMut(&K, &D, Option<S>) -> StateTransition<S, M>,
        Notify: FnMut(Vec<(StoreRevision, M)>),
    {
        let mut pending_keys: Vec<K> = deltas.keys().cloned().collect();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }
            match conditional_batch::attempt_write_once(store, &pending_keys, |key, current| {
                plan_write(key, &deltas[key], current)
            })
            .await
            {
                Ok(step) => {
                    if !step.no_ops.is_empty() {
                        handle.complete_ok(step.no_ops);
                    }
                    if !step.committed.is_empty() {
                        notify(step.committed);
                    }
                    if !step.successes.is_empty() {
                        handle.complete_ok(step.successes.into_iter().map(|(k, _)| k));
                    }
                    if !step.store_errors.is_empty() {
                        handle.complete_err(
                            step.store_errors.into_iter().map(|(k, e)| {
                                (k, KeyDemandFailure::Store(e.kind(), e.to_string()))
                            }),
                        );
                    }
                    if step.conflicts.is_empty() {
                        break;
                    }
                    if attempt == self.max_cas_retries {
                        handle.complete_err(
                            step.conflicts
                                .into_iter()
                                .map(|k| (k, KeyDemandFailure::CasExhausted)),
                        );
                        return;
                    }
                    pending_keys = step.conflicts;
                }
                Err(err) => {
                    handle.complete_all_err(KeyDemandFailure::Store(
                        err.error.kind(),
                        err.error.to_string(),
                    ));
                    return;
                }
            }
        }
    }

    async fn execute_source_wave(
        &self,
        deltas: HashMap<EntityRef, SourceDemandDelta>,
        handle: WaveHandle<EntityRef, SourceDemandDelta, KeyDemandFailure>,
    ) {
        self.execute_wave(
            &*self.sources,
            deltas,
            handle,
            |key, delta, current| self.plan_source_demand_write(key, delta, current),
            |updates| {
                let updates: Vec<SourceDemandUpdate> = updates
                    .into_iter()
                    .map(|(rev, u)| u.with_revision(rev))
                    .collect();
                self.observer.on_sources_updated(&updates);
            },
        )
        .await;
    }

    async fn execute_view_wave(
        &self,
        deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
        handle: WaveHandle<ViewEntityRef, ViewDemandDelta, KeyDemandFailure>,
    ) {
        self.execute_wave(
            &*self.views,
            deltas,
            handle,
            |key, delta, current| self.plan_view_demand_write(key, delta, current),
            |updates| {
                let updates: Vec<ViewDemandUpdate> = updates
                    .into_iter()
                    .map(|(rev, u)| u.with_revision(rev))
                    .collect();
                self.observer.on_views_updated(&updates);
            },
        )
        .await;
    }

    async fn apply_source_demands_direct(
        &self,
        deltas: HashMap<EntityRef, SourceDemandDelta>,
    ) -> Result<(), DemandWriteError<EntityRef>> {
        let keys: Vec<EntityRef> = deltas.keys().cloned().collect();
        let outcome = conditional_batch::attempt_write_with_retries(
            &*self.sources,
            keys,
            self.max_cas_retries,
            |key, current| self.plan_source_demand_write(key, &deltas[key], current),
        )
        .await;

        if !outcome.committed.is_empty() {
            let updates: Vec<SourceDemandUpdate> = outcome
                .committed
                .iter()
                .map(|(rev, u)| u.clone().with_revision(rev.clone()))
                .collect();
            self.observer.on_sources_updated(&updates);
        }
        outcome.into_demand_write_result()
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

        let keys: Vec<ViewEntityRef> = deltas.keys().cloned().collect();
        let outcome = conditional_batch::attempt_write_with_retries(
            &*self.views,
            keys,
            self.max_cas_retries,
            |key, current| self.plan_view_demand_write(key, &deltas[key], current),
        )
        .await;

        if !outcome.committed.is_empty() {
            let updates: Vec<ViewDemandUpdate> = outcome
                .committed
                .iter()
                .map(|(rev, u)| u.clone().with_revision(rev.clone()))
                .collect();
            self.observer.on_views_updated(&updates);
        }
        outcome.into_demand_write_result()
    }
}
