//! Garbage collection: CAS-guarded TTL sweeps via `scan_settled` (short-circuiting
//! on conflict) and reactive dangling-demand pruning via `GcCandidateReceiver` (retrying
//! CAS conflicts for live entities).

use super::{
    conditional_batch::{self, StateTransition},
    demand::DEFAULT_MAX_CAS_RETRIES,
    metrics::EntityMetrics,
    observer::{
        DemandObserver, GcCandidate, GcCandidateReceiver, NoopDemandObserver, SourceDemandUpdate,
        ViewDemandUpdate,
    },
};
use crate::{
    config::{CompiledCatalogHandle, ConfigStoreError, ProjectStore},
    model::{EntityRef, SystemWallClock, ViewEntityRef, WallClock, WallTime},
    store::{ConditionalWrite, SourceEntityStore, StoreError, ViewEntityStore},
};
use async_trait::async_trait;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};

/// Metrics / counts from a single GC pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvictionReport {
    pub evicted: usize,
    pub pruned: usize,
    pub skipped_not_found: usize,
    pub skipped_pending: usize,
    pub skipped_not_expired: usize,
    pub conflicts: usize,
}

/// Combined report from `GarbageCollector::run_cycle`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcCycleReport {
    pub sources: EvictionReport,
    pub views: EvictionReport,
    pub candidates_sources: EvictionReport,
    pub candidates_views: EvictionReport,
}

/// Configuration for the background GC loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcConfig {
    pub retention_ttl: Duration,
    pub interval: Duration,
    pub batch_limit: usize,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            retention_ttl: Duration::from_secs(3600),
            interval: Duration::from_secs(60),
            batch_limit: 256,
        }
    }
}

/// Errors encountered during garbage collection.
#[derive(Debug, thiserror::Error)]
pub enum GcError {
    #[error("failed to load project configuration during GC: {0}")]
    ConfigStore(#[from] ConfigStoreError),
    #[error("store error during GC: {0}")]
    Store(#[from] StoreError),
}

/// Coordinates TTL sweeps of settled records and reactive pruning of dangling demand.
#[async_trait]
pub trait GarbageCollector: Send + Sync {
    async fn sweep_settled_sources(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError>;

    async fn sweep_settled_views(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError>;

    async fn prune_candidates(
        &self,
        batch_limit: usize,
    ) -> Result<(EvictionReport, EvictionReport), GcError>;

    async fn wait_and_prune_candidates(
        &self,
        batch_limit: usize,
    ) -> Result<Option<(EvictionReport, EvictionReport)>, GcError>;

    async fn run_ttl_sweep(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<(EvictionReport, EvictionReport), GcError>;

    async fn run_cycle(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<GcCycleReport, GcError>;
}

/// Default `GarbageCollector` combining `scan_settled` TTL sweeps with `GcCandidateReceiver`.
pub struct DefaultGarbageCollector {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    observer: Arc<dyn DemandObserver>,
    candidates: Arc<GcCandidateReceiver>,
    clock: Arc<dyn WallClock>,
    max_cas_retries: usize,
    metrics: EntityMetrics,
}

impl DefaultGarbageCollector {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
        candidates: Arc<GcCandidateReceiver>,
    ) -> Self {
        Self {
            catalog,
            projects,
            sources,
            views,
            observer: Arc::new(NoopDemandObserver),
            candidates,
            clock: Arc::new(SystemWallClock),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
            metrics: EntityMetrics::disabled(),
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn DemandObserver>) -> Self {
        self.observer = observer;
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

    pub fn with_metrics(mut self, metrics: EntityMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    async fn prune_batch(
        &self,
        batch: Vec<GcCandidate>,
    ) -> Result<(EvictionReport, EvictionReport), GcError> {
        if batch.is_empty() {
            return Ok((EvictionReport::default(), EvictionReport::default()));
        }

        let mut source_keys = Vec::new();
        let mut view_keys = Vec::new();
        let mut project_ids: HashSet<Arc<str>> = HashSet::new();

        for candidate in batch {
            match candidate {
                GcCandidate::Source(key) => {
                    project_ids.insert(key.project_id.clone());
                    source_keys.push(key);
                }
                GcCandidate::View(key) => {
                    project_ids.insert(key.project_id.clone());
                    view_keys.push(key);
                }
            }
        }

        let catalog = self.catalog.current();
        let now = self.clock.now();
        let id_refs: Vec<&str> = project_ids.iter().map(AsRef::as_ref).collect();
        let projects = self.projects.get_projects(&id_refs).await?;
        let mut resolved_projects = HashMap::with_capacity(projects.len());
        for (pid, project) in &projects {
            resolved_projects.insert(pid.clone(), catalog.resolve_project(project));
        }

        let src_report = self
            .prune_source_candidates(source_keys, &catalog, &resolved_projects, now)
            .await?;
        self.metrics
            .record_gc_report("source", "candidate", &src_report);
        let view_report = self
            .prune_view_candidates(view_keys, &catalog, &resolved_projects)
            .await?;
        self.metrics
            .record_gc_report("view", "candidate", &view_report);

        Ok((src_report, view_report))
    }

    async fn prune_source_candidates(
        &self,
        mut pending_keys: Vec<EntityRef>,
        catalog: &crate::config::CompiledCatalog,
        resolved_projects: &HashMap<Arc<str>, crate::config::ResolvedProject<'_>>,
        now: WallTime,
    ) -> Result<EvictionReport, GcError> {
        let mut report = EvictionReport::default();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let step = conditional_batch::attempt_write_once(
                &*self.sources,
                &pending_keys,
                |key, current| {
                    let Some(prev_state) = current else {
                        report.skipped_not_found += 1;
                        return StateTransition::Unchanged;
                    };

                    let mut next_state = prev_state.clone();
                    let resolved = resolved_projects.get(&key.project_id);

                    next_state.retain_continuations(
                        |rel_id, cont| {
                            catalog
                                .expand(&cont.view_id, &cont.view_dependency_id, rel_id)
                                .is_some()
                                && resolved.is_some_and(|r| r.is_view_active(&cont.view_id))
                        },
                        now,
                    );

                    if next_state.impacts.is_empty() {
                        StateTransition::Delete {
                            committed: SourceDemandUpdate::from_deleted(key.clone(), &prev_state),
                        }
                    } else if next_state != prev_state {
                        let update = SourceDemandUpdate::from_full_diff(
                            key.clone(),
                            &prev_state,
                            &next_state,
                        );
                        StateTransition::Put {
                            state: next_state,
                            committed: Some(update),
                        }
                    } else {
                        if prev_state.has_pending() {
                            report.skipped_pending += 1;
                        } else {
                            report.skipped_not_expired += 1;
                        }
                        StateTransition::Unchanged
                    }
                },
            )
            .await
            .map_err(|err| GcError::Store(err.error))?;

            report.evicted += step.succeeded_deletes;
            report.pruned += step.successes.len() - step.succeeded_deletes;
            if !step.committed.is_empty() {
                let updates: Vec<SourceDemandUpdate> = step
                    .committed
                    .into_iter()
                    .map(|(rev, u)| u.with_revision(rev))
                    .collect();
                self.observer.on_sources_updated(&updates);
            }

            if let Some((_, err)) = step.store_errors.into_iter().next() {
                return Err(GcError::Store(err));
            }
            if step.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                report.conflicts += step.conflicts.len();
                break;
            }
            pending_keys = step.conflicts;
        }

        Ok(report)
    }

    async fn prune_view_candidates(
        &self,
        mut pending_keys: Vec<ViewEntityRef>,
        catalog: &crate::config::CompiledCatalog,
        resolved_projects: &HashMap<Arc<str>, crate::config::ResolvedProject<'_>>,
    ) -> Result<EvictionReport, GcError> {
        let mut report = EvictionReport::default();

        for attempt in 0..=self.max_cas_retries {
            if pending_keys.is_empty() {
                break;
            }

            let step = conditional_batch::attempt_write_once(
                &*self.views,
                &pending_keys,
                |key, current| {
                    let Some(state) = current else {
                        report.skipped_not_found += 1;
                        return StateTransition::Unchanged;
                    };

                    let is_retired = catalog.view(&key.view_id).is_none()
                        || resolved_projects.get(&key.project_id).is_none_or(|r| {
                            !r.is_incarnation_tracked(
                                &key.view_id,
                                &key.instance_id,
                                &key.incarnation,
                            )
                        });

                    if is_retired {
                        StateTransition::Delete {
                            committed: state
                                .has_pending()
                                .then(|| ViewDemandUpdate::cleared(key.clone())),
                        }
                    } else {
                        if state.has_pending() {
                            report.skipped_pending += 1;
                        } else {
                            report.skipped_not_expired += 1;
                        }
                        StateTransition::Unchanged
                    }
                },
            )
            .await
            .map_err(|err| GcError::Store(err.error))?;

            report.evicted += step.succeeded_deletes;
            if !step.committed.is_empty() {
                let updates: Vec<ViewDemandUpdate> = step
                    .committed
                    .into_iter()
                    .map(|(rev, u)| u.with_revision(rev))
                    .collect();
                self.observer.on_views_updated(&updates);
            }

            if let Some((_, err)) = step.store_errors.into_iter().next() {
                return Err(GcError::Store(err));
            }
            if step.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                report.conflicts += step.conflicts.len();
                break;
            }
            pending_keys = step.conflicts;
        }

        Ok(report)
    }
}

#[async_trait]
impl GarbageCollector for DefaultGarbageCollector {
    async fn sweep_settled_sources(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError> {
        let mut report = EvictionReport::default();
        let candidates = self.sources.scan_settled(cutoff, batch_limit).await?;
        if candidates.is_empty() {
            return Ok(report);
        }
        let writes: Vec<_> = candidates
            .into_iter()
            .map(|(entity, expected)| ConditionalWrite::Delete { entity, expected })
            .collect();
        let outcome = self.sources.write_many(&writes).await?;
        report.evicted = outcome.successes.len();
        report.conflicts = outcome.conflicts.len();
        if let Some((_, err)) = outcome.store_errors.into_iter().next() {
            let err = GcError::Store(err);
            self.metrics.record_gc_error(&err);
            return Err(err);
        }
        self.metrics.record_gc_report("source", "settled", &report);
        Ok(report)
    }

    async fn sweep_settled_views(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError> {
        let mut report = EvictionReport::default();
        let candidates = self.views.scan_settled(cutoff, batch_limit).await?;
        if candidates.is_empty() {
            return Ok(report);
        }
        let writes: Vec<_> = candidates
            .into_iter()
            .map(|(entity, expected)| ConditionalWrite::Delete { entity, expected })
            .collect();
        let outcome = self.views.write_many(&writes).await?;
        report.evicted = outcome.successes.len();
        report.conflicts = outcome.conflicts.len();
        if let Some((_, err)) = outcome.store_errors.into_iter().next() {
            let err = GcError::Store(err);
            self.metrics.record_gc_error(&err);
            return Err(err);
        }
        self.metrics.record_gc_report("view", "settled", &report);
        Ok(report)
    }

    async fn prune_candidates(
        &self,
        batch_limit: usize,
    ) -> Result<(EvictionReport, EvictionReport), GcError> {
        let batch = self.candidates.drain_ready(batch_limit).await;
        self.prune_batch(batch).await
    }

    async fn wait_and_prune_candidates(
        &self,
        batch_limit: usize,
    ) -> Result<Option<(EvictionReport, EvictionReport)>, GcError> {
        let Some(batch) = self.candidates.recv_batch(batch_limit).await else {
            return Ok(None);
        };
        let reports = self.prune_batch(batch).await?;
        Ok(Some(reports))
    }

    async fn run_ttl_sweep(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<(EvictionReport, EvictionReport), GcError> {
        let ttl_ms = u64::try_from(retention_ttl.as_millis()).unwrap_or(u64::MAX);
        let cutoff = WallTime(self.clock.now().0.saturating_sub(ttl_ms));
        let sources = self.sweep_settled_sources(cutoff, batch_limit).await?;
        let views = self.sweep_settled_views(cutoff, batch_limit).await?;
        Ok((sources, views))
    }

    async fn run_cycle(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<GcCycleReport, GcError> {
        let (candidates_sources, candidates_views) = self.prune_candidates(batch_limit).await?;
        let (sources, views) = self.run_ttl_sweep(retention_ttl, batch_limit).await?;

        Ok(GcCycleReport {
            sources,
            views,
            candidates_sources,
            candidates_views,
        })
    }
}

/// Handle to a running background GC loop, supporting graceful shutdown.
pub struct GcHandle {
    shutdown_tx: watch::Sender<bool>,
    join: JoinHandle<()>,
}

impl GcHandle {
    /// Signal the background GC loop to stop and wait for it to finish.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;
    }
}

/// Spawn a background GC loop that drains reactive candidates on demand and runs
/// TTL sweeps on `config.interval`.
pub fn start_gc_background(gc: Arc<dyn GarbageCollector>, config: GcConfig) -> GcHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let join = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Consume the immediate first tick so startup doesn't run a redundant sweep.
        ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                res = gc.wait_and_prune_candidates(config.batch_limit) => {
                    if matches!(res, Ok(None)) {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let _ = gc.run_cycle(config.retention_ttl, config.batch_limit).await;
                }
            }
        }
    });

    GcHandle { shutdown_tx, join }
}

/// Spawn a background loop that drains reactive `GcCandidate` pruning hints only (owned by `scheduler`).
pub fn start_reactive_gc_background(gc: Arc<dyn GarbageCollector>, batch_limit: usize) -> GcHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let join = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                res = gc.wait_and_prune_candidates(batch_limit) => {
                    if matches!(res, Ok(None)) {
                        break;
                    }
                }
            }
        }
    });

    GcHandle { shutdown_tx, join }
}

/// Spawn a background loop that runs periodic `scan_settled` TTL sweeps only (owned by `housekeeper`).
pub fn start_ttl_sweep_background(gc: Arc<dyn GarbageCollector>, config: GcConfig) -> GcHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let join = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let _ = gc.run_ttl_sweep(config.retention_ttl, config.batch_limit).await;
                }
            }
        }
    });

    GcHandle { shutdown_tx, join }
}
