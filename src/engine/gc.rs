//! Garbage collection: CAS-guarded TTL sweeps via `scan_settled` (short-circuiting
//! on conflict) and reactive dangling-demand pruning via `GcCandidateReceiver` (retrying
//! CAS conflicts for live entities).

use super::{
    metrics::EngineMetrics,
    observer::{
        DemandObserver, GcCandidate, GcCandidateReceiver, PendingSchedule,
        RelationshipDemandUpdate, SourceDemandUpdate, ViewDemandUpdate,
    },
};
use crate::{
    config::{CompiledCatalogHandle, ConfigStoreError, ProjectStore},
    model::{EntityRef, ViewEntityRef, WallClock, WallTime},
    store::{ConditionalWrite, SourceEntityStore, StoreError, ViewEntityStore},
};
use async_trait::async_trait;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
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
    metrics: EngineMetrics,
}

impl DefaultGarbageCollector {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
        observer: Arc<dyn DemandObserver>,
        candidates: Arc<GcCandidateReceiver>,
        clock: Arc<dyn WallClock>,
        max_cas_retries: usize,
        metrics: EngineMetrics,
    ) -> Self {
        Self {
            catalog,
            projects,
            sources,
            views,
            observer,
            candidates,
            clock,
            max_cas_retries,
            metrics,
        }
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

            let read_results = self.sources.read_many(&pending_keys).await?;
            let mut writes = Vec::new();
            let mut delete_keys = HashSet::new();
            let mut updates_by_key: HashMap<EntityRef, SourceDemandUpdate> = HashMap::new();

            for (key, maybe_versioned) in read_results {
                let Some(versioned) = maybe_versioned else {
                    report.skipped_not_found += 1;
                    continue;
                };

                let prev_state = versioned.state;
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
                    if prev_state.has_pending() {
                        let rels = prev_state
                            .impacts
                            .iter()
                            .filter(|(_, impact)| impact.has_pending())
                            .map(|(rel_id, _)| RelationshipDemandUpdate {
                                relationship_id: rel_id.clone(),
                                pending: None,
                            })
                            .collect();
                        updates_by_key.insert(
                            key.clone(),
                            SourceDemandUpdate {
                                entity: key.clone(),
                                pending: None,
                                relationships: rels,
                            },
                        );
                    }
                    delete_keys.insert(key.clone());
                    writes.push(ConditionalWrite::Delete {
                        entity: key,
                        expected: versioned.revision,
                    });
                } else if next_state != prev_state {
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
                } else if prev_state.has_pending() {
                    report.skipped_pending += 1;
                } else {
                    report.skipped_not_expired += 1;
                }
            }

            if writes.is_empty() {
                break;
            }

            let outcome = self.sources.write_many(&writes).await?;
            if !outcome.successes.is_empty() {
                let mut confirmed = Vec::new();
                for key in &outcome.successes {
                    if delete_keys.contains(key) {
                        report.evicted += 1;
                    } else {
                        report.pruned += 1;
                    }
                    if let Some(update) = updates_by_key.remove(key) {
                        confirmed.push(update);
                    }
                }
                if !confirmed.is_empty() {
                    self.observer.on_sources_updated(&confirmed);
                }
            }

            if let Some((_, err)) = outcome.store_errors.into_iter().next() {
                return Err(GcError::Store(err));
            }

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                report.conflicts += outcome.conflicts.len();
                break;
            }
            pending_keys = outcome.conflicts;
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

            let read_results = self.views.read_many(&pending_keys).await?;
            let mut writes = Vec::new();
            let mut updates_by_key: HashMap<ViewEntityRef, ViewDemandUpdate> = HashMap::new();

            for (key, maybe_versioned) in read_results {
                let Some(versioned) = maybe_versioned else {
                    report.skipped_not_found += 1;
                    continue;
                };

                let is_retired = catalog.view(&key.view_id).is_none()
                    || resolved_projects.get(&key.project_id).is_none_or(|r| {
                        !r.is_incarnation_tracked(&key.view_id, &key.instance_id, &key.incarnation)
                    });

                if is_retired {
                    if versioned.state.has_pending() {
                        updates_by_key.insert(
                            key.clone(),
                            ViewDemandUpdate {
                                entity: key.clone(),
                                pending: None,
                            },
                        );
                    }
                    writes.push(ConditionalWrite::Delete {
                        entity: key,
                        expected: versioned.revision,
                    });
                } else if versioned.state.has_pending() {
                    report.skipped_pending += 1;
                } else {
                    report.skipped_not_expired += 1;
                }
            }

            if writes.is_empty() {
                break;
            }

            let outcome = self.views.write_many(&writes).await?;
            if !outcome.successes.is_empty() {
                report.evicted += outcome.successes.len();
                let confirmed: Vec<ViewDemandUpdate> = outcome
                    .successes
                    .iter()
                    .filter_map(|k| updates_by_key.remove(k))
                    .collect();
                if !confirmed.is_empty() {
                    self.observer.on_views_updated(&confirmed);
                }
            }

            if let Some((_, err)) = outcome.store_errors.into_iter().next() {
                return Err(GcError::Store(err));
            }

            if outcome.conflicts.is_empty() {
                break;
            }
            if attempt == self.max_cas_retries {
                report.conflicts += outcome.conflicts.len();
                break;
            }
            pending_keys = outcome.conflicts;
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
        self.metrics.record_gc_report("source", "settled", &report);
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

    async fn run_cycle(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<GcCycleReport, GcError> {
        let ttl_ms = u64::try_from(retention_ttl.as_millis()).unwrap_or(u64::MAX);
        let cutoff = WallTime(self.clock.now().0.saturating_sub(ttl_ms));

        let (candidates_sources, candidates_views) = self.prune_candidates(batch_limit).await?;
        let sources = self.sweep_settled_sources(cutoff, batch_limit).await?;
        let views = self.sweep_settled_views(cutoff, batch_limit).await?;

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
