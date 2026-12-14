//! Entity lifecycle management: ingestion, resolution, refresh, and garbage collection.

pub mod coalescer;
pub(crate) mod conditional_batch;
pub mod demand;
pub mod gc;
pub mod ingest;
pub mod metrics;
pub mod observer;
pub mod refresh;
pub mod resolve;

pub use coalescer::{
    CoalescerConfig, DEFAULT_COALESCER_MAX_TRACKED_KEYS, DEFAULT_COALESCER_MAX_WAVE_KEYS,
};
pub use demand::{DEFAULT_MAX_CAS_RETRIES, DemandWriteError, DemandWriter, DemandWriterBuilder};
pub use gc::{
    DefaultGarbageCollector, EvictionReport, GarbageCollector, GcConfig, GcCycleReport, GcError,
    GcHandle, start_gc_background, start_reactive_gc_background, start_ttl_sweep_background,
};
pub use ingest::{
    ChangeIngestor, DefaultChangeIngestor, DefaultChangeIngestorBuilder, IngestError,
    IngestionPlan, plan_ingestion,
};
pub use metrics::EntityMetrics;
pub use observer::{
    DEFAULT_GC_CANDIDATE_CAPACITY, DemandObserver, DemandObserverGuard, EntityDiagnostic,
    EntityDiagnosticReporter, GcCandidate, GcCandidateObserver, GcCandidateReceiver,
    GcCandidateSender, GenerationGenerator, NoopDemandObserver, NoopEntityDiagnosticReporter,
    NoopGcCandidateObserver, PendingSchedule, RecordFailureOutcome, RelationshipDemandUpdate,
    SourceDemandUpdate, UuidGenerationGenerator, ViewDemandUpdate, ViewPendingSchedule,
    gc_candidate_channel,
};
pub use refresh::{
    DefaultRefreshCoordinator, RefreshCoordinator, RefreshError, ViewRefreshCompletion,
    ViewRefreshFailure, ViewRefreshSettleOutcome,
};
pub use resolve::{
    DefaultResolutionCoordinator, ResolutionCompletion, ResolutionCoordinator, ResolutionFailure,
    ResolutionSettleOutcome, ResolutionTargetPage, ResolutionTargetPlan, ResolveError,
    plan_resolution_targets,
};

use crate::{
    config::{
        CompiledCatalog, CompiledCatalogHandle, ProjectStore, ProjectViewError, ResolvedProject,
    },
    model::{Change, MetadataLimits, Project, SystemWallClock, WallClock, WallTime},
    store::{SourceEntityStore, ViewEntityStore},
};
use std::{collections::HashMap, sync::Arc, time::Duration};

/// Shared dependencies used to construct `EntityManager` and its default components.
#[derive(Clone)]
pub struct EntityManagerDeps {
    pub catalog: CompiledCatalogHandle,
    pub projects: Arc<dyn ProjectStore>,
    pub sources: Arc<dyn SourceEntityStore>,
    pub views: Arc<dyn ViewEntityStore>,
    pub observer: Arc<dyn DemandObserver>,
    pub diagnostics: Arc<dyn EntityDiagnosticReporter>,
    pub gc_candidates: Arc<GcCandidateReceiver>,
    pub gc_observer: Arc<dyn GcCandidateObserver>,
    pub generations: Arc<dyn GenerationGenerator>,
    pub clock: Arc<dyn WallClock>,
    pub metadata_limits: MetadataLimits,
    pub max_cas_retries: usize,
    pub coalescing: CoalescerConfig,
    #[cfg(feature = "opentelemetry")]
    pub meter: Option<opentelemetry::metrics::Meter>,
}

impl EntityManagerDeps {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
    ) -> Self {
        let (gc_tx, gc_rx) = gc_candidate_channel(DEFAULT_GC_CANDIDATE_CAPACITY);
        Self {
            catalog,
            projects,
            sources,
            views,
            observer: Arc::new(NoopDemandObserver),
            diagnostics: Arc::new(NoopEntityDiagnosticReporter),
            gc_observer: Arc::new(gc_tx),
            gc_candidates: gc_rx,
            generations: Arc::new(UuidGenerationGenerator),
            clock: Arc::new(SystemWallClock),
            metadata_limits: MetadataLimits::default(),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
            coalescing: CoalescerConfig::default(),
            #[cfg(feature = "opentelemetry")]
            meter: None,
        }
    }

    #[cfg(feature = "opentelemetry")]
    pub fn with_meter(mut self, meter: opentelemetry::metrics::Meter) -> Self {
        self.meter = Some(meter);
        self
    }
}

/// Builder for `EntityManager` allowing individual components to be overridden.
pub struct EntityManagerBuilder {
    deps: EntityManagerDeps,
    ingestor: Option<Arc<dyn ChangeIngestor>>,
    resolver: Option<Arc<dyn ResolutionCoordinator>>,
    refresher: Option<Arc<dyn RefreshCoordinator>>,
    gc: Option<Arc<dyn GarbageCollector>>,
}

impl EntityManagerBuilder {
    pub fn new(deps: EntityManagerDeps) -> Self {
        Self {
            deps,
            ingestor: None,
            resolver: None,
            refresher: None,
            gc: None,
        }
    }

    pub fn with_ingestor(mut self, ingestor: Arc<dyn ChangeIngestor>) -> Self {
        self.ingestor = Some(ingestor);
        self
    }

    pub fn with_resolver(mut self, resolver: Arc<dyn ResolutionCoordinator>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    pub fn with_refresher(mut self, refresher: Arc<dyn RefreshCoordinator>) -> Self {
        self.refresher = Some(refresher);
        self
    }

    pub fn with_gc(mut self, gc: Arc<dyn GarbageCollector>) -> Self {
        self.gc = Some(gc);
        self
    }

    pub fn build(self) -> EntityManager {
        let observer_hub = Arc::new(observer::DemandObserverHub::new(self.deps.observer.clone()));
        let observer: Arc<dyn DemandObserver> = observer_hub.clone();

        let demand_writer =
            DemandWriter::builder(self.deps.sources.clone(), self.deps.views.clone())
                .with_observer(observer.clone())
                .with_generations(self.deps.generations.clone())
                .with_metadata_limits(self.deps.metadata_limits)
                .with_max_cas_retries(self.deps.max_cas_retries)
                .with_coalescing(self.deps.coalescing)
                .build();

        let ingestor = self.ingestor.unwrap_or_else(|| {
            Arc::new(
                DefaultChangeIngestor::builder(
                    self.deps.catalog.clone(),
                    self.deps.projects.clone(),
                    demand_writer.clone(),
                )
                .with_diagnostics(self.deps.diagnostics.clone())
                .with_metadata_limits(self.deps.metadata_limits)
                .with_coalescing(self.deps.coalescing)
                .build(),
            )
        });

        let resolver = self.resolver.unwrap_or_else(|| {
            Arc::new(
                DefaultResolutionCoordinator::new(
                    self.deps.catalog.clone(),
                    self.deps.projects.clone(),
                    self.deps.sources.clone(),
                    demand_writer,
                )
                .with_observer(observer.clone())
                .with_diagnostics(self.deps.diagnostics.clone())
                .with_gc_observer(self.deps.gc_observer.clone())
                .with_clock(self.deps.clock.clone())
                .with_max_cas_retries(self.deps.max_cas_retries),
            )
        });

        let refresher = self.refresher.unwrap_or_else(|| {
            Arc::new(
                DefaultRefreshCoordinator::new(self.deps.catalog.clone(), self.deps.views.clone())
                    .with_observer(observer.clone())
                    .with_diagnostics(self.deps.diagnostics.clone())
                    .with_gc_observer(self.deps.gc_observer.clone())
                    .with_clock(self.deps.clock.clone())
                    .with_max_cas_retries(self.deps.max_cas_retries),
            )
        });

        #[cfg(feature = "opentelemetry")]
        let metrics = EntityMetrics::new(self.deps.meter.as_ref());
        #[cfg(not(feature = "opentelemetry"))]
        let metrics = EntityMetrics::disabled();

        let gc = self.gc.unwrap_or_else(|| {
            Arc::new(
                DefaultGarbageCollector::new(
                    self.deps.catalog.clone(),
                    self.deps.projects.clone(),
                    self.deps.sources.clone(),
                    self.deps.views.clone(),
                    self.deps.gc_candidates.clone(),
                )
                .with_observer(observer)
                .with_clock(self.deps.clock.clone())
                .with_max_cas_retries(self.deps.max_cas_retries)
                .with_metrics(metrics),
            )
        });

        EntityManager {
            ingestor,
            resolver,
            refresher,
            gc,
            observer_hub,
            gc_observer: self.deps.gc_observer,
        }
    }
}

/// Orchestrator facade routing external calls to single-responsibility domain components.
pub struct EntityManager {
    ingestor: Arc<dyn ChangeIngestor>,
    resolver: Arc<dyn ResolutionCoordinator>,
    refresher: Arc<dyn RefreshCoordinator>,
    gc: Arc<dyn GarbageCollector>,
    observer_hub: Arc<observer::DemandObserverHub>,
    gc_observer: Arc<dyn GcCandidateObserver>,
}

impl EntityManager {
    pub fn new(deps: EntityManagerDeps) -> Self {
        Self::builder(deps).build()
    }

    pub fn builder(deps: EntityManagerDeps) -> EntityManagerBuilder {
        EntityManagerBuilder::new(deps)
    }

    /// Attach a `DemandObserver` at runtime; the returned guard detaches it on drop.
    pub fn attach_demand_observer(&self, observer: Arc<dyn DemandObserver>) -> DemandObserverGuard {
        self.observer_hub.attach(observer)
    }

    /// Submit a batch of upstream changes for durable demand persistence.
    pub async fn ingest_changes(&self, changes: &[Change]) -> Result<(), IngestError> {
        self.ingestor.ingest_changes(changes).await
    }

    /// Convenience wrapper for submitting a single upstream change.
    pub async fn ingest_change(&self, change: &Change) -> Result<(), IngestError> {
        self.ingestor
            .ingest_changes(std::slice::from_ref(change))
            .await
    }

    /// Durably apply target source and view demands for a batch of resolver pages.
    pub async fn apply_resolution_targets(
        &self,
        pages: &[ResolutionTargetPage],
    ) -> Result<(), ResolveError> {
        self.resolver.apply_resolution_targets(pages).await
    }

    /// Convenience wrapper for applying a single resolver target page.
    pub async fn apply_resolution_target_page(
        &self,
        page: &ResolutionTargetPage,
    ) -> Result<(), ResolveError> {
        self.resolver
            .apply_resolution_targets(std::slice::from_ref(page))
            .await
    }

    /// Settle a batch of source impact resolutions after all target pages are durable.
    pub async fn settle_resolutions(
        &self,
        completions: &[ResolutionCompletion],
    ) -> Result<Vec<ResolutionSettleOutcome>, ResolveError> {
        self.resolver.settle_resolutions(completions).await
    }

    /// Convenience wrapper for settling a single source impact resolution.
    pub async fn settle_resolution(
        &self,
        completion: &ResolutionCompletion,
    ) -> Result<ResolutionSettleOutcome, ResolveError> {
        let mut outcomes = self
            .resolver
            .settle_resolutions(std::slice::from_ref(completion))
            .await?;
        Ok(outcomes
            .pop()
            .expect("settle_resolutions returns one outcome per input"))
    }

    /// Record a batch of resolution failures via CAS, updating `FailureState` and `eligible_at`.
    pub async fn record_resolution_failures(
        &self,
        failures: &[ResolutionFailure],
    ) -> Result<Vec<RecordFailureOutcome>, ResolveError> {
        self.resolver.record_resolution_failures(failures).await
    }

    /// Convenience wrapper for recording a single resolution failure.
    pub async fn record_resolution_failure(
        &self,
        failure: &ResolutionFailure,
    ) -> Result<RecordFailureOutcome, ResolveError> {
        let mut outcomes = self
            .resolver
            .record_resolution_failures(std::slice::from_ref(failure))
            .await?;
        Ok(outcomes
            .pop()
            .expect("record_resolution_failures returns one outcome per input"))
    }

    /// Settle a batch of view refresh completions.
    pub async fn settle_view_refreshes(
        &self,
        completions: &[ViewRefreshCompletion],
    ) -> Result<Vec<ViewRefreshSettleOutcome>, RefreshError> {
        self.refresher.settle_view_refreshes(completions).await
    }

    /// Convenience wrapper for settling a single view refresh completion.
    pub async fn settle_view_refresh(
        &self,
        completion: &ViewRefreshCompletion,
    ) -> Result<ViewRefreshSettleOutcome, RefreshError> {
        let mut outcomes = self
            .refresher
            .settle_view_refreshes(std::slice::from_ref(completion))
            .await?;
        Ok(outcomes
            .pop()
            .expect("settle_view_refreshes returns one outcome per input"))
    }

    /// Record a batch of view refresh failures via CAS, updating `FailureState` and `eligible_at`.
    pub async fn record_view_refresh_failures(
        &self,
        failures: &[ViewRefreshFailure],
    ) -> Result<Vec<RecordFailureOutcome>, RefreshError> {
        self.refresher.record_view_refresh_failures(failures).await
    }

    /// Convenience wrapper for recording a single view refresh failure.
    pub async fn record_view_refresh_failure(
        &self,
        failure: &ViewRefreshFailure,
    ) -> Result<RecordFailureOutcome, RefreshError> {
        let mut outcomes = self
            .refresher
            .record_view_refresh_failures(std::slice::from_ref(failure))
            .await?;
        Ok(outcomes
            .pop()
            .expect("record_view_refresh_failures returns one outcome per input"))
    }

    pub async fn sweep_settled_sources(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError> {
        self.gc.sweep_settled_sources(cutoff, batch_limit).await
    }

    pub async fn sweep_settled_views(
        &self,
        cutoff: WallTime,
        batch_limit: usize,
    ) -> Result<EvictionReport, GcError> {
        self.gc.sweep_settled_views(cutoff, batch_limit).await
    }

    pub async fn prune_candidates(
        &self,
        batch_limit: usize,
    ) -> Result<(EvictionReport, EvictionReport), GcError> {
        self.gc.prune_candidates(batch_limit).await
    }

    pub async fn run_gc_cycle(
        &self,
        retention_ttl: Duration,
        batch_limit: usize,
    ) -> Result<GcCycleReport, GcError> {
        self.gc.run_cycle(retention_ttl, batch_limit).await
    }

    /// Start the background GC loop that drains reactive candidates on demand and
    /// runs TTL sweeps on `config.interval`.
    pub fn start_gc(&self, config: GcConfig) -> GcHandle {
        start_gc_background(self.gc.clone(), config)
    }

    /// Start the reactive `GcCandidate` pruning background loop only.
    pub fn start_reactive_gc(&self, batch_limit: usize) -> GcHandle {
        start_reactive_gc_background(self.gc.clone(), batch_limit)
    }

    /// Start the periodic `scan_settled` TTL sweep background loop only.
    pub fn start_ttl_sweep(&self, config: GcConfig) -> GcHandle {
        start_ttl_sweep_background(self.gc.clone(), config)
    }

    pub fn ingestor(&self) -> Arc<dyn ChangeIngestor> {
        self.ingestor.clone()
    }

    pub fn resolver(&self) -> Arc<dyn ResolutionCoordinator> {
        self.resolver.clone()
    }

    pub fn refresher(&self) -> Arc<dyn RefreshCoordinator> {
        self.refresher.clone()
    }

    pub fn gc(&self) -> Arc<dyn GarbageCollector> {
        self.gc.clone()
    }

    pub fn gc_observer(&self) -> Arc<dyn GcCandidateObserver> {
        self.gc_observer.clone()
    }
}

pub(super) fn resolve_project_cached<'a, 'c>(
    project_id: &Arc<str>,
    catalog: &'c CompiledCatalog,
    projects: &'c HashMap<Arc<str>, Project>,
    cache: &'a mut HashMap<Arc<str>, ResolvedProject<'c>>,
    on_error: &mut impl FnMut(ProjectViewError),
) -> Option<&'a ResolvedProject<'c>> {
    if !cache.contains_key(project_id) {
        let project = projects.get(project_id)?;
        let resolved = catalog.resolve_project(project);
        for err in resolved.errors() {
            on_error(err.clone());
        }
        cache.insert(project_id.clone(), resolved);
    }
    cache.get(project_id)
}
