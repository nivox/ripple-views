//! Runtime coordination engine: ingestion, resolution, refresh, and garbage collection.

pub mod demand;
pub mod ingest;
pub mod observer;

pub use demand::{DEFAULT_MAX_CAS_RETRIES, DemandWriteError, DemandWriter};
pub use ingest::{
    ChangeIngestor, DefaultChangeIngestor, IngestError, IngestionPlan, plan_ingestion,
};
pub use observer::{
    DemandObserver, GenerationGenerator, NoopDemandObserver, NoopProjectErrorObserver,
    ProjectErrorObserver, RelationshipDemandUpdate, SourceDemandUpdate, UuidGenerationGenerator,
    ViewDemandUpdate, ViewPendingSchedule,
};

use crate::{
    config::{CompiledCatalogHandle, ProjectStore},
    model::{Change, MetadataLimits},
    store::{SourceEntityStore, ViewEntityStore},
};
use std::sync::Arc;

/// Shared dependencies used to construct `Engine` and its default components.
#[derive(Clone)]
pub struct EngineDeps {
    pub catalog: CompiledCatalogHandle,
    pub projects: Arc<dyn ProjectStore>,
    pub sources: Arc<dyn SourceEntityStore>,
    pub views: Arc<dyn ViewEntityStore>,
    pub observer: Arc<dyn DemandObserver>,
    pub project_errors: Arc<dyn ProjectErrorObserver>,
    pub generations: Arc<dyn GenerationGenerator>,
    pub metadata_limits: MetadataLimits,
    pub max_cas_retries: usize,
}

impl EngineDeps {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
    ) -> Self {
        Self {
            catalog,
            projects,
            sources,
            views,
            observer: Arc::new(NoopDemandObserver),
            project_errors: Arc::new(NoopProjectErrorObserver),
            generations: Arc::new(UuidGenerationGenerator),
            metadata_limits: MetadataLimits::default(),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
        }
    }
}

/// Builder for `Engine` allowing individual components to be overridden.
pub struct EngineBuilder {
    deps: EngineDeps,
    ingestor: Option<Arc<dyn ChangeIngestor>>,
}

impl EngineBuilder {
    pub fn new(deps: EngineDeps) -> Self {
        Self {
            deps,
            ingestor: None,
        }
    }

    pub fn with_ingestor(mut self, ingestor: Arc<dyn ChangeIngestor>) -> Self {
        self.ingestor = Some(ingestor);
        self
    }

    pub fn build(self) -> Engine {
        let ingestor = self.ingestor.unwrap_or_else(|| {
            let demand_writer = DemandWriter::new(
                self.deps.sources.clone(),
                self.deps.views.clone(),
                self.deps.observer.clone(),
                self.deps.generations.clone(),
                self.deps.metadata_limits,
                self.deps.max_cas_retries,
            );
            Arc::new(DefaultChangeIngestor::new(
                self.deps.catalog.clone(),
                self.deps.projects.clone(),
                demand_writer,
                self.deps.project_errors.clone(),
                self.deps.metadata_limits,
            ))
        });

        Engine { ingestor }
    }
}

/// Orchestrator facade routing external calls to single-responsibility domain components.
pub struct Engine {
    ingestor: Arc<dyn ChangeIngestor>,
}

impl Engine {
    pub fn new(deps: EngineDeps) -> Self {
        Self::builder(deps).build()
    }

    pub fn builder(deps: EngineDeps) -> EngineBuilder {
        EngineBuilder::new(deps)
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

    /// Access the underlying `ChangeIngestor` component.
    pub fn ingestor(&self) -> Arc<dyn ChangeIngestor> {
        self.ingestor.clone()
    }
}
