//! Change ingestion: pure batch planning + durable CAS demand persistence.

use super::{
    coalescer::{CoalescerConfig, KeyedCoalescer, WaveHandle},
    demand::{
        DemandWriteError, DemandWriter, KeyDemandFailure, SourceDemandDelta, ViewDemandDelta,
    },
    observer::{EntityDiagnostic, EntityDiagnosticReporter, NoopEntityDiagnosticReporter},
};
use crate::{
    config::{
        CompiledCatalog, CompiledCatalogHandle, ConfigStoreError, ProjectStore, ProjectViewError,
    },
    model::{Bounds, Change, EntityRef, Metadata, MetadataLimits, Project, ViewEntityRef},
    store::StoreError,
};
use async_trait::async_trait;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

/// Errors surfaced to external callers when `ingest_changes` cannot guarantee durability.
#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("failed to load project configuration: {0}")]
    ConfigStore(#[from] ConfigStoreError),
    #[error("failed to persist source demand: {0}")]
    SourceStore(DemandWriteError<EntityRef>),
    #[error("failed to persist view demand: {0}")]
    ViewStore(DemandWriteError<ViewEntityRef>),
    #[error("failed to persist source and view demand: {source_error}; {view_error}")]
    PartialFailure {
        source_error: DemandWriteError<EntityRef>,
        view_error: DemandWriteError<ViewEntityRef>,
    },
}

/// Coordinates ingestion of incoming `Change` batches into durable source and view demand.
#[async_trait]
pub trait ChangeIngestor: Send + Sync {
    async fn ingest_changes(&self, changes: &[Change]) -> Result<(), IngestError>;
}

/// Pure output of planning a batch of `Change`s against `CompiledCatalog` and `Project`s.
#[derive(Debug, Default)]
pub struct IngestionPlan {
    pub source_deltas: HashMap<EntityRef, SourceDemandDelta>,
    pub view_deltas: HashMap<ViewEntityRef, ViewDemandDelta>,
    pub project_errors: Vec<ProjectViewError>,
}

/// Coalesced per-entity change delta prior to route expansion.
#[derive(Clone, Debug)]
struct ChangeDelta {
    bounds: Bounds,
    metadata: Metadata,
}

impl ChangeDelta {
    fn merge(&mut self, other: Self, limits: &MetadataLimits) {
        self.bounds = self.bounds.merge(other.bounds);
        if !other.metadata.is_empty() {
            self.metadata.merge(other.metadata, limits);
        }
    }
}

#[derive(Clone, Debug)]
enum IngestKeyError {
    ConfigStore(String),
    Demand {
        source_error: Option<KeyDemandFailure>,
        view_errors: Vec<(ViewEntityRef, KeyDemandFailure)>,
    },
}

fn coalesce_changes(
    changes: &[Change],
    limits: &MetadataLimits,
) -> HashMap<EntityRef, ChangeDelta> {
    let mut coalesced: HashMap<EntityRef, ChangeDelta> = HashMap::new();
    for change in changes {
        let change_bounds = Bounds::at(change.changed_at);
        let change_md = if change.metadata.is_empty() {
            Metadata::new()
        } else {
            Metadata::from_change(change.changed_at, change.metadata.clone())
        };
        coalesced
            .entry(change.entity.clone())
            .and_modify(|delta| {
                delta.bounds = delta.bounds.merge(change_bounds);
                if !change_md.is_empty() {
                    delta.metadata.merge(change_md.clone(), limits);
                }
            })
            .or_insert_with(|| {
                let mut md = Metadata::new();
                if !change_md.is_empty() {
                    md.merge(change_md, limits);
                }
                ChangeDelta {
                    bounds: change_bounds,
                    metadata: md,
                }
            });
    }
    coalesced
}

fn plan_coalesced_changes(
    coalesced: HashMap<EntityRef, ChangeDelta>,
    catalog: &CompiledCatalog,
    projects: &HashMap<Arc<str>, Project>,
    limits: &MetadataLimits,
) -> (IngestionPlan, HashMap<ViewEntityRef, Vec<EntityRef>>) {
    let mut resolved_projects = HashMap::new();
    let mut project_errors = Vec::new();
    for entity in coalesced.keys() {
        if resolved_projects.contains_key(&entity.project_id) {
            continue;
        }
        if let Some(project) = projects.get(&entity.project_id) {
            let resolved = catalog.resolve_project(project);
            if resolved.has_errors() {
                project_errors.extend(resolved.errors().iter().cloned());
            }
            resolved_projects.insert(entity.project_id.clone(), resolved);
        }
    }

    let mut source_deltas: HashMap<EntityRef, SourceDemandDelta> = HashMap::new();
    let mut view_deltas: HashMap<ViewEntityRef, ViewDemandDelta> = HashMap::new();
    let mut view_to_entities: HashMap<ViewEntityRef, Vec<EntityRef>> = HashMap::new();

    for (entity, ChangeDelta { bounds, metadata }) in coalesced {
        let Some(resolved) = resolved_projects.get(&entity.project_id) else {
            continue;
        };

        let impact_routes = resolved.initial_impacts(&entity.entity_type);
        if !impact_routes.is_empty() {
            let delta = source_deltas.entry(entity.clone()).or_default();
            if !metadata.is_empty() {
                delta.metadata.merge(metadata.clone(), limits);
            }
            for route in impact_routes {
                for continuation in route.continuations {
                    delta.insert_impact(route.relationship_id.clone(), continuation, bounds);
                }
            }
        }

        let direct_routes = resolved.direct_views(&entity.entity_type);
        for route in direct_routes {
            let view_key = ViewEntityRef {
                project_id: resolved.project_id().clone(),
                view_id: route.view_id,
                instance_id: route.instance_id,
                incarnation: route.incarnation,
                entity_id: entity.entity_id.clone(),
            };
            view_to_entities
                .entry(view_key.clone())
                .or_default()
                .push(entity.clone());
            view_deltas
                .entry(view_key)
                .and_modify(|existing| {
                    existing.bounds = existing.bounds.merge(bounds);
                    if !metadata.is_empty() {
                        existing.metadata.merge(metadata.clone(), limits);
                    }
                    existing.timing = route.timing;
                })
                .or_insert_with(|| ViewDemandDelta {
                    bounds,
                    timing: route.timing,
                    metadata: metadata.clone(),
                });
        }
    }

    (
        IngestionPlan {
            source_deltas,
            view_deltas,
            project_errors,
        },
        view_to_entities,
    )
}

/// Coalesce `changes` by `EntityRef`, resolve referenced projects against `catalog`,
/// and expand into source and view demand deltas.
pub fn plan_ingestion(
    changes: &[Change],
    catalog: &CompiledCatalog,
    projects: &HashMap<Arc<str>, Project>,
    limits: &MetadataLimits,
) -> IngestionPlan {
    let coalesced = coalesce_changes(changes, limits);
    plan_coalesced_changes(coalesced, catalog, projects, limits).0
}

/// Default `ChangeIngestor` implementation.
pub struct DefaultChangeIngestor {
    inner: Arc<DefaultChangeIngestorInner>,
    coalescer: Option<Arc<KeyedCoalescer<EntityRef, ChangeDelta, IngestKeyError>>>,
}

struct DefaultChangeIngestorInner {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    demand_writer: DemandWriter,
    diagnostics: Arc<dyn EntityDiagnosticReporter>,
    metadata_limits: MetadataLimits,
}

/// Builder for `DefaultChangeIngestor` with sensible defaults for optional collaborators and config.
pub struct DefaultChangeIngestorBuilder {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    demand_writer: DemandWriter,
    diagnostics: Arc<dyn EntityDiagnosticReporter>,
    metadata_limits: MetadataLimits,
    coalescing: CoalescerConfig,
}

impl DefaultChangeIngestorBuilder {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        demand_writer: DemandWriter,
    ) -> Self {
        Self {
            catalog,
            projects,
            demand_writer,
            diagnostics: Arc::new(NoopEntityDiagnosticReporter),
            metadata_limits: MetadataLimits::default(),
            coalescing: CoalescerConfig::default(),
        }
    }

    pub fn with_diagnostics(mut self, diagnostics: Arc<dyn EntityDiagnosticReporter>) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    pub fn with_metadata_limits(mut self, metadata_limits: MetadataLimits) -> Self {
        self.metadata_limits = metadata_limits;
        self
    }

    pub fn with_coalescing(mut self, coalescing: CoalescerConfig) -> Self {
        self.coalescing = coalescing;
        self
    }

    pub fn build(self) -> DefaultChangeIngestor {
        let metadata_limits = self.metadata_limits;
        let coalescing = self.coalescing;
        let inner = Arc::new(DefaultChangeIngestorInner {
            catalog: self.catalog,
            projects: self.projects,
            demand_writer: self.demand_writer,
            diagnostics: self.diagnostics,
            metadata_limits,
        });
        let coalescer = if coalescing.enabled {
            let wave_inner = inner.clone();
            Some(KeyedCoalescer::new(
                coalescing,
                move |acc: &mut ChangeDelta, next| acc.merge(next, &metadata_limits),
                move |deltas, handle| {
                    let inner = wave_inner.clone();
                    Box::pin(async move {
                        inner.execute_wave(deltas, handle).await;
                    })
                },
                || IngestKeyError::ConfigStore("ingestion coalescer wave panicked".into()),
            ))
        } else {
            None
        };
        DefaultChangeIngestor { inner, coalescer }
    }
}

impl DefaultChangeIngestor {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        demand_writer: DemandWriter,
    ) -> Self {
        Self::builder(catalog, projects, demand_writer).build()
    }

    pub fn builder(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        demand_writer: DemandWriter,
    ) -> DefaultChangeIngestorBuilder {
        DefaultChangeIngestorBuilder::new(catalog, projects, demand_writer)
    }
}

impl DefaultChangeIngestorInner {
    async fn execute_wave(
        &self,
        deltas: HashMap<EntityRef, ChangeDelta>,
        mut handle: WaveHandle<EntityRef, ChangeDelta, IngestKeyError>,
    ) {
        let catalog = self.catalog.current();
        let mut unique_projects: HashSet<&str> = HashSet::new();
        for entity in deltas.keys() {
            unique_projects.insert(entity.project_id.as_ref());
        }
        let project_ids: Vec<&str> = unique_projects.into_iter().collect();
        let projects = match self.projects.get_projects(&project_ids).await {
            Ok(p) => p,
            Err(err) => {
                handle.complete_all_err(IngestKeyError::ConfigStore(err.to_string()));
                return;
            }
        };

        let all_keys: Vec<EntityRef> = deltas.keys().cloned().collect();
        let (plan, view_to_entities) =
            plan_coalesced_changes(deltas, &catalog, &projects, &self.metadata_limits);
        if !plan.project_errors.is_empty() {
            let diags: Vec<EntityDiagnostic> = plan
                .project_errors
                .into_iter()
                .map(EntityDiagnostic::ProjectView)
                .collect();
            self.diagnostics.report(&diags);
        }

        if plan.source_deltas.is_empty() && plan.view_deltas.is_empty() {
            handle.complete_ok(all_keys);
            return;
        }

        let (src_res, view_res) = tokio::join!(
            self.demand_writer.apply_source_demands(plan.source_deltas),
            self.demand_writer.apply_view_demands(plan.view_deltas),
        );

        let mut source_failures: HashMap<EntityRef, KeyDemandFailure> = HashMap::new();
        if let Err(err) = src_res {
            for (k, e) in err.store_errors {
                source_failures.insert(k, KeyDemandFailure::Store(e.kind(), e.to_string()));
            }
            for k in err.cas_exhausted {
                source_failures.insert(k, KeyDemandFailure::CasExhausted);
            }
        }

        let mut view_failures_by_entity: HashMap<
            EntityRef,
            Vec<(ViewEntityRef, KeyDemandFailure)>,
        > = HashMap::new();
        if let Err(err) = view_res {
            for (vk, e) in err.store_errors {
                let failure = KeyDemandFailure::Store(e.kind(), e.to_string());
                if let Some(entities) = view_to_entities.get(&vk) {
                    for entity in entities {
                        view_failures_by_entity
                            .entry(entity.clone())
                            .or_default()
                            .push((vk.clone(), failure.clone()));
                    }
                }
            }
            for vk in err.cas_exhausted {
                if let Some(entities) = view_to_entities.get(&vk) {
                    for entity in entities {
                        view_failures_by_entity
                            .entry(entity.clone())
                            .or_default()
                            .push((vk.clone(), KeyDemandFailure::CasExhausted));
                    }
                }
            }
        }

        let mut ok_keys = Vec::new();
        let mut err_keys = Vec::new();
        for key in all_keys {
            let source_error = source_failures.remove(&key);
            let view_errors = view_failures_by_entity.remove(&key).unwrap_or_default();
            if source_error.is_none() && view_errors.is_empty() {
                ok_keys.push(key);
            } else {
                err_keys.push((
                    key,
                    IngestKeyError::Demand {
                        source_error,
                        view_errors,
                    },
                ));
            }
        }

        if !ok_keys.is_empty() {
            handle.complete_ok(ok_keys);
        }
        if !err_keys.is_empty() {
            handle.complete_err(err_keys);
        }
    }
}

#[async_trait]
impl ChangeIngestor for DefaultChangeIngestor {
    async fn ingest_changes(&self, changes: &[Change]) -> Result<(), IngestError> {
        if changes.is_empty() {
            return Ok(());
        }

        if let Some(coalescer) = &self.coalescer {
            let deltas = coalesce_changes(changes, &self.inner.metadata_limits);
            let errors = coalescer.submit(deltas).await;
            if errors.is_empty() {
                return Ok(());
            }

            let mut src_store_errors = Vec::new();
            let mut src_cas_exhausted = Vec::new();
            let mut view_store_errors = Vec::new();
            let mut view_cas_exhausted = Vec::new();
            let mut config_err = None;

            for (entity, err) in errors {
                match err {
                    IngestKeyError::ConfigStore(msg) => {
                        if config_err.is_none() {
                            config_err = Some(msg);
                        }
                    }
                    IngestKeyError::Demand {
                        source_error,
                        view_errors,
                    } => {
                        if let Some(se) = source_error {
                            match se {
                                KeyDemandFailure::Store(kind, msg) => {
                                    src_store_errors
                                        .push((entity, StoreError::with_kind(kind, msg)));
                                }
                                KeyDemandFailure::CasExhausted => src_cas_exhausted.push(entity),
                            }
                        }
                        for (vk, ve) in view_errors {
                            match ve {
                                KeyDemandFailure::Store(kind, msg) => {
                                    view_store_errors.push((vk, StoreError::with_kind(kind, msg)));
                                }
                                KeyDemandFailure::CasExhausted => view_cas_exhausted.push(vk),
                            }
                        }
                    }
                }
            }

            if let Some(msg) = config_err {
                return Err(IngestError::ConfigStore(ConfigStoreError::new(msg)));
            }

            let has_src = !src_store_errors.is_empty() || !src_cas_exhausted.is_empty();
            let has_view = !view_store_errors.is_empty() || !view_cas_exhausted.is_empty();
            return match (has_src, has_view) {
                (true, false) => Err(IngestError::SourceStore(DemandWriteError {
                    store_errors: src_store_errors,
                    cas_exhausted: src_cas_exhausted,
                })),
                (false, true) => Err(IngestError::ViewStore(DemandWriteError {
                    store_errors: view_store_errors,
                    cas_exhausted: view_cas_exhausted,
                })),
                (true, true) => Err(IngestError::PartialFailure {
                    source_error: DemandWriteError {
                        store_errors: src_store_errors,
                        cas_exhausted: src_cas_exhausted,
                    },
                    view_error: DemandWriteError {
                        store_errors: view_store_errors,
                        cas_exhausted: view_cas_exhausted,
                    },
                }),
                (false, false) => Ok(()),
            };
        }

        let catalog = self.inner.catalog.current();
        let mut unique_projects: HashSet<&str> = HashSet::new();
        for change in changes {
            unique_projects.insert(change.entity.project_id.as_ref());
        }
        let project_ids: Vec<&str> = unique_projects.into_iter().collect();
        let projects = self.inner.projects.get_projects(&project_ids).await?;

        let plan = plan_ingestion(changes, &catalog, &projects, &self.inner.metadata_limits);
        if !plan.project_errors.is_empty() {
            let diags: Vec<EntityDiagnostic> = plan
                .project_errors
                .into_iter()
                .map(EntityDiagnostic::ProjectView)
                .collect();
            self.inner.diagnostics.report(&diags);
        }

        if plan.source_deltas.is_empty() && plan.view_deltas.is_empty() {
            return Ok(());
        }

        let (src_res, view_res) = tokio::join!(
            self.inner
                .demand_writer
                .apply_source_demands(plan.source_deltas),
            self.inner
                .demand_writer
                .apply_view_demands(plan.view_deltas),
        );

        match (src_res, view_res) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(source_error), Ok(())) => Err(IngestError::SourceStore(source_error)),
            (Ok(()), Err(view_error)) => Err(IngestError::ViewStore(view_error)),
            (Err(source_error), Err(view_error)) => Err(IngestError::PartialFailure {
                source_error,
                view_error,
            }),
        }
    }
}
