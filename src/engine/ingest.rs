//! Change ingestion: pure batch planning + durable CAS demand persistence.

use super::{
    demand::{DemandWriteError, DemandWriter, SourceDemandDelta, ViewDemandDelta},
    observer::{EngineDiagnostic, EngineDiagnosticReporter},
};
use crate::{
    config::{
        CompiledCatalog, CompiledCatalogHandle, ConfigStoreError, ProjectStore, ProjectViewError,
    },
    model::{Bounds, Change, EntityRef, Metadata, MetadataLimits, Project, ViewEntityRef},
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

/// Coalesce `changes` by `EntityRef`, resolve referenced projects against `catalog`,
/// and expand into source and view demand deltas.
pub fn plan_ingestion(
    changes: &[Change],
    catalog: &CompiledCatalog,
    projects: &HashMap<Arc<str>, Project>,
    limits: &MetadataLimits,
) -> IngestionPlan {
    let mut coalesced: HashMap<EntityRef, (Bounds, Metadata)> = HashMap::new();
    for change in changes {
        let change_bounds = Bounds::at(change.changed_at);
        let change_md = if change.metadata.is_empty() {
            Metadata::new()
        } else {
            Metadata::from_change(change.changed_at, change.metadata.clone())
        };
        coalesced
            .entry(change.entity.clone())
            .and_modify(|(bounds, md)| {
                *bounds = bounds.merge(change_bounds);
                if !change_md.is_empty() {
                    md.merge(change_md.clone(), limits);
                }
            })
            .or_insert_with(|| {
                let mut md = Metadata::new();
                if !change_md.is_empty() {
                    md.merge(change_md, limits);
                }
                (change_bounds, md)
            });
    }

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

    for (entity, (bounds, metadata)) in coalesced {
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
                let list = delta.impacts.entry(route.relationship_id).or_default();
                for continuation in route.continuations {
                    list.push((continuation, bounds));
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
            view_deltas
                .entry(view_key)
                .and_modify(|existing| {
                    existing.bounds = existing.bounds.merge(bounds);
                    if !metadata.is_empty() {
                        existing.metadata.merge(metadata.clone(), limits);
                    }
                })
                .or_insert_with(|| ViewDemandDelta {
                    bounds,
                    timing: route.timing,
                    metadata: metadata.clone(),
                });
        }
    }

    IngestionPlan {
        source_deltas,
        view_deltas,
        project_errors,
    }
}

/// Default `ChangeIngestor` implementation.
pub struct DefaultChangeIngestor {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    demand_writer: DemandWriter,
    diagnostics: Arc<dyn EngineDiagnosticReporter>,
    metadata_limits: MetadataLimits,
}

impl DefaultChangeIngestor {
    pub fn new(
        catalog: CompiledCatalogHandle,
        projects: Arc<dyn ProjectStore>,
        demand_writer: DemandWriter,
        diagnostics: Arc<dyn EngineDiagnosticReporter>,
        metadata_limits: MetadataLimits,
    ) -> Self {
        Self {
            catalog,
            projects,
            demand_writer,
            diagnostics,
            metadata_limits,
        }
    }
}

#[async_trait]
impl ChangeIngestor for DefaultChangeIngestor {
    async fn ingest_changes(&self, changes: &[Change]) -> Result<(), IngestError> {
        if changes.is_empty() {
            return Ok(());
        }

        let catalog = self.catalog.current();
        let mut unique_projects: HashSet<&str> = HashSet::new();
        for change in changes {
            unique_projects.insert(change.entity.project_id.as_ref());
        }
        let project_ids: Vec<&str> = unique_projects.into_iter().collect();
        let projects = self.projects.get_projects(&project_ids).await?;

        let plan = plan_ingestion(changes, &catalog, &projects, &self.metadata_limits);
        if !plan.project_errors.is_empty() {
            let diags: Vec<EngineDiagnostic> = plan
                .project_errors
                .into_iter()
                .map(EngineDiagnostic::ProjectView)
                .collect();
            self.diagnostics.report(&diags);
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
            (Err(source_error), Ok(())) => Err(IngestError::SourceStore(source_error)),
            (Ok(()), Err(view_error)) => Err(IngestError::ViewStore(view_error)),
            (Err(source_error), Err(view_error)) => Err(IngestError::PartialFailure {
                source_error,
                view_error,
            }),
        }
    }
}
