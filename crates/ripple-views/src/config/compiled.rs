//! Catalog-only compiled configuration (`CompiledCatalog`) with `O(1)` routing and
//! on-demand per-project resolution (`ResolvedProject`).

use super::store::ConfigStoreError;
use crate::model::{
    DependencyError, ImpactContinuation, ImpactProgress, Project, RefreshTiming, SourceEntityType,
    SourceRelationship, ViewDefinition, ViewDependency, ViewDependencyBuilder, ViewInstanceState,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

/// Errors produced when validating or evolving catalog configuration.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    Store(#[from] ConfigStoreError),
    #[error("duplicate source type {0:?}")]
    DuplicateSourceType(String),
    #[error("duplicate relationship {0:?}")]
    DuplicateRelationship(String),
    #[error("duplicate view {0:?}")]
    DuplicateView(String),
    #[error("{context} references unknown source type {source_type:?}")]
    UnknownSourceType {
        context: String,
        source_type: String,
    },
    #[error("invalid dependency in view {view_id:?}: {source}")]
    InvalidDependency {
        view_id: String,
        #[source]
        source: DependencyError,
    },
    #[error("relationship {relationship_id:?} is immutable and cannot change semantics")]
    ImmutableRelationshipChanged { relationship_id: String },
    #[error(
        "view {view_id:?} cannot mutate existing dependency {dependency_id:?} in place; retire it and add a new dependency ID"
    )]
    MutatedDependencyPath {
        view_id: String,
        dependency_id: String,
    },
}

/// Per-view or per-instance validation error encountered when resolving a `Project`
/// against `CompiledCatalog`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProjectViewError {
    #[error("project {project_id:?} references unknown view {view_id:?}")]
    UnknownView {
        project_id: Arc<str>,
        view_id: Arc<str>,
    },
    #[error(
        "project {project_id:?} view {view_id:?} instance {instance_id:?} cannot migrate to the same incarnation {incarnation:?}"
    )]
    InvalidMigrationIncarnations {
        project_id: Arc<str>,
        view_id: Arc<str>,
        instance_id: Arc<str>,
        incarnation: Arc<str>,
    },
}

/// Owned destination after a relationship lookup in a named dependency path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompiledProgress {
    Resolve { relationship_id: Arc<str> },
    Refresh,
}

/// Owned expansion rule for `(view_id, view_dependency_id, relationship_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledExpansion {
    pub repeat_relationship: Option<Arc<str>>,
    pub next: CompiledProgress,
}

/// Pre-indexed metadata for a global view definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledView {
    pub id: Arc<str>,
    pub root_entity_type: Arc<str>,
    pub timing: RefreshTiming,
    dependencies: BTreeMap<Arc<str>, ViewDependency>,
    expansions: HashMap<Arc<str>, HashMap<Arc<str>, CompiledExpansion>>,
}

impl CompiledView {
    pub fn to_view_definition(&self) -> ViewDefinition {
        ViewDefinition {
            id: self.id.clone(),
            root_entity_type: self.root_entity_type.clone(),
            dependencies: self.dependencies.values().cloned().collect(),
            stability_period: self.timing.stability_period,
            max_latency: self.timing.max_latency,
        }
    }
}

/// Global direct-view entry indexed by `root_entity_type`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogDirectView {
    pub view_id: Arc<str>,
    pub timing: RefreshTiming,
}

/// Direct view refresh route for a root source entity type, per tracked incarnation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectViewRoute {
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub timing: RefreshTiming,
}

/// One tracked `(instance_id, incarnation, destination)` target for a view in a project.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveViewIncarnation {
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub timing: RefreshTiming,
}

/// Initial impact route for a source entity type, grouped by `relationship_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialImpactRoute {
    pub relationship_id: Arc<str>,
    pub continuations: Vec<ImpactContinuation>,
}

/// Serializable snapshot of the authoritative compiled catalog for inspection and sync.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub epoch: u64,
    pub source_types: Vec<SourceEntityType>,
    pub relationships: Vec<SourceRelationship>,
    pub views: Vec<ViewDefinition>,
}

/// Global compiled catalog of source types, relationships, and view definitions.
#[derive(Clone, Debug)]
pub struct CompiledCatalog {
    epoch: u64,
    source_types: HashSet<Arc<str>>,
    relationships: HashMap<Arc<str>, SourceRelationship>,
    views: HashMap<Arc<str>, CompiledView>,
    direct_views_by_type: HashMap<Arc<str>, Vec<CatalogDirectView>>,
    initial_impacts_by_type: HashMap<Arc<str>, Vec<InitialImpactRoute>>,
}

impl CompiledCatalog {
    pub fn compile(
        epoch: u64,
        source_types: Vec<SourceEntityType>,
        relationships: Vec<SourceRelationship>,
        views: Vec<ViewDefinition>,
        previous: Option<&CompiledCatalog>,
    ) -> Result<Self, ConfigError> {
        let mut interned_types = HashSet::with_capacity(source_types.len());
        for st in source_types {
            if !interned_types.insert(st.id.clone()) {
                return Err(ConfigError::DuplicateSourceType(st.id.to_string()));
            }
        }

        let mut rel_map = HashMap::with_capacity(relationships.len());
        let mut rel_list = Vec::with_capacity(relationships.len());
        for rel in relationships {
            let Some(owner_type) = interned_types.get(&rel.owner_type).cloned() else {
                return Err(ConfigError::UnknownSourceType {
                    context: format!("relationship {:?}", rel.id),
                    source_type: rel.owner_type.to_string(),
                });
            };
            let Some(related_type) = interned_types.get(&rel.related_type).cloned() else {
                return Err(ConfigError::UnknownSourceType {
                    context: format!("relationship {:?}", rel.id),
                    source_type: rel.related_type.to_string(),
                });
            };
            let normalized = SourceRelationship {
                id: rel.id,
                owner_type,
                related_type,
                recursive: rel.recursive,
            };
            if let Some(prev) = previous
                && let Some(prev_rel) = prev.relationships.get(&normalized.id)
                && prev_rel != &normalized
            {
                return Err(ConfigError::ImmutableRelationshipChanged {
                    relationship_id: normalized.id.to_string(),
                });
            }
            if rel_map
                .insert(normalized.id.clone(), normalized.clone())
                .is_some()
            {
                return Err(ConfigError::DuplicateRelationship(
                    normalized.id.to_string(),
                ));
            }
            rel_list.push(normalized);
        }

        let mut compiled_views = HashMap::with_capacity(views.len());
        let mut direct_views_by_type: HashMap<Arc<str>, Vec<CatalogDirectView>> = HashMap::new();
        let mut initial_impact_acc: HashMap<Arc<str>, BTreeMap<Arc<str>, Vec<ImpactContinuation>>> =
            HashMap::new();

        for view in views {
            if compiled_views.contains_key(&view.id) {
                return Err(ConfigError::DuplicateView(view.id.to_string()));
            }
            let Some(root_entity_type) = interned_types.get(&view.root_entity_type).cloned() else {
                return Err(ConfigError::UnknownSourceType {
                    context: format!("view {:?}", view.id),
                    source_type: view.root_entity_type.to_string(),
                });
            };

            let mut builder = ViewDependencyBuilder::new(root_entity_type.clone(), &rel_list)
                .map_err(|source| ConfigError::InvalidDependency {
                    view_id: view.id.to_string(),
                    source,
                })?;

            for dep in &view.dependencies {
                let Some(input_type) = interned_types.get(&dep.input_type).cloned() else {
                    return Err(ConfigError::UnknownSourceType {
                        context: format!("view {:?} dependency {:?}", view.id, dep.id),
                        source_type: dep.input_type.to_string(),
                    });
                };
                let interned_path: Vec<Arc<str>> = dep
                    .path
                    .iter()
                    .map(|rel_id| {
                        rel_map
                            .get(rel_id)
                            .map(|r| r.id.clone())
                            .unwrap_or_else(|| rel_id.clone())
                    })
                    .collect();
                builder = builder
                    .depends_on(input_type, dep.id.clone(), interned_path)
                    .map_err(|source| ConfigError::InvalidDependency {
                        view_id: view.id.to_string(),
                        source,
                    })?;
            }

            let validated_deps = builder.build();
            let mut dep_map = BTreeMap::new();
            for dep in validated_deps {
                dep_map.insert(dep.id.clone(), dep);
            }

            if let Some(prev) = previous
                && let Some(prev_view) = prev.views.get(&view.id)
            {
                for (dep_id, new_dep) in &dep_map {
                    if let Some(prev_dep) = prev_view.dependencies.get(dep_id)
                        && prev_dep != new_dep
                    {
                        return Err(ConfigError::MutatedDependencyPath {
                            view_id: view.id.to_string(),
                            dependency_id: dep_id.to_string(),
                        });
                    }
                }
            }

            let timing = view.timing();
            let view_id = view.id;

            direct_views_by_type
                .entry(root_entity_type.clone())
                .or_default()
                .push(CatalogDirectView {
                    view_id: view_id.clone(),
                    timing,
                });

            let mut view_expansions: HashMap<Arc<str>, HashMap<Arc<str>, CompiledExpansion>> =
                HashMap::with_capacity(dep_map.len());
            for dep in dep_map.values() {
                let first_rel_id = dep.path[0].clone();
                initial_impact_acc
                    .entry(dep.input_type.clone())
                    .or_default()
                    .entry(first_rel_id)
                    .or_default()
                    .push(ImpactContinuation {
                        view_id: view_id.clone(),
                        view_dependency_id: dep.id.clone(),
                    });

                let mut dep_expansions = HashMap::with_capacity(dep.path.len());
                for rel_id in &dep.path {
                    let rel = &rel_map[rel_id];
                    let expansion =
                        dep.expand(rel)
                            .map_err(|source| ConfigError::InvalidDependency {
                                view_id: view_id.to_string(),
                                source,
                            })?;
                    let compiled_expansion = CompiledExpansion {
                        repeat_relationship: expansion
                            .repeat_relationship
                            .map(|id| rel_map[id].id.clone()),
                        next: match expansion.next {
                            ImpactProgress::Resolve { relationship_id } => {
                                CompiledProgress::Resolve {
                                    relationship_id: rel_map[relationship_id].id.clone(),
                                }
                            }
                            ImpactProgress::Refresh => CompiledProgress::Refresh,
                        },
                    };
                    dep_expansions.insert(rel.id.clone(), compiled_expansion);
                }
                view_expansions.insert(dep.id.clone(), dep_expansions);
            }

            compiled_views.insert(
                view_id.clone(),
                CompiledView {
                    id: view_id,
                    root_entity_type,
                    timing,
                    dependencies: dep_map,
                    expansions: view_expansions,
                },
            );
        }

        let initial_impacts_by_type = initial_impact_acc
            .into_iter()
            .map(|(source_type, rel_map)| {
                let routes = rel_map
                    .into_iter()
                    .map(|(relationship_id, continuations)| InitialImpactRoute {
                        relationship_id,
                        continuations,
                    })
                    .collect();
                (source_type, routes)
            })
            .collect();

        Ok(Self {
            epoch,
            source_types: interned_types,
            relationships: rel_map,
            views: compiled_views,
            direct_views_by_type,
            initial_impacts_by_type,
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Build a deterministically sorted serializable snapshot of this compiled catalog.
    pub fn to_snapshot(&self) -> CatalogSnapshot {
        let mut source_types: Vec<SourceEntityType> = self
            .source_types
            .iter()
            .cloned()
            .map(|id| SourceEntityType { id })
            .collect();
        source_types.sort_by(|a, b| a.id.cmp(&b.id));

        let mut relationships: Vec<SourceRelationship> =
            self.relationships.values().cloned().collect();
        relationships.sort_by(|a, b| a.id.cmp(&b.id));

        let mut views: Vec<ViewDefinition> = self
            .views
            .values()
            .map(CompiledView::to_view_definition)
            .collect();
        views.sort_by(|a, b| a.id.cmp(&b.id));

        CatalogSnapshot {
            epoch: self.epoch,
            source_types,
            relationships,
            views,
        }
    }

    pub fn view(&self, view_id: &str) -> Option<&CompiledView> {
        self.views.get(view_id)
    }

    pub fn relationship(&self, relationship_id: &str) -> Option<&SourceRelationship> {
        self.relationships.get(relationship_id)
    }

    pub fn expand(
        &self,
        view_id: &str,
        view_dependency_id: &str,
        relationship_id: &str,
    ) -> Option<&CompiledExpansion> {
        self.views
            .get(view_id)?
            .expansions
            .get(view_dependency_id)?
            .get(relationship_id)
    }

    pub fn expand_interned(
        &self,
        view_id: &Arc<str>,
        view_dependency_id: &Arc<str>,
        relationship_id: &Arc<str>,
    ) -> Option<&CompiledExpansion> {
        self.expand(view_id, view_dependency_id, relationship_id)
    }

    pub fn has_source_type(&self, source_type: &str) -> bool {
        self.source_types.contains(source_type)
    }

    /// Resolve a `Project` fetched on demand against this `CompiledCatalog`,
    /// collecting per-view/per-instance errors without failing valid views.
    pub fn resolve_project<'a>(&'a self, project: &'a Project) -> ResolvedProject<'a> {
        let mut active_incarnations_by_view: HashMap<Arc<str>, Vec<ActiveViewIncarnation>> =
            HashMap::new();
        let mut errors = Vec::new();

        for (view_id, view_cfg) in &project.views {
            let Some(catalog_view) = self.views.get(view_id) else {
                errors.push(ProjectViewError::UnknownView {
                    project_id: project.id.clone(),
                    view_id: view_id.clone(),
                });
                continue;
            };

            let mut tracked_for_view = Vec::new();
            for (instance_id, state) in &view_cfg.instances {
                let duplicate_incarnation = match state {
                    ViewInstanceState::Migrating { current, target }
                        if current.incarnation == target.incarnation =>
                    {
                        Some(&current.incarnation)
                    }
                    ViewInstanceState::FinalizingMigration { current, retired }
                        if current.incarnation == retired.incarnation =>
                    {
                        Some(&current.incarnation)
                    }
                    _ => None,
                };
                if let Some(incarnation) = duplicate_incarnation {
                    errors.push(ProjectViewError::InvalidMigrationIncarnations {
                        project_id: project.id.clone(),
                        view_id: catalog_view.id.clone(),
                        instance_id: instance_id.clone(),
                        incarnation: incarnation.clone(),
                    });
                    continue;
                }

                for tracked in state.tracked_incarnations() {
                    tracked_for_view.push(ActiveViewIncarnation {
                        instance_id: instance_id.clone(),
                        incarnation: tracked.incarnation.clone(),
                        destination: tracked.destination.clone(),
                        timing: catalog_view.timing,
                    });
                }
            }

            if !tracked_for_view.is_empty() {
                active_incarnations_by_view.insert(catalog_view.id.clone(), tracked_for_view);
            }
        }

        ResolvedProject {
            catalog: self,
            project,
            active_incarnations_by_view,
            errors,
        }
    }
}

/// Ephemeral per-project routing view over a `CompiledCatalog` and a fetched `Project`.
#[derive(Debug)]
pub struct ResolvedProject<'a> {
    catalog: &'a CompiledCatalog,
    project: &'a Project,
    active_incarnations_by_view: HashMap<Arc<str>, Vec<ActiveViewIncarnation>>,
    errors: Vec<ProjectViewError>,
}

impl<'a> ResolvedProject<'a> {
    pub fn project_id(&self) -> &Arc<str> {
        &self.project.id
    }

    pub fn catalog_epoch(&self) -> u64 {
        self.catalog.epoch()
    }

    pub fn errors(&self) -> &[ProjectViewError] {
        &self.errors
    }

    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }

    pub fn view_instance_state(
        &self,
        view_id: &str,
        instance_id: &str,
    ) -> Option<&'a ViewInstanceState> {
        self.project
            .views
            .get(view_id)
            .and_then(|v| v.instances.get(instance_id))
    }

    pub fn active_view_incarnations(&self, view_id: &str) -> &[ActiveViewIncarnation] {
        self.active_incarnations_by_view
            .get(view_id)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn is_view_active(&self, view_id: &str) -> bool {
        self.active_incarnations_by_view.contains_key(view_id)
    }

    pub fn is_incarnation_tracked(
        &self,
        view_id: &str,
        instance_id: &str,
        incarnation: &str,
    ) -> bool {
        self.tracked_incarnation_destination(view_id, instance_id, incarnation)
            .is_some()
    }

    pub fn tracked_incarnation_destination(
        &self,
        view_id: &str,
        instance_id: &str,
        incarnation: &str,
    ) -> Option<&Arc<str>> {
        self.active_view_incarnations(view_id)
            .iter()
            .find(|inc| {
                inc.instance_id.as_ref() == instance_id && inc.incarnation.as_ref() == incarnation
            })
            .map(|inc| &inc.destination)
    }

    pub fn direct_views(&self, source_type: &str) -> Vec<DirectViewRoute> {
        let Some(routes) = self.catalog.direct_views_by_type.get(source_type) else {
            return Vec::new();
        };
        let mut result = Vec::new();
        for route in routes {
            if let Some(incarnations) = self.active_incarnations_by_view.get(&route.view_id) {
                for inc in incarnations {
                    result.push(DirectViewRoute {
                        view_id: route.view_id.clone(),
                        instance_id: inc.instance_id.clone(),
                        incarnation: inc.incarnation.clone(),
                        destination: inc.destination.clone(),
                        timing: inc.timing,
                    });
                }
            }
        }
        result
    }

    pub fn initial_impacts(&self, source_type: &str) -> Vec<InitialImpactRoute> {
        let Some(routes) = self.catalog.initial_impacts_by_type.get(source_type) else {
            return Vec::new();
        };
        let mut result = Vec::new();
        for route in routes {
            let continuations: Vec<ImpactContinuation> = route
                .continuations
                .iter()
                .filter(|c| self.active_incarnations_by_view.contains_key(&c.view_id))
                .cloned()
                .collect();
            if !continuations.is_empty() {
                result.push(InitialImpactRoute {
                    relationship_id: route.relationship_id.clone(),
                    continuations,
                });
            }
        }
        result
    }
}
