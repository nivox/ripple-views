use super::{
    Result, RunConfig,
    backend::{
        CountingDemandObserver, ErrorRecordingProjectObserver, IngestionStores, MeteredProjectStore,
    },
    workload::Plan,
};
use ripple_views::{
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore,
    },
    entities::{CoalescerConfig, EntityManager, EntityManagerDeps},
    model::{
        Project, ProjectViewConfig, SourceEntityType, SourceRelationship, ViewDefinition,
        ViewDependencyBuilder, ViewInstanceState,
    },
};
use std::{collections::BTreeMap, sync::Arc};

pub(super) struct IngestionHarness {
    pub engine: Arc<EntityManager>,
    pub _catalog: CatalogManager,
    pub projects: Arc<MeteredProjectStore>,
    pub observer: Arc<CountingDemandObserver>,
    pub project_errors: Arc<ErrorRecordingProjectObserver>,
}

pub(super) fn relationship_id(parent: &str, child: &str) -> String {
    format!("{parent}-{child}")
}

pub(super) fn view_id(root: &str) -> String {
    root.to_string()
}

pub(super) fn dependency_id(child: &str) -> String {
    format!("{child}-dep")
}

pub(super) fn instance_id(idx: usize) -> String {
    format!("inst-{idx}")
}

pub(super) fn project_id(idx: usize) -> String {
    format!("project-{idx}")
}

pub(super) fn entity_id(idx: usize) -> String {
    format!("entity-{idx}")
}

pub(super) async fn build_harness(
    plan: &Plan,
    stores: &IngestionStores,
    config: &RunConfig,
) -> Result<IngestionHarness> {
    let source_types: Vec<SourceEntityType> = plan
        .entity_types
        .iter()
        .map(|et| SourceEntityType {
            id: et.name.as_str().into(),
        })
        .collect();

    let mut rels = Vec::new();
    for et in &plan.entity_types {
        if let Some(parent_idx) = et.parent {
            let parent_name = &plan.entity_types[parent_idx].name;
            rels.push(SourceRelationship {
                id: relationship_id(parent_name, &et.name).into(),
                owner_type: parent_name.as_str().into(),
                related_type: et.name.as_str().into(),
                recursive: false,
            });
        }
    }

    let mut views = Vec::new();
    for (root_idx, et) in plan.entity_types.iter().enumerate() {
        if et.parent.is_some() {
            continue;
        }
        let mut builder = ViewDependencyBuilder::new(et.name.as_str(), &rels)?;
        for child in &plan.entity_types {
            if child.parent == Some(root_idx) {
                let rel_id = relationship_id(&et.name, &child.name);
                builder = builder.depends_on(
                    child.name.as_str(),
                    dependency_id(&child.name),
                    [rel_id.as_str()],
                )?;
            }
        }
        views.push(ViewDefinition {
            id: view_id(&et.name).into(),
            root_entity_type: et.name.as_str().into(),
            dependencies: builder.build(),
            stability_period: 2,
            max_latency: 30,
        });
    }

    let catalog = CatalogManager::new(CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new(source_types)),
        relationships: Arc::new(InMemoryRelationshipStore::new(rels)),
        views: Arc::new(InMemoryViewDefinitionStore::new(views.clone())),
    })
    .await?;

    let mut project_views = BTreeMap::new();
    for view in &views {
        let mut instances = BTreeMap::new();
        for inst_idx in 0..plan.instances_per_view {
            instances.insert(
                Arc::from(instance_id(inst_idx)),
                ViewInstanceState::Active {
                    current: ripple_views::model::IncarnationState {
                        incarnation: "inc-1".into(),
                        phase: ripple_views::model::IncarnationPhase::Ready {
                            destination: "dest-inc-1".into(),
                        },
                    },
                },
            );
        }
        project_views.insert(view.id.clone(), ProjectViewConfig { instances });
    }

    let project_list: Vec<Project> = (0..plan.projects_count)
        .map(|idx| Project {
            id: Arc::from(project_id(idx)),
            status: ripple_views::model::ProjectStatus::Active,
            views: project_views.clone(),
        })
        .collect();

    let projects = Arc::new(MeteredProjectStore::new(InMemoryProjectStore::new(
        project_list,
    )));
    let observer = Arc::new(CountingDemandObserver::default());
    let project_errors = Arc::new(ErrorRecordingProjectObserver::default());

    let mut deps = EntityManagerDeps::new(
        catalog.handle(),
        projects.clone(),
        stores.source.clone(),
        stores.view.clone(),
    );
    deps.observer = observer.clone();
    deps.diagnostics = project_errors.clone();
    deps.max_cas_retries = config.max_cas_retries;
    deps.coalescing = CoalescerConfig {
        enabled: config.coalesce_demands,
        max_tracked_keys: config.coalescer_max_tracked_keys,
        max_wave_keys: config.coalescer_max_wave_keys,
    };

    let engine = Arc::new(EntityManager::builder(deps).build());

    Ok(IngestionHarness {
        engine,
        _catalog: catalog,
        projects,
        observer,
        project_errors,
    })
}
