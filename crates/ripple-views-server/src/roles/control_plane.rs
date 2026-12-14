//! `control-plane` role: authoritative static catalog, `control.sqlite` (`projects` + `lifecycle_tasks`),
//! `ProjectLifecycleController`, `LifecycleReconciler`, and Control-Plane REST sub-router.
//!
//! Strictly isolated from `SourceEntityStore` and `ViewEntityStore`.

use crate::{
    config::{CatalogConfig, LifecycleServerConfig},
    error::ServerError,
    http::{
        auth::{BearerAuthState, require_bearer_auth},
        error::ApiError,
    },
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    middleware,
    routing::{get, post},
};
use ripple_views::{
    config::{
        CatalogProvider, CatalogStores, FileRelationshipStore, FileSourceTypeStore,
        FileViewDefinitionStore, LocalCatalogProvider, MutableProjectStore, ProjectStore,
    },
    control_plane::{
        LifecycleReconciler, ProjectLifecycleController, ReconcilerConfig, ReconcilerHandle,
    },
    model::{Project, WallClock},
    sqlite::SqliteEntityStore,
    tasks::{
        DurableLifecycleTaskCoordinator, LifecycleCoordinatorStats, LifecycleTaskCoordinator,
        LifecycleTaskKind, LifecycleTaskRecord, LifecycleTaskState,
    },
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Notify};

const DEFAULT_LIST_LIMIT: usize = 100;
const MAX_LIST_LIMIT: usize = 1_000;

/// Owns all `control-plane` durable state (`control.sqlite`) and background reconciliation.
pub struct ControlPlaneRole {
    catalog: Arc<dyn CatalogProvider>,
    project_store: Arc<dyn ProjectStore>,
    controller: ProjectLifecycleController,
    lifecycle: Arc<DurableLifecycleTaskCoordinator>,
    reconciler_handle: Mutex<Option<ReconcilerHandle>>,
}

impl ControlPlaneRole {
    pub async fn start(
        control_db: SqliteEntityStore,
        catalog_cfg: &CatalogConfig,
        lifecycle_cfg: LifecycleServerConfig,
        wall_clock: Arc<dyn WallClock>,
    ) -> Result<Self, ServerError> {
        let stores = CatalogStores {
            source_types: Arc::new(FileSourceTypeStore::from_path(&catalog_cfg.source_types)?),
            relationships: Arc::new(FileRelationshipStore::from_path(
                &catalog_cfg.relationships,
            )?),
            views: Arc::new(FileViewDefinitionStore::from_path(&catalog_cfg.views)?),
        };
        let catalog: Arc<dyn CatalogProvider> =
            Arc::new(LocalCatalogProvider::from_stores(stores).await?);

        let sqlite_projects = Arc::new(control_db.project_builder().build().await?);
        let mutable_projects: Arc<dyn MutableProjectStore> = sqlite_projects.clone();
        let project_store: Arc<dyn ProjectStore> = sqlite_projects;

        let lifecycle_store = Arc::new(control_db.lifecycle_builder().build().await?);
        let lifecycle = DurableLifecycleTaskCoordinator::start(
            lifecycle_store,
            wall_clock,
            lifecycle_cfg.to_durable_config(),
        )
        .await?;

        let wake = Arc::new(Notify::new());
        let controller = ProjectLifecycleController::new(
            mutable_projects.clone(),
            catalog.catalog_handle(),
            wake.clone(),
        )
        .with_max_cas_retries(lifecycle_cfg.max_cas_retries);

        let reconciler = Arc::new(LifecycleReconciler::new(
            mutable_projects,
            lifecycle.clone(),
            wake,
            ReconcilerConfig {
                drift_interval: Duration::from_millis(lifecycle_cfg.reconciler_drift_ms),
                max_cas_retries: lifecycle_cfg.max_cas_retries,
            },
        ));
        let handle = reconciler.start();

        Ok(Self {
            catalog,
            project_store,
            controller,
            lifecycle,
            reconciler_handle: Mutex::new(Some(handle)),
        })
    }

    pub fn catalog_provider(&self) -> Arc<dyn CatalogProvider> {
        self.catalog.clone()
    }

    pub fn project_store(&self) -> Arc<dyn ProjectStore> {
        self.project_store.clone()
    }

    pub fn lifecycle(&self) -> Arc<dyn LifecycleTaskCoordinator> {
        self.lifecycle.clone()
    }

    pub async fn stats(&self) -> Result<LifecycleCoordinatorStats, ServerError> {
        Ok(self.lifecycle.stats().await?)
    }

    pub fn router(&self, admin_tokens: Option<Vec<String>>) -> Router {
        let state = ControlPlaneHttpState {
            controller: self.controller.clone(),
            lifecycle: self.lifecycle.clone(),
            catalog: self.catalog.clone(),
        };
        let auth = BearerAuthState::new(admin_tokens);
        Router::new()
            .route("/v1/projects", get(list_projects).post(create_project))
            .route(
                "/v1/projects/{project_id}",
                get(get_project).delete(delete_project),
            )
            .route(
                "/v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/enable",
                post(enable_instance),
            )
            .route(
                "/v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/migrate",
                post(migrate_instance),
            )
            .route(
                "/v1/projects/{project_id}/views/{view_id}/instances/{instance_id}/disable",
                post(disable_instance),
            )
            .route("/v1/lifecycle/tasks", get(list_lifecycle_tasks))
            .route("/v1/catalog", get(get_catalog))
            .route("/v1/catalog/source-types", get(get_catalog_source_types))
            .route("/v1/catalog/relationships", get(get_catalog_relationships))
            .route("/v1/catalog/views", get(get_catalog_views))
            .with_state(state)
            .layer(middleware::from_fn_with_state(auth, require_bearer_auth))
    }

    pub async fn shutdown_reconciler(&self) {
        if let Some(handle) = self.reconciler_handle.lock().await.take() {
            handle.shutdown().await;
        }
    }

    pub async fn shutdown_lifecycle(&self) -> Result<(), ServerError> {
        self.lifecycle.shutdown().await?;
        Ok(())
    }
}

#[derive(Clone)]
struct ControlPlaneHttpState {
    controller: ProjectLifecycleController,
    lifecycle: Arc<dyn LifecycleTaskCoordinator>,
    catalog: Arc<dyn CatalogProvider>,
}

#[derive(Deserialize)]
struct ListProjectsQuery {
    limit: Option<usize>,
    after: Option<String>,
}

#[derive(Serialize)]
struct ListProjectsResponse {
    projects: Vec<Project>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_after: Option<String>,
}

#[derive(Deserialize)]
struct CreateProjectRequest {
    project_id: String,
}

#[derive(Serialize)]
struct ProjectResponse {
    project: Project,
}

#[derive(Deserialize)]
struct ListLifecycleTasksQuery {
    project_id: Option<String>,
    kind: Option<String>,
    status: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct ListLifecycleTasksResponse {
    tasks: Vec<LifecycleTaskRecord>,
}

async fn list_projects(
    State(state): State<ControlPlaneHttpState>,
    Query(query): Query<ListProjectsQuery>,
) -> Result<Json<ListProjectsResponse>, ApiError> {
    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let mut projects = state.controller.list_projects().await?;
    if let Some(after) = &query.after {
        projects.retain(|p| p.id.as_ref() > after.as_str());
    }
    let next_after = if projects.len() > limit {
        projects.truncate(limit);
        projects.last().map(|p| p.id.to_string())
    } else {
        None
    };
    Ok(Json(ListProjectsResponse {
        projects,
        next_after,
    }))
}

#[tracing::instrument(skip_all, fields(role = "control-plane", project_id = %req.project_id))]
async fn create_project(
    State(state): State<ControlPlaneHttpState>,
    Json(req): Json<CreateProjectRequest>,
) -> Result<(StatusCode, Json<ProjectResponse>), ApiError> {
    let project = state.controller.create_project(&req.project_id).await?;
    Ok((StatusCode::CREATED, Json(ProjectResponse { project })))
}

#[tracing::instrument(skip_all, fields(role = "control-plane", project_id = %project_id))]
async fn get_project(
    State(state): State<ControlPlaneHttpState>,
    Path(project_id): Path<String>,
) -> Result<Json<ProjectResponse>, ApiError> {
    let project = state
        .controller
        .get_project(&project_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("project {project_id:?} not found")))?;
    Ok(Json(ProjectResponse { project }))
}

#[tracing::instrument(skip_all, fields(role = "control-plane", project_id = %project_id))]
async fn delete_project(
    State(state): State<ControlPlaneHttpState>,
    Path(project_id): Path<String>,
) -> Result<(StatusCode, Json<ProjectResponse>), ApiError> {
    let project = state.controller.delete_project(&project_id).await?;
    Ok((StatusCode::ACCEPTED, Json(ProjectResponse { project })))
}

#[tracing::instrument(
    skip_all,
    fields(
        role = "control-plane",
        project_id = %project_id,
        view_id = %view_id,
        instance_id = %instance_id
    )
)]
async fn enable_instance(
    State(state): State<ControlPlaneHttpState>,
    Path((project_id, view_id, instance_id)): Path<(String, String, String)>,
) -> Result<(StatusCode, Json<ProjectResponse>), ApiError> {
    let project = state
        .controller
        .enable_instance(&project_id, &view_id, &instance_id)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(ProjectResponse { project })))
}

#[tracing::instrument(
    skip_all,
    fields(
        role = "control-plane",
        project_id = %project_id,
        view_id = %view_id,
        instance_id = %instance_id
    )
)]
async fn migrate_instance(
    State(state): State<ControlPlaneHttpState>,
    Path((project_id, view_id, instance_id)): Path<(String, String, String)>,
) -> Result<(StatusCode, Json<ProjectResponse>), ApiError> {
    let project = state
        .controller
        .migrate_instance(&project_id, &view_id, &instance_id)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(ProjectResponse { project })))
}

#[tracing::instrument(
    skip_all,
    fields(
        role = "control-plane",
        project_id = %project_id,
        view_id = %view_id,
        instance_id = %instance_id
    )
)]
async fn disable_instance(
    State(state): State<ControlPlaneHttpState>,
    Path((project_id, view_id, instance_id)): Path<(String, String, String)>,
) -> Result<(StatusCode, Json<ProjectResponse>), ApiError> {
    let outcome = state
        .controller
        .disable_instance(&project_id, &view_id, &instance_id)
        .await?;
    let status = if outcome.already_disabled {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((
        status,
        Json(ProjectResponse {
            project: outcome.project,
        }),
    ))
}

#[tracing::instrument(
    skip_all,
    fields(role = "control-plane", project_id = query.project_id.as_deref())
)]
async fn list_lifecycle_tasks(
    State(state): State<ControlPlaneHttpState>,
    Query(query): Query<ListLifecycleTasksQuery>,
) -> Result<Json<ListLifecycleTasksResponse>, ApiError> {
    let kind_filter = match &query.kind {
        Some(raw) => Some(
            LifecycleTaskKind::parse(raw)
                .ok_or_else(|| ApiError::bad_request(format!("unknown lifecycle kind {raw:?}")))?,
        ),
        None => None,
    };
    let limit = query
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);

    let mut tasks = state.lifecycle.list_tasks().await?;
    tasks.retain(|rec| {
        if let Some(pid) = &query.project_id
            && rec.task.project_id().as_ref() != pid.as_str()
        {
            return false;
        }
        if let Some(kind) = kind_filter
            && rec.task.kind() != kind
        {
            return false;
        }
        if let Some(status) = &query.status
            && task_status_str(&rec.state) != status.as_str()
        {
            return false;
        }
        true
    });
    tasks.truncate(limit);
    Ok(Json(ListLifecycleTasksResponse { tasks }))
}

fn task_status_str(state: &LifecycleTaskState) -> &'static str {
    match state {
        LifecycleTaskState::Pending { .. } => "pending",
        LifecycleTaskState::Running { .. } => "running",
        LifecycleTaskState::Completed { .. } => "completed",
        LifecycleTaskState::Cancelled { .. } => "cancelled",
    }
}

#[tracing::instrument(skip_all, fields(role = "control-plane"))]
async fn get_catalog(
    State(state): State<ControlPlaneHttpState>,
) -> Json<ripple_views::config::CatalogSnapshot> {
    Json(state.catalog.snapshot())
}

#[derive(Serialize)]
struct SourceTypesResponse {
    epoch: u64,
    source_types: Vec<ripple_views::model::SourceEntityType>,
}

async fn get_catalog_source_types(
    State(state): State<ControlPlaneHttpState>,
) -> Json<SourceTypesResponse> {
    let snap = state.catalog.snapshot();
    Json(SourceTypesResponse {
        epoch: snap.epoch,
        source_types: snap.source_types,
    })
}

#[derive(Serialize)]
struct RelationshipsResponse {
    epoch: u64,
    relationships: Vec<ripple_views::model::SourceRelationship>,
}

async fn get_catalog_relationships(
    State(state): State<ControlPlaneHttpState>,
) -> Json<RelationshipsResponse> {
    let snap = state.catalog.snapshot();
    Json(RelationshipsResponse {
        epoch: snap.epoch,
        relationships: snap.relationships,
    })
}

#[derive(Serialize)]
struct ViewsResponse {
    epoch: u64,
    views: Vec<ripple_views::model::ViewDefinition>,
}

async fn get_catalog_views(State(state): State<ControlPlaneHttpState>) -> Json<ViewsResponse> {
    let snap = state.catalog.snapshot();
    Json(ViewsResponse {
        epoch: snap.epoch,
        views: snap.views,
    })
}
