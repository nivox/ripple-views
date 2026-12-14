//! `scheduler` role: `BoundedHorizonCoordinator`, reactive `GcCandidate` pruning,
//! and failed-entity diagnostics REST sub-router.

use crate::{
    error::ServerError,
    http::{
        auth::{BearerAuthState, require_bearer_auth},
        error::ApiError,
    },
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    middleware,
    routing::get,
};
use ripple_views::{
    entities::{EntityManager, GcHandle, start_reactive_gc_background},
    model::{EntityRef, FailureState, Timestamp, ViewEntityRef},
    store::{SourceEntityStore, ViewEntityStore},
    tasks::{
        BoundedHorizonConfig, BoundedHorizonCoordinator, BoundedHorizonIndexStats,
        DemandTaskCoordinator, DemandTaskCoordinatorDeps, DemandTaskCoordinatorStats,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;

const DEFAULT_FAILED_LIMIT: usize = 100;
const MAX_FAILED_LIMIT: usize = 1_000;

/// Owns `BoundedHorizonCoordinator`, reactive GC pruning, and entity-failure diagnostics.
pub struct SchedulerRole {
    coordinator: Arc<BoundedHorizonCoordinator>,
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    reactive_gc: Mutex<Option<GcHandle>>,
}

impl SchedulerRole {
    pub async fn start(
        deps: DemandTaskCoordinatorDeps,
        config: BoundedHorizonConfig,
        entities: &EntityManager,
        reactive_gc_batch_limit: usize,
    ) -> Result<Self, ServerError> {
        let sources = deps.sources.clone();
        let views = deps.views.clone();
        let coordinator = Arc::new(BoundedHorizonCoordinator::start(deps, config).await?);
        let reactive_gc = start_reactive_gc_background(entities.gc(), reactive_gc_batch_limit);
        Ok(Self {
            coordinator,
            sources,
            views,
            reactive_gc: Mutex::new(Some(reactive_gc)),
        })
    }

    pub fn coordinator(&self) -> Arc<BoundedHorizonCoordinator> {
        self.coordinator.clone()
    }

    pub async fn demand_stats(&self) -> Result<DemandTaskCoordinatorStats, ServerError> {
        Ok(self.coordinator.stats().await?)
    }

    pub async fn index_stats(&self) -> Result<BoundedHorizonIndexStats, ServerError> {
        Ok(self.coordinator.index_stats().await?)
    }

    pub fn router(&self, admin_tokens: Option<Vec<String>>) -> Router {
        let state = SchedulerHttpState {
            sources: self.sources.clone(),
            views: self.views.clone(),
        };
        let auth = BearerAuthState::new(admin_tokens);
        Router::new()
            .route("/v1/projects/{project_id}/failed", get(list_failed))
            .with_state(state)
            .layer(middleware::from_fn_with_state(auth, require_bearer_auth))
    }

    pub async fn shutdown_reactive_gc(&self) {
        if let Some(handle) = self.reactive_gc.lock().await.take() {
            handle.shutdown().await;
        }
    }

    pub async fn shutdown_coordinator(&self) -> Result<(), ServerError> {
        self.coordinator.shutdown().await?;
        Ok(())
    }
}

#[derive(Clone)]
struct SchedulerHttpState {
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
}

#[derive(Deserialize)]
struct FailedQuery {
    view_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct FailedSourceEntry {
    entity: EntityRef,
    eligible_at: Timestamp,
    pending_since: Timestamp,
    failures: HashMap<String, FailureState>,
}

#[derive(Serialize)]
struct FailedViewEntry {
    entity: ViewEntityRef,
    eligible_at: Timestamp,
    pending_since: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<FailureState>,
}

#[derive(Serialize)]
struct FailedEntitiesResponse {
    sources: Vec<FailedSourceEntry>,
    views: Vec<FailedViewEntry>,
}

#[tracing::instrument(
    skip_all,
    fields(role = "scheduler", project_id = %project_id, view_id = query.view_id.as_deref())
)]
async fn list_failed(
    State(state): State<SchedulerHttpState>,
    Path(project_id): Path<String>,
    Query(query): Query<FailedQuery>,
) -> Result<Json<FailedEntitiesResponse>, ApiError> {
    let limit = query
        .limit
        .unwrap_or(DEFAULT_FAILED_LIMIT)
        .clamp(1, MAX_FAILED_LIMIT);

    let sources = if query.view_id.is_none() {
        let entries = state.sources.scan_failed(Some(&project_id), limit).await?;
        hydrate_failed_sources(&state.sources, entries).await?
    } else {
        Vec::new()
    };

    let view_entries = state
        .views
        .scan_failed(Some(&project_id), query.view_id.as_deref(), limit)
        .await?;
    let views = hydrate_failed_views(&state.views, view_entries).await?;

    Ok(Json(FailedEntitiesResponse { sources, views }))
}

async fn hydrate_failed_sources(
    store: &Arc<dyn SourceEntityStore>,
    entries: Vec<ripple_views::store::PendingEntry<EntityRef>>,
) -> Result<Vec<FailedSourceEntry>, ApiError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let keys: Vec<EntityRef> = entries.iter().map(|e| e.key.clone()).collect();
    let states: HashMap<EntityRef, ripple_views::model::SourceEntityState> = store
        .read_many(&keys)
        .await?
        .into_iter()
        .filter_map(|(k, v)| v.map(|ver| (k, ver.state)))
        .collect();

    Ok(entries
        .into_iter()
        .map(|entry| {
            let failures = states
                .get(&entry.key)
                .map(|s| {
                    s.impacts
                        .iter()
                        .filter_map(|(rel, imp)| {
                            imp.failure.as_ref().map(|f| (rel.to_string(), f.clone()))
                        })
                        .collect()
                })
                .unwrap_or_default();
            FailedSourceEntry {
                entity: entry.key,
                eligible_at: entry.eligible_at,
                pending_since: entry.pending_since,
                failures,
            }
        })
        .collect())
}

async fn hydrate_failed_views(
    store: &Arc<dyn ViewEntityStore>,
    entries: Vec<ripple_views::store::PendingEntry<ViewEntityRef>>,
) -> Result<Vec<FailedViewEntry>, ApiError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let keys: Vec<ViewEntityRef> = entries.iter().map(|e| e.key.clone()).collect();
    let states: HashMap<ViewEntityRef, ripple_views::model::ViewEntityState> = store
        .read_many(&keys)
        .await?
        .into_iter()
        .filter_map(|(k, v)| v.map(|ver| (k, ver.state)))
        .collect();

    Ok(entries
        .into_iter()
        .map(|entry| {
            let failure = states
                .get(&entry.key)
                .and_then(|s| s.pending_demand())
                .and_then(|d| d.failure.clone());
            FailedViewEntry {
                entity: entry.key,
                eligible_at: entry.eligible_at,
                pending_since: entry.pending_since,
                failure,
            }
        })
        .collect())
}
