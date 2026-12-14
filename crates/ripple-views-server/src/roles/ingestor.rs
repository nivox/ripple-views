//! `ingestor` role: change ingestion REST sub-router (`POST /v1/changes`) backed by `ChangeIngestor`.

use crate::{
    config::IngestConfig,
    http::{
        auth::{BearerAuthState, require_bearer_auth},
        error::ApiError,
    },
};
use axum::{
    Json, Router,
    extract::{State, rejection::JsonRejection},
    middleware,
    routing::post,
};
use ripple_views::{
    entities::ChangeIngestor,
    model::{Change, ChangeMetadata, EntityRef},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Owns the change ingestion boundary (`ChangeIngestor`) without touching `scheduler` internals.
pub struct IngestorRole {
    ingestor: Arc<dyn ChangeIngestor>,
    config: IngestConfig,
}

impl IngestorRole {
    pub fn new(ingestor: Arc<dyn ChangeIngestor>, config: IngestConfig) -> Self {
        Self { ingestor, config }
    }

    pub fn ingestor(&self) -> Arc<dyn ChangeIngestor> {
        self.ingestor.clone()
    }

    pub fn config(&self) -> IngestConfig {
        self.config
    }

    pub fn router(&self, ingest_tokens: Option<Vec<String>>) -> Router {
        let state = IngestorHttpState {
            ingestor: self.ingestor.clone(),
            max_batch_size: self.config.max_batch_size,
        };
        let auth = BearerAuthState::new(ingest_tokens);
        Router::new()
            .route("/v1/changes", post(ingest_changes))
            .with_state(state)
            .layer(middleware::from_fn_with_state(auth, require_bearer_auth))
    }
}

#[derive(Clone)]
struct IngestorHttpState {
    ingestor: Arc<dyn ChangeIngestor>,
    max_batch_size: usize,
}

#[derive(Deserialize)]
struct IngestChangesRequest {
    changes: Vec<IngestChangeItem>,
}

#[derive(Deserialize)]
struct IngestChangeItem {
    project_id: String,
    entity_type: String,
    entity_id: String,
    changed_at: u64,
    #[serde(default)]
    metadata: ChangeMetadata,
}

#[derive(Serialize)]
struct IngestChangesResponse {
    accepted: usize,
}

#[tracing::instrument(skip_all, fields(role = "ingestor", batch_size = tracing::field::Empty))]
async fn ingest_changes(
    State(state): State<IngestorHttpState>,
    payload: Result<Json<IngestChangesRequest>, JsonRejection>,
) -> Result<Json<IngestChangesResponse>, ApiError> {
    let Json(req) = payload.map_err(|rej| ApiError::bad_request(rej.body_text()))?;
    tracing::Span::current().record("batch_size", req.changes.len());
    if req.changes.len() > state.max_batch_size {
        return Err(ApiError::payload_too_large(format!(
            "batch size {} exceeds limit {}",
            req.changes.len(),
            state.max_batch_size
        )));
    }

    let mut changes = Vec::with_capacity(req.changes.len());
    for item in req.changes {
        if item.project_id.trim().is_empty()
            || item.entity_type.trim().is_empty()
            || item.entity_id.trim().is_empty()
        {
            return Err(ApiError::bad_request(
                "project_id, entity_type, and entity_id must not be empty",
            ));
        }
        changes.push(Change {
            entity: EntityRef {
                project_id: Arc::from(item.project_id),
                entity_type: Arc::from(item.entity_type),
                entity_id: item.entity_id,
            },
            changed_at: item.changed_at,
            metadata: item.metadata,
        });
    }

    let accepted = changes.len();
    state
        .ingestor
        .ingest_changes(&changes)
        .await
        .map_err(|e| ApiError::service_unavailable(e.to_string()))?;

    Ok(Json(IngestChangesResponse { accepted }))
}
