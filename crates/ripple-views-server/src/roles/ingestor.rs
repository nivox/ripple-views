//! `ingestor` role: change ingestion boundary and REST sub-router.

use crate::config::IngestConfig;
use axum::Router;
use ripple_views::entities::ChangeIngestor;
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

    pub fn router(&self, _ingest_tokens: Option<Vec<String>>) -> Router {
        Router::new()
    }
}
