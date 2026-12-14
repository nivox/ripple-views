//! Role-scoped optional Bearer token authentication middleware.

use super::error::ApiError;
use axum::{
    extract::{Request, State},
    http::header,
    middleware::Next,
    response::Response,
};
use std::{collections::HashSet, sync::Arc};

/// Shared Bearer token set (`None` disables authentication for this role).
#[derive(Clone, Debug, Default)]
pub struct BearerAuthState {
    tokens: Option<Arc<HashSet<String>>>,
}

impl BearerAuthState {
    pub fn new(tokens: Option<Vec<String>>) -> Self {
        Self {
            tokens: tokens.map(|list| Arc::new(list.into_iter().collect())),
        }
    }

    pub fn is_authorized(&self, header_value: Option<&str>) -> bool {
        let Some(allowed) = &self.tokens else {
            return true;
        };
        let Some(raw) = header_value else {
            return false;
        };
        let Some(token) = raw.strip_prefix("Bearer ") else {
            return false;
        };
        allowed.contains(token)
    }
}

pub async fn require_bearer_auth(
    State(auth): State<BearerAuthState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let header_val = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if auth.is_authorized(header_val) {
        Ok(next.run(request).await)
    } else {
        Err(ApiError::unauthorized("missing or invalid bearer token"))
    }
}
