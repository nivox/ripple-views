//! Uniform JSON error envelope and status mapping for REST endpoints.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use ripple_views::{
    config::ConfigStoreError,
    control_plane::ControlPlaneError,
    store::StoreError,
    tasks::{DemandTaskCoordinatorError, LifecycleError},
};
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
}

#[derive(Clone, Debug, Serialize)]
struct ErrorEnvelope {
    error: ErrorBody,
}

/// Structured HTTP API error serialized as `{ "error": { "code", "message" } }`.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthorized", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "conflict", message)
    }

    pub fn payload_too_large(message: impl Into<String>) -> Self {
        Self::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", message)
    }

    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            message,
        )
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorEnvelope {
                error: ErrorBody {
                    code: self.code,
                    message: self.message,
                },
            }),
        )
            .into_response()
    }
}

impl From<ControlPlaneError> for ApiError {
    fn from(err: ControlPlaneError) -> Self {
        match err {
            ControlPlaneError::InvalidInput(msg) => Self::bad_request(msg),
            ControlPlaneError::UnknownView(view) => {
                Self::bad_request(format!("unknown view {view:?} in catalog"))
            }
            ControlPlaneError::ProjectNotFound(id) => {
                Self::not_found(format!("project {id:?} not found"))
            }
            ControlPlaneError::ProjectAlreadyExists(id) => {
                Self::conflict(format!("project {id:?} already exists"))
            }
            ControlPlaneError::ProjectDeleting(id) => {
                Self::conflict(format!("project {id:?} is deleting"))
            }
            ControlPlaneError::Conflict(msg) => Self::conflict(msg),
            ControlPlaneError::CasRetriesExhausted { .. } => {
                Self::service_unavailable(err.to_string())
            }
            ControlPlaneError::ConfigStore(e) => Self::service_unavailable(e.to_string()),
            ControlPlaneError::Lifecycle(e) => Self::from(e),
        }
    }
}

impl From<LifecycleError> for ApiError {
    fn from(err: LifecycleError) -> Self {
        match err {
            LifecycleError::Shutdown | LifecycleError::Store(_) => {
                Self::service_unavailable(err.to_string())
            }
            _ => Self::internal(err.to_string()),
        }
    }
}

impl From<DemandTaskCoordinatorError> for ApiError {
    fn from(err: DemandTaskCoordinatorError) -> Self {
        Self::service_unavailable(err.to_string())
    }
}

impl From<StoreError> for ApiError {
    fn from(err: StoreError) -> Self {
        Self::service_unavailable(err.to_string())
    }
}

impl From<ConfigStoreError> for ApiError {
    fn from(err: ConfigStoreError) -> Self {
        Self::service_unavailable(err.to_string())
    }
}
