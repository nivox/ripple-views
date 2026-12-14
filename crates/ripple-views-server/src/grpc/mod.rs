//! External worker gRPC services (`DemandWorkerService` and `LifecycleWorkerService`),
//! proto ↔ domain conversions, and optional `worker_tokens` Bearer interceptor.

pub mod convert;
pub mod demand_service;
pub mod lifecycle_service;

pub use demand_service::{DemandStreamRegistry, GrpcDemandWorkerService};
pub use lifecycle_service::GrpcLifecycleWorkerService;

use crate::http::auth::BearerAuthState;
use tonic::{Request, Status, service::Interceptor};

/// Tonic interceptor enforcing optional `worker_tokens` Bearer authentication.
#[derive(Clone, Debug, Default)]
pub struct WorkerAuthInterceptor {
    auth: BearerAuthState,
}

impl WorkerAuthInterceptor {
    pub fn new(worker_tokens: Option<Vec<String>>) -> Self {
        Self {
            auth: BearerAuthState::new(worker_tokens),
        }
    }
}

impl Interceptor for WorkerAuthInterceptor {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let header_val = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        if self.auth.is_authorized(header_val) {
            Ok(request)
        } else {
            Err(Status::unauthenticated("missing or invalid worker token"))
        }
    }
}
