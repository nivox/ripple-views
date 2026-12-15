//! Optional Bearer token authentication interceptor for worker gRPC clients.

use crate::error::WorkerError;
use tonic::{
    Request, Status,
    metadata::{Ascii, MetadataValue},
    service::Interceptor,
};

/// Tonic client interceptor attaching `authorization: Bearer <token>` when configured.
#[derive(Clone, Debug, Default)]
pub struct BearerAuthInterceptor {
    header: Option<MetadataValue<Ascii>>,
}

impl BearerAuthInterceptor {
    pub fn new(token: Option<&str>) -> Result<Self, WorkerError> {
        let header = match token {
            None => None,
            Some(t) => {
                let trimmed = t.trim();
                if trimmed.is_empty() {
                    return Err(WorkerError::Config(
                        "auth_token must not be empty when configured".into(),
                    ));
                }
                let val = MetadataValue::try_from(format!("Bearer {trimmed}")).map_err(|e| {
                    WorkerError::Config(format!("invalid auth_token metadata header: {e}"))
                })?;
                Some(val)
            }
        };
        Ok(Self { header })
    }
}

impl Interceptor for BearerAuthInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(val) = &self.header {
            request.metadata_mut().insert("authorization", val.clone());
        }
        Ok(request)
    }
}
