//! External `LifecycleWorkerService` gRPC implementation (`control-plane` role).

use super::convert::{
    heartbeat_outcome_to_proto, lifecycle_claim_to_proto, map_lifecycle_error, parse_optional_json,
    proto_token_to_domain,
};
use crate::config::LifecycleServerConfig;
use ripple_views::tasks::{LifecycleCapabilities, LifecycleTaskCoordinator};
use ripple_views_proto::ripple::v1::{
    self as proto, lifecycle_worker_service_server::LifecycleWorkerService,
};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};
use tracing::Instrument;

/// Unary gRPC handler exposing strictly external lifecycle tasks (`Initialize`, `Backfill`, `Reclaim`).
#[derive(Clone)]
pub struct GrpcLifecycleWorkerService {
    coordinator: Arc<dyn LifecycleTaskCoordinator>,
    config: LifecycleServerConfig,
}

impl GrpcLifecycleWorkerService {
    pub fn new(
        coordinator: Arc<dyn LifecycleTaskCoordinator>,
        config: LifecycleServerConfig,
    ) -> Self {
        Self {
            coordinator,
            config,
        }
    }
}

#[tonic::async_trait]
impl LifecycleWorkerService for GrpcLifecycleWorkerService {
    async fn acquire(
        &self,
        request: Request<proto::AcquireLifecycleRequest>,
    ) -> Result<Response<proto::LifecycleClaimResponse>, Status> {
        let req = request.into_inner();
        if req.worker_id.trim().is_empty() {
            return Err(Status::invalid_argument("worker_id must not be empty"));
        }
        if !req.allow_initialize && !req.allow_backfill && !req.allow_reclaim {
            return Ok(Response::new(proto::LifecycleClaimResponse { claim: None }));
        }

        let wait_ms = req
            .wait_timeout_ms
            .unwrap_or(self.config.default_acquire_wait_ms)
            .min(self.config.max_acquire_wait_ms);
        let wait = Duration::from_millis(wait_ms);

        let project_ids = (!req.project_ids.is_empty()).then(|| {
            req.project_ids
                .into_iter()
                .map(Arc::from)
                .collect::<HashSet<_>>()
        });
        let view_ids = (!req.view_ids.is_empty()).then(|| {
            req.view_ids
                .into_iter()
                .map(Arc::from)
                .collect::<HashSet<_>>()
        });

        let caps = LifecycleCapabilities::External {
            project_ids,
            view_ids,
            allow_initialize: req.allow_initialize,
            allow_backfill: req.allow_backfill,
            allow_reclaim: req.allow_reclaim,
        };

        // Cancellation-safe bounded long-poll: if the gRPC RPC is cancelled right as
        // `coordinator.acquire` returns a claim, the spawned task immediately abandons it.
        let coord = self.coordinator.clone();
        let worker_id: Arc<str> = Arc::from(req.worker_id);
        let (mut tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = tokio::select! {
                _ = tx.closed() => return,
                res = tokio::time::timeout(wait, coord.acquire(worker_id, caps)) => res,
            };
            let reply = match result {
                Ok(Ok(claim)) => Ok(Some(claim)),
                Ok(Err(err)) => Err(err),
                Err(_) => Ok(None),
            };
            if let Err(Ok(Some(claim))) = tx.send(reply) {
                let _ = coord.abandon(&claim.token).await;
            }
        });

        let claim = match rx.await {
            Ok(Ok(maybe_claim)) => maybe_claim,
            Ok(Err(err)) => return Err(map_lifecycle_error(err)),
            Err(_) => return Err(Status::unavailable("acquire task cancelled")),
        };

        let proto_claim = claim.map(lifecycle_claim_to_proto).transpose()?;
        Ok(Response::new(proto::LifecycleClaimResponse {
            claim: proto_claim,
        }))
    }

    async fn reattach(
        &self,
        request: Request<proto::ReattachLifecycleRequest>,
    ) -> Result<Response<proto::LifecycleClaimResponse>, Status> {
        let token = proto_token_to_domain(request.into_inner().token)?;
        let span = tracing::info_span!(
            "grpc.lifecycle.reattach",
            role = "control-plane",
            project_id = %token.key.project_id(),
            view_id = token.key.view_id().map(|v| v.as_ref()),
            lease_id = %token.lease_id
        );
        let claim = self
            .coordinator
            .reattach(&token)
            .instrument(span)
            .await
            .map_err(map_lifecycle_error)?;
        Ok(Response::new(proto::LifecycleClaimResponse {
            claim: Some(lifecycle_claim_to_proto(claim)?),
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<proto::HeartbeatLifecycleRequest>,
    ) -> Result<Response<proto::HeartbeatLifecycleResponse>, Status> {
        let req = request.into_inner();
        let token = proto_token_to_domain(req.token)?;
        let checkpoint = parse_optional_json(req.checkpoint_json.as_deref())?;
        let span = tracing::info_span!(
            "grpc.lifecycle.heartbeat",
            role = "control-plane",
            project_id = %token.key.project_id(),
            view_id = token.key.view_id().map(|v| v.as_ref()),
            lease_id = %token.lease_id
        );
        let outcome = self
            .coordinator
            .heartbeat(&token, checkpoint)
            .instrument(span)
            .await
            .map_err(map_lifecycle_error)?;
        Ok(Response::new(heartbeat_outcome_to_proto(outcome)))
    }

    async fn complete(
        &self,
        request: Request<proto::CompleteLifecycleRequest>,
    ) -> Result<Response<proto::CompleteLifecycleResponse>, Status> {
        let req = request.into_inner();
        let token = proto_token_to_domain(req.token)?;
        let output = parse_optional_json(req.output_json.as_deref())?;
        let span = tracing::info_span!(
            "grpc.lifecycle.complete",
            role = "control-plane",
            project_id = %token.key.project_id(),
            view_id = token.key.view_id().map(|v| v.as_ref()),
            lease_id = %token.lease_id
        );
        self.coordinator
            .complete(&token, output)
            .instrument(span)
            .await
            .map_err(map_lifecycle_error)?;
        Ok(Response::new(proto::CompleteLifecycleResponse {}))
    }

    async fn fail(
        &self,
        request: Request<proto::FailLifecycleRequest>,
    ) -> Result<Response<proto::FailLifecycleResponse>, Status> {
        let req = request.into_inner();
        let token = proto_token_to_domain(req.token)?;
        let checkpoint = parse_optional_json(req.checkpoint_json.as_deref())?;
        let span = tracing::info_span!(
            "grpc.lifecycle.fail",
            role = "control-plane",
            project_id = %token.key.project_id(),
            view_id = token.key.view_id().map(|v| v.as_ref()),
            lease_id = %token.lease_id
        );
        self.coordinator
            .fail(&token, req.last_error, checkpoint)
            .instrument(span)
            .await
            .map_err(map_lifecycle_error)?;
        Ok(Response::new(proto::FailLifecycleResponse {}))
    }

    async fn abandon(
        &self,
        request: Request<proto::AbandonLifecycleRequest>,
    ) -> Result<Response<proto::AbandonLifecycleResponse>, Status> {
        let token = proto_token_to_domain(request.into_inner().token)?;
        let span = tracing::info_span!(
            "grpc.lifecycle.abandon",
            role = "control-plane",
            project_id = %token.key.project_id(),
            view_id = token.key.view_id().map(|v| v.as_ref()),
            lease_id = %token.lease_id
        );
        self.coordinator
            .abandon(&token)
            .instrument(span)
            .await
            .map_err(map_lifecycle_error)?;
        Ok(Response::new(proto::AbandonLifecycleResponse {}))
    }
}
