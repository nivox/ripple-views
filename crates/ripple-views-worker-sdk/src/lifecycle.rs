//! Unary polling driver for `LifecycleWorkerService` with background heartbeats and in-memory `Reattach`.

use crate::{
    auth::BearerAuthInterceptor,
    config::{LifecycleSpec, WorkerConfig},
    context::{LifecycleContext, LifecycleHeartbeatFn, current_epoch_ms},
    error::WorkerError,
    handler::LifecycleHandler,
    types::{BackfillTask, InitializeTask, LifecycleHeartbeatResult, ReclaimTask},
};
use ripple_views_proto::ripple::v1::{
    self as proto, lifecycle_worker_service_client::LifecycleWorkerServiceClient,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tonic::{Code, transport::Endpoint};

type LifecycleClient = LifecycleWorkerServiceClient<
    tonic::service::interceptor::InterceptedService<
        tonic::transport::Channel,
        BearerAuthInterceptor,
    >,
>;

async fn connect_lifecycle_client(
    endpoint_url: &str,
    auth: BearerAuthInterceptor,
) -> Result<LifecycleClient, WorkerError> {
    let ep = Endpoint::from_shared(endpoint_url.to_owned())
        .map_err(|e| WorkerError::Config(format!("invalid endpoint {endpoint_url:?}: {e}")))?;
    let channel = ep
        .connect()
        .await
        .map_err(|e| WorkerError::Transport(format!("connect {endpoint_url}: {e}")))?;
    Ok(LifecycleWorkerServiceClient::with_interceptor(
        channel, auth,
    ))
}

struct ActiveClaimState {
    client: LifecycleClient,
    token: proto::LifecycleLeaseToken,
    lease_expires_at_ms: u64,
    last_checkpoint: Option<serde_json::Value>,
    needs_reattach: bool,
}

impl ActiveClaimState {
    async fn send_heartbeat(
        &mut self,
        endpoint: &str,
        auth: &BearerAuthInterceptor,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<LifecycleHeartbeatResult, WorkerError> {
        if self.needs_reattach {
            if let Ok(fresh) = connect_lifecycle_client(endpoint, auth.clone()).await {
                self.client = fresh;
            }
            let resp = self
                .client
                .reattach(proto::ReattachLifecycleRequest {
                    token: Some(self.token.clone()),
                })
                .await;
            match resp {
                Ok(r) => {
                    if let Some(claim) = r.into_inner().claim {
                        self.lease_expires_at_ms = claim.lease_expires_at_ms;
                    }
                    self.needs_reattach = false;
                }
                Err(status) if status.code() == Code::FailedPrecondition => {
                    return Err(WorkerError::LeaseLost);
                }
                Err(status) => {
                    return Err(WorkerError::Transport(format!("reattach failed: {status}")));
                }
            }
        }

        let checkpoint_json = checkpoint.as_ref().map(|v| v.to_string());
        let resp = self
            .client
            .heartbeat(proto::HeartbeatLifecycleRequest {
                token: Some(self.token.clone()),
                checkpoint_json,
            })
            .await;

        match resp {
            Ok(r) => {
                let inner = r.into_inner();
                self.lease_expires_at_ms = inner.lease_expires_at_ms;
                if let Some(cp) = checkpoint {
                    self.last_checkpoint = Some(cp);
                }
                Ok(LifecycleHeartbeatResult {
                    cancel_requested: inner.cancel_requested,
                    lease_expires_at_ms: inner.lease_expires_at_ms,
                })
            }
            Err(status) if status.code() == Code::FailedPrecondition => Err(WorkerError::LeaseLost),
            Err(status) if status.code() == Code::Unavailable => {
                self.needs_reattach = true;
                Err(WorkerError::Transport(format!(
                    "heartbeat unavailable: {status}"
                )))
            }
            Err(status) => Err(WorkerError::Transport(format!(
                "heartbeat failed: {status}"
            ))),
        }
    }
}

pub(crate) async fn run_lifecycle_poller(
    endpoint: String,
    config: WorkerConfig,
    auth: BearerAuthInterceptor,
    spec: LifecycleSpec,
    handler: Arc<dyn LifecycleHandler>,
    shutdown: CancellationToken,
) {
    let mut backoff = config.reconnect_initial_backoff;
    let mut client: Option<LifecycleClient> = None;
    let wait_timeout_ms = config.lifecycle_acquire_wait.as_millis() as u64;

    loop {
        if shutdown.is_cancelled() {
            return;
        }

        if client.is_none() {
            match connect_lifecycle_client(&endpoint, auth.clone()).await {
                Ok(c) => {
                    client = Some(c);
                    backoff = config.reconnect_initial_backoff;
                }
                Err(err) => {
                    tracing::warn!(endpoint = %endpoint, error = %err, "lifecycle connect failed");
                    tokio::select! {
                        _ = shutdown.cancelled() => return,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = backoff.saturating_mul(2).min(config.reconnect_max_backoff);
                    continue;
                }
            }
        }

        let req = proto::AcquireLifecycleRequest {
            worker_id: config.worker_id.clone(),
            project_ids: spec.project_ids.clone(),
            view_ids: spec.view_ids.clone(),
            allow_initialize: spec.allow_initialize,
            allow_backfill: spec.allow_backfill,
            allow_reclaim: spec.allow_reclaim,
            wait_timeout_ms: Some(wait_timeout_ms),
        };

        let c = client.as_mut().expect("client initialized");
        let acquire_res = tokio::select! {
            _ = shutdown.cancelled() => return,
            res = c.acquire(req) => res,
        };

        match acquire_res {
            Ok(resp) => {
                backoff = config.reconnect_initial_backoff;
                if let Some(claim) = resp.into_inner().claim {
                    let active_client = c.clone();
                    execute_lifecycle_claim(
                        active_client,
                        &endpoint,
                        &auth,
                        claim,
                        &handler,
                        &shutdown,
                        config.shutdown_grace,
                    )
                    .await;
                }
            }
            Err(status) => {
                tracing::warn!(endpoint = %endpoint, status = %status, "lifecycle acquire failed");
                if status.code() == Code::Unavailable || status.code() == Code::Unknown {
                    client = None;
                }
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = backoff.saturating_mul(2).min(config.reconnect_max_backoff);
            }
        }
    }
}

async fn execute_lifecycle_claim(
    client: LifecycleClient,
    endpoint: &str,
    auth: &BearerAuthInterceptor,
    claim: proto::LifecycleClaim,
    handler: &Arc<dyn LifecycleHandler>,
    shutdown: &CancellationToken,
    shutdown_grace: Duration,
) {
    let Some(token) = claim.token else {
        tracing::error!("received LifecycleClaim without token");
        return;
    };
    let Some(task_variant) = claim.task.and_then(|t| t.task) else {
        tracing::error!("received LifecycleClaim without task");
        return;
    };
    let checkpoint = claim
        .checkpoint_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok());

    let state = Arc::new(Mutex::new(ActiveClaimState {
        client,
        token: token.clone(),
        lease_expires_at_ms: claim.lease_expires_at_ms,
        last_checkpoint: checkpoint.clone(),
        needs_reattach: false,
    }));

    let cancel = CancellationToken::new();
    let hb_stop = CancellationToken::new();

    // Spawn background heartbeat loop (handles cancel_requested, LeaseLost, and Reattach on UNAVAILABLE).
    {
        let state = state.clone();
        let cancel = cancel.clone();
        let hb_stop = hb_stop.clone();
        let endpoint = endpoint.to_owned();
        let auth = auth.clone();
        tokio::spawn(async move {
            loop {
                let wait_ms = {
                    let guard = state.lock().await;
                    let remaining = guard.lease_expires_at_ms.saturating_sub(current_epoch_ms());
                    (remaining / 3).clamp(100, 10_000)
                };
                tokio::select! {
                    _ = hb_stop.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
                }
                let mut guard = state.lock().await;
                match guard.send_heartbeat(&endpoint, &auth, None).await {
                    Ok(res) => {
                        if res.cancel_requested {
                            cancel.cancel();
                        }
                    }
                    Err(WorkerError::LeaseLost) => {
                        cancel.cancel();
                        return;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "background lifecycle heartbeat failed; will retry/reattach");
                    }
                }
            }
        });
    }

    let hb_fn: LifecycleHeartbeatFn = {
        let state = state.clone();
        let cancel = cancel.clone();
        let endpoint = endpoint.to_owned();
        let auth = auth.clone();
        Arc::new(move |cp| {
            let state = state.clone();
            let cancel = cancel.clone();
            let endpoint = endpoint.clone();
            let auth = auth.clone();
            Box::pin(async move {
                let mut guard = state.lock().await;
                let res = guard.send_heartbeat(&endpoint, &auth, cp).await?;
                if res.cancel_requested {
                    cancel.cancel();
                }
                Ok(res)
            })
        })
    };

    let ctx = LifecycleContext::new(cancel.clone(), hb_fn);
    let consecutive_failures = claim.consecutive_failures;

    let run_fut = async {
        match task_variant {
            proto::lifecycle_task::Task::Initialize(t) => {
                let task = InitializeTask {
                    project_id: Arc::from(t.project_id),
                    view_id: Arc::from(t.view_id),
                    instance_id: Arc::from(t.instance_id),
                    incarnation: Arc::from(t.incarnation),
                    consecutive_failures,
                    checkpoint,
                };
                let output = handler.initialize(task, &ctx).await?;
                if output.destination.trim().is_empty() {
                    return Err(WorkerError::Handler(
                        "initialize output destination must not be empty".into(),
                    ));
                }
                Ok(Some(
                    serde_json::json!({ "destination": output.destination }),
                ))
            }
            proto::lifecycle_task::Task::Backfill(t) => {
                let task = BackfillTask {
                    project_id: Arc::from(t.project_id),
                    view_id: Arc::from(t.view_id),
                    instance_id: Arc::from(t.instance_id),
                    incarnation: Arc::from(t.incarnation),
                    destination: Arc::from(t.destination),
                    consecutive_failures,
                    checkpoint,
                };
                handler.backfill(task, &ctx).await?;
                Ok(None)
            }
            proto::lifecycle_task::Task::Reclaim(t) => {
                let task = ReclaimTask {
                    project_id: Arc::from(t.project_id),
                    view_id: Arc::from(t.view_id),
                    instance_id: Arc::from(t.instance_id),
                    incarnation: Arc::from(t.incarnation),
                    destination: Arc::from(t.destination),
                    consecutive_failures,
                    checkpoint,
                };
                handler.reclaim(task, &ctx).await?;
                Ok(None)
            }
        }
    };

    // Run handler; if worker shutdown triggers, give it `shutdown_grace` before cancelling.
    let result = tokio::select! {
        res = run_fut => res,
        _ = async {
            shutdown.cancelled().await;
            tokio::time::sleep(shutdown_grace).await;
            cancel.cancel();
            std::future::pending::<()>().await
        } => Err(WorkerError::Cancelled),
    };

    hb_stop.cancel();

    let mut guard = state.lock().await;
    // If control-plane restarted right before completion, ensure we reattach first.
    if guard.needs_reattach {
        let _ = guard.send_heartbeat(endpoint, auth, None).await;
    }

    match result {
        Ok(output_json) => {
            let output_str = output_json.map(|v| v.to_string());
            if let Err(err) = guard
                .client
                .complete(proto::CompleteLifecycleRequest {
                    token: Some(token),
                    output_json: output_str,
                })
                .await
            {
                tracing::warn!(error = %err, "lifecycle complete RPC failed");
            }
        }
        Err(WorkerError::LeaseLost) => {}
        Err(WorkerError::Cancelled) => {
            if let Err(err) = guard
                .client
                .abandon(proto::AbandonLifecycleRequest { token: Some(token) })
                .await
            {
                tracing::warn!(error = %err, "lifecycle abandon RPC failed");
            }
        }
        Err(err) => {
            tracing::warn!(error = %err, "lifecycle handler failed");
            let cp = guard.last_checkpoint.as_ref().map(|v| v.to_string());
            if let Err(rpc_err) = guard
                .client
                .fail(proto::FailLifecycleRequest {
                    token: Some(token),
                    last_error: Some(err.to_string()),
                    checkpoint_json: cp,
                })
                .await
            {
                tracing::warn!(error = %rpc_err, "lifecycle fail RPC failed");
            }
        }
    }
}
