//! Bidirectional streaming drivers for `DemandWorkerService` (`ResolveStream`, `RefreshStream`).

use crate::{
    auth::BearerAuthInterceptor,
    config::{RefreshSpec, ResolveSpec, WorkerConfig},
    context::{ApplyTargetsCommand, RefreshContext, ResolutionContext},
    convert::{
        entity_ref_to_proto, refresh_batch_from_proto, resolution_batch_from_proto,
        target_pages_to_proto, view_entity_ref_to_proto,
    },
    error::WorkerError,
    handler::{Refresher, Resolver},
    types::{BatchOutcome, EntityRef, RefreshBatch, ResolutionBatch, ViewEntityRef},
};
use ripple_views_proto::ripple::v1::{
    self as proto, demand_worker_service_client::DemandWorkerServiceClient,
};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;
use uuid::Uuid;

const OUTBOUND_BUFFER: usize = 128;
const MAX_IN_FLIGHT_PULLS_CAP: usize = 16;

fn next_backoff(current: Duration, max: Duration) -> Duration {
    current.saturating_mul(2).min(max)
}

async fn connect_demand_client(
    endpoint_url: &str,
    auth: BearerAuthInterceptor,
) -> Result<
    DemandWorkerServiceClient<
        tonic::service::interceptor::InterceptedService<
            tonic::transport::Channel,
            BearerAuthInterceptor,
        >,
    >,
    WorkerError,
> {
    let ep = Endpoint::from_shared(endpoint_url.to_owned())
        .map_err(|e| WorkerError::Config(format!("invalid endpoint {endpoint_url:?}: {e}")))?;
    let channel = ep
        .connect()
        .await
        .map_err(|e| WorkerError::Transport(format!("connect {endpoint_url}: {e}")))?;
    Ok(DemandWorkerServiceClient::with_interceptor(channel, auth))
}

// ---------------------------------------------------------------------------
// ResolveStream driver
// ---------------------------------------------------------------------------

struct ActiveLeaseEntry {
    cancel: CancellationToken,
    heartbeat_stop: CancellationToken,
    settle_ack: Option<oneshot::Sender<Result<(), WorkerError>>>,
}

enum ResolveTaskDone {
    Finished {
        lease_id: String,
        batch: ResolutionBatch,
        result: Result<BatchOutcome<EntityRef>, WorkerError>,
    },
}

pub(crate) async fn run_resolve_loop(
    endpoint: String,
    config: WorkerConfig,
    auth: BearerAuthInterceptor,
    spec: ResolveSpec,
    handler: Arc<dyn Resolver>,
    shutdown: CancellationToken,
) {
    let mut backoff = config.reconnect_initial_backoff;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        match connect_demand_client(&endpoint, auth.clone()).await {
            Ok(client) => {
                backoff = config.reconnect_initial_backoff;
                let res =
                    run_resolve_session(client, &endpoint, &config, &spec, &handler, &shutdown)
                        .await;
                if let Err(err) = res {
                    tracing::warn!(endpoint = %endpoint, error = %err, "resolve stream ended with error");
                }
            }
            Err(err) => {
                tracing::warn!(endpoint = %endpoint, error = %err, "resolve connect failed");
            }
        }
        if shutdown.is_cancelled() {
            return;
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = next_backoff(backoff, config.reconnect_max_backoff);
    }
}

async fn run_resolve_session(
    mut client: DemandWorkerServiceClient<
        tonic::service::interceptor::InterceptedService<
            tonic::transport::Channel,
            BearerAuthInterceptor,
        >,
    >,
    endpoint: &str,
    config: &WorkerConfig,
    spec: &ResolveSpec,
    handler: &Arc<dyn Resolver>,
    shutdown: &CancellationToken,
) -> Result<(), WorkerError> {
    let (out_tx, out_rx) = mpsc::channel::<proto::ResolveWorkerMessage>(OUTBOUND_BUFFER);

    // CRITICAL: Send Configure BEFORE awaiting `resolve_stream(...)`, because the server
    // awaits the first inbound message before returning response headers.
    out_tx
        .send(proto::ResolveWorkerMessage {
            payload: Some(proto::resolve_worker_message::Payload::Configure(
                proto::ResolveConfigure {
                    relationship_ids: spec.relationship_ids.clone(),
                    project_ids: spec.project_ids.clone(),
                    max_batch_size: spec.max_batch_size,
                },
            )),
        })
        .await
        .map_err(|_| WorkerError::Transport("outbound resolve channel closed".into()))?;

    let mut inbound = client
        .resolve_stream(ReceiverStream::new(out_rx))
        .await
        .map_err(|e| WorkerError::Transport(format!("resolve_stream rpc failed: {e}")))?
        .into_inner();

    let (apply_tx, mut apply_rx) = mpsc::channel::<ApplyTargetsCommand>(OUTBOUND_BUFFER);
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<ResolveTaskDone>();

    let mut active_leases: HashMap<String, ActiveLeaseEntry> = HashMap::new();
    let mut pending_applies: HashMap<String, oneshot::Sender<Result<(), WorkerError>>> =
        HashMap::new();
    let mut in_flight_pulls: usize = 0;
    let mut draining = false;
    let mut shutdown_deadline: Option<tokio::time::Instant> = None;

    let max_pulls = spec.concurrency.clamp(1, MAX_IN_FLIGHT_PULLS_CAP);
    let wait_timeout_ms = config.pull_wait_timeout.as_millis() as u64;

    loop {
        // Issue PullWork requests up to concurrency cap when healthy.
        while !draining
            && !shutdown.is_cancelled()
            && in_flight_pulls < max_pulls
            && active_leases.len() + in_flight_pulls < spec.concurrency
        {
            let request_id = Uuid::new_v4().to_string();
            if out_tx
                .send(proto::ResolveWorkerMessage {
                    payload: Some(proto::resolve_worker_message::Payload::Pull(
                        proto::PullWork {
                            request_id,
                            wait_timeout_ms,
                        },
                    )),
                })
                .await
                .is_err()
            {
                cancel_all_leases(&mut active_leases, &mut pending_applies);
                return Err(WorkerError::Transport("resolve outbound closed".into()));
            }
            in_flight_pulls += 1;
        }

        if (draining || shutdown.is_cancelled()) && active_leases.is_empty() {
            return Ok(());
        }

        tokio::select! {
            _ = shutdown.cancelled(), if shutdown_deadline.is_none() => {
                shutdown_deadline = Some(tokio::time::Instant::now() + config.shutdown_grace);
            }

            _ = async {
                match shutdown_deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => {
                // Grace period elapsed: cancel remaining tasks and neutrally release leases via empty Settle.
                for (lease_id, mut entry) in active_leases.drain() {
                    entry.cancel.cancel();
                    entry.heartbeat_stop.cancel();
                    let _ = entry.settle_ack.take();
                    let _ = out_tx.send(proto::ResolveWorkerMessage {
                        payload: Some(proto::resolve_worker_message::Payload::Settle(
                            proto::SettleResolution {
                                lease_id,
                                completions: Vec::new(),
                                failures: Vec::new(),
                            },
                        )),
                    }).await;
                }
                fail_pending_applies(&mut pending_applies, WorkerError::Cancelled);
                // Briefly wait for server to process neutral releases before closing stream.
                let _ = tokio::time::timeout(Duration::from_millis(200), async {
                    while let Some(Ok(_)) = inbound.next().await {}
                }).await;
                return Ok(());
            }

            Some(cmd) = apply_rx.recv() => {
                let request_id = Uuid::new_v4().to_string();
                pending_applies.insert(request_id.clone(), cmd.reply);
                let msg = proto::ResolveWorkerMessage {
                    payload: Some(proto::resolve_worker_message::Payload::ApplyTargets(
                        proto::ApplyResolutionTargets {
                            lease_id: cmd.lease_id,
                            request_id,
                            pages: target_pages_to_proto(cmd.pages),
                        },
                    )),
                };
                if out_tx.send(msg).await.is_err() {
                    cancel_all_leases(&mut active_leases, &mut pending_applies);
                    return Err(WorkerError::Transport("resolve outbound closed".into()));
                }
            }

            Some(ResolveTaskDone::Finished { lease_id, batch, result }) = done_rx.recv() => {
                if let Some(entry) = active_leases.get(&lease_id) {
                    // Stop background heartbeats before settling to avoid late heartbeat races.
                    entry.heartbeat_stop.cancel();
                } else {
                    continue;
                }

                let settle_msg = match result {
                    Ok(outcome) => Some(build_resolve_settle(lease_id.clone(), outcome)),
                    Err(WorkerError::LeaseLost) => {
                        active_leases.remove(&lease_id);
                        None
                    }
                    Err(WorkerError::Cancelled) if shutdown.is_cancelled() || draining => {
                        // Neutral release via empty Settle.
                        Some(proto::SettleResolution {
                            lease_id: lease_id.clone(),
                            completions: Vec::new(),
                            failures: Vec::new(),
                        })
                    }
                    Err(err) => {
                        let outcome = BatchOutcome::fail_all_resolution(&batch, err.to_string());
                        Some(build_resolve_settle(lease_id.clone(), outcome))
                    }
                };

                if let Some(settle) = settle_msg {
                    let (ack_tx, _ack_rx) = oneshot::channel();
                    if let Some(entry) = active_leases.get_mut(&lease_id) {
                        entry.settle_ack = Some(ack_tx);
                    }
                    if out_tx
                        .send(proto::ResolveWorkerMessage {
                            payload: Some(proto::resolve_worker_message::Payload::Settle(settle)),
                        })
                        .await
                        .is_err()
                    {
                        cancel_all_leases(&mut active_leases, &mut pending_applies);
                        return Err(WorkerError::Transport("resolve outbound closed".into()));
                    }
                }
            }

            inbound_msg = inbound.next() => {
                match inbound_msg {
                    Some(Ok(msg)) => {
                        let Some(payload) = msg.payload else { continue; };
                        match payload {
                            proto::resolve_server_message::Payload::Assigned(assigned) => {
                                in_flight_pulls = in_flight_pulls.saturating_sub(1);
                                if let Some(proto_batch) = assigned.batch {
                                    let batch = resolution_batch_from_proto(proto_batch)?;
                                    let lease_id = batch.lease_id.clone();
                                    let lease_timeout_ms = batch.lease_timeout_ms;
                                    let cancel = CancellationToken::new();
                                    let heartbeat_stop = CancellationToken::new();

                                    spawn_resolve_heartbeat(
                                        out_tx.clone(),
                                        lease_id.clone(),
                                        lease_timeout_ms,
                                        heartbeat_stop.clone(),
                                    );
                                    active_leases.insert(
                                        lease_id.clone(),
                                        ActiveLeaseEntry {
                                            cancel: cancel.clone(),
                                            heartbeat_stop,
                                            settle_ack: None,
                                        },
                                    );

                                    let ctx = ResolutionContext::new(
                                        lease_id.clone(),
                                        batch.max_latest_ms(),
                                        cancel,
                                        apply_tx.clone(),
                                        config.target_flush_page_limit,
                                        config.target_flush_id_limit,
                                    );
                                    let handler = handler.clone();
                                    let done_tx = done_tx.clone();
                                    tokio::spawn(async move {
                                        let res = match handler.resolve(batch.clone(), &ctx).await {
                                            Ok(outcome) => match ctx.flush_targets().await {
                                                Ok(()) => Ok(outcome),
                                                Err(err) => Err(err),
                                            },
                                            Err(err) => Err(err),
                                        };
                                        let _ = done_tx.send(ResolveTaskDone::Finished {
                                            lease_id,
                                            batch,
                                            result: res,
                                        });
                                    });
                                }
                            }
                            proto::resolve_server_message::Payload::TargetsApplied(ack) => {
                                if let Some(tx) = pending_applies.remove(&ack.request_id) {
                                    let _ = tx.send(Ok(()));
                                }
                            }
                            proto::resolve_server_message::Payload::Settled(settled) => {
                                if let Some(entry) = active_leases.remove(&settled.lease_id)
                                    && let Some(tx) = entry.settle_ack
                                {
                                    let _ = tx.send(Ok(()));
                                }
                            }
                            proto::resolve_server_message::Payload::Drain(drain) => {
                                tracing::info!(
                                    endpoint = %endpoint,
                                    reason = %drain.reason,
                                    grace_period_ms = drain.grace_period_ms,
                                    "resolve stream received StreamDrain"
                                );
                                draining = true;
                            }
                            proto::resolve_server_message::Payload::Error(err) => {
                                if let Some(req_id) = err.request_id.as_deref() {
                                    if let Some(tx) = pending_applies.remove(req_id) {
                                        let _ = tx.send(Err(WorkerError::ApplyTargetsFailed {
                                            code: err.code,
                                            message: err.message,
                                        }));
                                    } else {
                                        in_flight_pulls = in_flight_pulls.saturating_sub(1);
                                        tracing::warn!(
                                            endpoint = %endpoint,
                                            code = %err.code,
                                            message = %err.message,
                                            "resolve pull error"
                                        );
                                    }
                                } else if !err.lease_id.is_empty() {
                                    if let Some(entry) = active_leases.remove(&err.lease_id) {
                                        entry.cancel.cancel();
                                        entry.heartbeat_stop.cancel();
                                        if let Some(tx) = entry.settle_ack {
                                            let _ = tx.send(Err(WorkerError::Protocol(err.message)));
                                        }
                                    }
                                } else {
                                    tracing::warn!(
                                        endpoint = %endpoint,
                                        code = %err.code,
                                        message = %err.message,
                                        "resolve stream error"
                                    );
                                }
                            }
                        }
                    }
                    Some(Err(status)) => {
                        cancel_all_leases(&mut active_leases, &mut pending_applies);
                        return Err(WorkerError::Transport(format!("resolve stream error: {status}")));
                    }
                    None => {
                        cancel_all_leases(&mut active_leases, &mut pending_applies);
                        return Ok(());
                    }
                }
            }
        }
    }
}

fn spawn_resolve_heartbeat(
    out_tx: mpsc::Sender<proto::ResolveWorkerMessage>,
    lease_id: String,
    lease_timeout_ms: u64,
    stop: CancellationToken,
) {
    let interval_ms = (lease_timeout_ms / 3).max(50);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.tick().await; // skip immediate tick
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = ticker.tick() => {
                    if out_tx
                        .send(proto::ResolveWorkerMessage {
                            payload: Some(proto::resolve_worker_message::Payload::Heartbeat(
                                proto::StreamHeartbeat {
                                    lease_id: lease_id.clone(),
                                },
                            )),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
}

fn build_resolve_settle(
    lease_id: String,
    outcome: BatchOutcome<EntityRef>,
) -> proto::SettleResolution {
    proto::SettleResolution {
        lease_id,
        completions: outcome
            .completions
            .into_iter()
            .map(|(entity, covered_through_ms)| proto::ResolutionCompletion {
                entity: Some(entity_ref_to_proto(&entity)),
                covered_through_ms,
            })
            .collect(),
        failures: outcome
            .failures
            .into_iter()
            .map(|(entity, last_error)| proto::ResolutionFailure {
                entity: Some(entity_ref_to_proto(&entity)),
                last_error,
            })
            .collect(),
    }
}

fn cancel_all_leases(
    active: &mut HashMap<String, ActiveLeaseEntry>,
    pending_applies: &mut HashMap<String, oneshot::Sender<Result<(), WorkerError>>>,
) {
    for (_, entry) in active.drain() {
        entry.cancel.cancel();
        entry.heartbeat_stop.cancel();
    }
    fail_pending_applies(pending_applies, WorkerError::LeaseLost);
}

fn fail_pending_applies(
    pending_applies: &mut HashMap<String, oneshot::Sender<Result<(), WorkerError>>>,
    err: WorkerError,
) {
    let msg = err.to_string();
    for (_, tx) in pending_applies.drain() {
        let _ = tx.send(Err(WorkerError::Transport(msg.clone())));
    }
}

// ---------------------------------------------------------------------------
// RefreshStream driver
// ---------------------------------------------------------------------------

enum RefreshTaskDone {
    Finished {
        lease_id: String,
        batch: RefreshBatch,
        result: Result<BatchOutcome<ViewEntityRef>, WorkerError>,
    },
}

pub(crate) async fn run_refresh_loop(
    endpoint: String,
    config: WorkerConfig,
    auth: BearerAuthInterceptor,
    spec: RefreshSpec,
    handler: Arc<dyn Refresher>,
    shutdown: CancellationToken,
) {
    let mut backoff = config.reconnect_initial_backoff;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        match connect_demand_client(&endpoint, auth.clone()).await {
            Ok(client) => {
                backoff = config.reconnect_initial_backoff;
                let res =
                    run_refresh_session(client, &endpoint, &config, &spec, &handler, &shutdown)
                        .await;
                if let Err(err) = res {
                    tracing::warn!(endpoint = %endpoint, error = %err, "refresh stream ended with error");
                }
            }
            Err(err) => {
                tracing::warn!(endpoint = %endpoint, error = %err, "refresh connect failed");
            }
        }
        if shutdown.is_cancelled() {
            return;
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = next_backoff(backoff, config.reconnect_max_backoff);
    }
}

async fn run_refresh_session(
    mut client: DemandWorkerServiceClient<
        tonic::service::interceptor::InterceptedService<
            tonic::transport::Channel,
            BearerAuthInterceptor,
        >,
    >,
    endpoint: &str,
    config: &WorkerConfig,
    spec: &RefreshSpec,
    handler: &Arc<dyn Refresher>,
    shutdown: &CancellationToken,
) -> Result<(), WorkerError> {
    let (out_tx, out_rx) = mpsc::channel::<proto::RefreshWorkerMessage>(OUTBOUND_BUFFER);

    // CRITICAL: Send Configure BEFORE awaiting `refresh_stream(...)`.
    out_tx
        .send(proto::RefreshWorkerMessage {
            payload: Some(proto::refresh_worker_message::Payload::Configure(
                proto::RefreshConfigure {
                    view_ids: spec.view_ids.clone(),
                    project_ids: spec.project_ids.clone(),
                    max_batch_size: spec.max_batch_size,
                },
            )),
        })
        .await
        .map_err(|_| WorkerError::Transport("outbound refresh channel closed".into()))?;

    let mut inbound = client
        .refresh_stream(ReceiverStream::new(out_rx))
        .await
        .map_err(|e| WorkerError::Transport(format!("refresh_stream rpc failed: {e}")))?
        .into_inner();

    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<RefreshTaskDone>();

    let mut active_leases: HashMap<String, ActiveLeaseEntry> = HashMap::new();
    let mut in_flight_pulls: usize = 0;
    let mut draining = false;
    let mut shutdown_deadline: Option<tokio::time::Instant> = None;

    let max_pulls = spec.concurrency.clamp(1, MAX_IN_FLIGHT_PULLS_CAP);
    let wait_timeout_ms = config.pull_wait_timeout.as_millis() as u64;

    loop {
        while !draining
            && !shutdown.is_cancelled()
            && in_flight_pulls < max_pulls
            && active_leases.len() + in_flight_pulls < spec.concurrency
        {
            let request_id = Uuid::new_v4().to_string();
            if out_tx
                .send(proto::RefreshWorkerMessage {
                    payload: Some(proto::refresh_worker_message::Payload::Pull(
                        proto::PullWork {
                            request_id,
                            wait_timeout_ms,
                        },
                    )),
                })
                .await
                .is_err()
            {
                cancel_refresh_leases(&mut active_leases);
                return Err(WorkerError::Transport("refresh outbound closed".into()));
            }
            in_flight_pulls += 1;
        }

        if (draining || shutdown.is_cancelled()) && active_leases.is_empty() {
            return Ok(());
        }

        tokio::select! {
            _ = shutdown.cancelled(), if shutdown_deadline.is_none() => {
                shutdown_deadline = Some(tokio::time::Instant::now() + config.shutdown_grace);
            }

            _ = async {
                match shutdown_deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => {
                for (lease_id, mut entry) in active_leases.drain() {
                    entry.cancel.cancel();
                    entry.heartbeat_stop.cancel();
                    let _ = entry.settle_ack.take();
                    let _ = out_tx.send(proto::RefreshWorkerMessage {
                        payload: Some(proto::refresh_worker_message::Payload::Settle(
                            proto::SettleRefresh {
                                lease_id,
                                completions: Vec::new(),
                                failures: Vec::new(),
                            },
                        )),
                    }).await;
                }
                let _ = tokio::time::timeout(Duration::from_millis(200), async {
                    while let Some(Ok(_)) = inbound.next().await {}
                }).await;
                return Ok(());
            }

            Some(RefreshTaskDone::Finished { lease_id, batch, result }) = done_rx.recv() => {
                if let Some(entry) = active_leases.get(&lease_id) {
                    entry.heartbeat_stop.cancel();
                } else {
                    continue;
                }

                let settle_msg = match result {
                    Ok(outcome) => Some(build_refresh_settle(lease_id.clone(), outcome)),
                    Err(WorkerError::LeaseLost) => {
                        active_leases.remove(&lease_id);
                        None
                    }
                    Err(WorkerError::Cancelled) if shutdown.is_cancelled() || draining => {
                        Some(proto::SettleRefresh {
                            lease_id: lease_id.clone(),
                            completions: Vec::new(),
                            failures: Vec::new(),
                        })
                    }
                    Err(err) => {
                        let outcome = BatchOutcome::fail_all_refresh(&batch, err.to_string());
                        Some(build_refresh_settle(lease_id.clone(), outcome))
                    }
                };

                if let Some(settle) = settle_msg {
                    let (ack_tx, _ack_rx) = oneshot::channel();
                    if let Some(entry) = active_leases.get_mut(&lease_id) {
                        entry.settle_ack = Some(ack_tx);
                    }
                    if out_tx
                        .send(proto::RefreshWorkerMessage {
                            payload: Some(proto::refresh_worker_message::Payload::Settle(settle)),
                        })
                        .await
                        .is_err()
                    {
                        cancel_refresh_leases(&mut active_leases);
                        return Err(WorkerError::Transport("refresh outbound closed".into()));
                    }
                }
            }

            inbound_msg = inbound.next() => {
                match inbound_msg {
                    Some(Ok(msg)) => {
                        let Some(payload) = msg.payload else { continue; };
                        match payload {
                            proto::refresh_server_message::Payload::Assigned(assigned) => {
                                in_flight_pulls = in_flight_pulls.saturating_sub(1);
                                if let Some(proto_batch) = assigned.batch {
                                    let batch = refresh_batch_from_proto(proto_batch)?;
                                    let lease_id = batch.lease_id.clone();
                                    let lease_timeout_ms = batch.lease_timeout_ms;
                                    let cancel = CancellationToken::new();
                                    let heartbeat_stop = CancellationToken::new();

                                    spawn_refresh_heartbeat(
                                        out_tx.clone(),
                                        lease_id.clone(),
                                        lease_timeout_ms,
                                        heartbeat_stop.clone(),
                                    );
                                    active_leases.insert(
                                        lease_id.clone(),
                                        ActiveLeaseEntry {
                                            cancel: cancel.clone(),
                                            heartbeat_stop,
                                            settle_ack: None,
                                        },
                                    );

                                    let ctx = RefreshContext::new(batch.max_latest_ms(), cancel);
                                    let handler = handler.clone();
                                    let done_tx = done_tx.clone();
                                    tokio::spawn(async move {
                                        let res = handler.refresh(batch.clone(), &ctx).await;
                                        let _ = done_tx.send(RefreshTaskDone::Finished {
                                            lease_id,
                                            batch,
                                            result: res,
                                        });
                                    });
                                }
                            }
                            proto::refresh_server_message::Payload::Settled(settled) => {
                                if let Some(entry) = active_leases.remove(&settled.lease_id)
                                    && let Some(tx) = entry.settle_ack
                                {
                                    let _ = tx.send(Ok(()));
                                }
                            }
                            proto::refresh_server_message::Payload::Drain(drain) => {
                                tracing::info!(
                                    endpoint = %endpoint,
                                    reason = %drain.reason,
                                    grace_period_ms = drain.grace_period_ms,
                                    "refresh stream received StreamDrain"
                                );
                                draining = true;
                            }
                            proto::refresh_server_message::Payload::Error(err) => {
                                if err.request_id.is_some() {
                                    in_flight_pulls = in_flight_pulls.saturating_sub(1);
                                    tracing::warn!(
                                        endpoint = %endpoint,
                                        code = %err.code,
                                        message = %err.message,
                                        "refresh pull error"
                                    );
                                } else if !err.lease_id.is_empty() {
                                    if let Some(entry) = active_leases.remove(&err.lease_id) {
                                        entry.cancel.cancel();
                                        entry.heartbeat_stop.cancel();
                                        if let Some(tx) = entry.settle_ack {
                                            let _ = tx.send(Err(WorkerError::Protocol(err.message)));
                                        }
                                    }
                                } else {
                                    tracing::warn!(
                                        endpoint = %endpoint,
                                        code = %err.code,
                                        message = %err.message,
                                        "refresh stream error"
                                    );
                                }
                            }
                        }
                    }
                    Some(Err(status)) => {
                        cancel_refresh_leases(&mut active_leases);
                        return Err(WorkerError::Transport(format!("refresh stream error: {status}")));
                    }
                    None => {
                        cancel_refresh_leases(&mut active_leases);
                        return Ok(());
                    }
                }
            }
        }
    }
}

fn spawn_refresh_heartbeat(
    out_tx: mpsc::Sender<proto::RefreshWorkerMessage>,
    lease_id: String,
    lease_timeout_ms: u64,
    stop: CancellationToken,
) {
    let interval_ms = (lease_timeout_ms / 3).max(50);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = ticker.tick() => {
                    if out_tx
                        .send(proto::RefreshWorkerMessage {
                            payload: Some(proto::refresh_worker_message::Payload::Heartbeat(
                                proto::StreamHeartbeat {
                                    lease_id: lease_id.clone(),
                                },
                            )),
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
}

fn build_refresh_settle(
    lease_id: String,
    outcome: BatchOutcome<ViewEntityRef>,
) -> proto::SettleRefresh {
    proto::SettleRefresh {
        lease_id,
        completions: outcome
            .completions
            .into_iter()
            .map(|(entity, covered_through_ms)| proto::RefreshCompletion {
                entity: Some(view_entity_ref_to_proto(&entity)),
                covered_through_ms,
            })
            .collect(),
        failures: outcome
            .failures
            .into_iter()
            .map(|(entity, last_error)| proto::RefreshFailure {
                entity: Some(view_entity_ref_to_proto(&entity)),
                last_error,
            })
            .collect(),
    }
}

fn cancel_refresh_leases(active: &mut HashMap<String, ActiveLeaseEntry>) {
    for (_, entry) in active.drain() {
        entry.cancel.cancel();
        entry.heartbeat_stop.cancel();
    }
}
