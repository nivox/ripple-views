//! Bidirectional streaming `DemandWorkerService` (`ResolveStream`, `RefreshStream`)
//! backed by `DemandTaskCoordinator` (`scheduler` role).

use super::convert::{
    build_resolution_target_pages, parse_refresh_settle, parse_resolution_settle,
    refresh_item_to_proto, refresh_settle_outcome_to_proto, resolution_item_to_proto,
    resolution_settle_outcome_to_proto,
};
use crate::config::DemandServerConfig;
use ripple_views::tasks::{
    DemandTaskCoordinator, DemandTaskCoordinatorError, LeaseFailure, RefreshCapabilities,
    RefreshLease, ResolutionCapabilities, ResolutionLease,
};
use ripple_views_proto::ripple::v1::{
    self as proto, demand_worker_service_server::DemandWorkerService,
};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, Notify, mpsc, watch},
    time::Instant,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument;
use uuid::Uuid;

const DEFAULT_MAX_BATCH_SIZE: usize = 64;
const OUTBOUND_BUFFER: usize = 128;

/// Tracks active demand worker streams and coordinates graceful `Drain` on server shutdown.
pub struct DemandStreamRegistry {
    drain_tx: watch::Sender<bool>,
    active_streams: AtomicUsize,
    all_closed: Notify,
}

impl Default for DemandStreamRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl DemandStreamRegistry {
    pub fn new() -> Self {
        let (drain_tx, _) = watch::channel(false);
        Self {
            drain_tx,
            active_streams: AtomicUsize::new(0),
            all_closed: Notify::new(),
        }
    }

    fn subscribe_drain(&self) -> watch::Receiver<bool> {
        self.drain_tx.subscribe()
    }

    fn enter_stream(self: &Arc<Self>) -> StreamGuard {
        self.active_streams.fetch_add(1, Ordering::AcqRel);
        StreamGuard {
            registry: self.clone(),
        }
    }

    /// Signal all active demand streams to emit `StreamDrain` and wait up to `grace_period`
    /// (plus a small buffer) for them to finish cleanly.
    pub async fn drain_and_wait(&self, grace_period: Duration) {
        let _ = self.drain_tx.send(true);
        let deadline = Instant::now() + grace_period + Duration::from_millis(500);
        loop {
            let notified = self.all_closed.notified();
            if self.active_streams.load(Ordering::Acquire) == 0 {
                return;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return;
            }
        }
    }
}

struct StreamGuard {
    registry: Arc<DemandStreamRegistry>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if self.registry.active_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.registry.all_closed.notify_waiters();
        }
    }
}

/// gRPC implementation of `DemandWorkerService`.
#[derive(Clone)]
pub struct GrpcDemandWorkerService {
    coordinator: Arc<dyn DemandTaskCoordinator>,
    config: DemandServerConfig,
    registry: Arc<DemandStreamRegistry>,
}

impl GrpcDemandWorkerService {
    pub fn new(
        coordinator: Arc<dyn DemandTaskCoordinator>,
        config: DemandServerConfig,
        registry: Arc<DemandStreamRegistry>,
    ) -> Self {
        Self {
            coordinator,
            config,
            registry,
        }
    }
}

#[tonic::async_trait]
impl DemandWorkerService for GrpcDemandWorkerService {
    type ResolveStreamStream = ReceiverStream<Result<proto::ResolveServerMessage, Status>>;
    type RefreshStreamStream = ReceiverStream<Result<proto::RefreshServerMessage, Status>>;

    async fn resolve_stream(
        &self,
        request: Request<Streaming<proto::ResolveWorkerMessage>>,
    ) -> Result<Response<Self::ResolveStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("stream closed before Configure"))?
            .map_err(|e| Status::invalid_argument(format!("stream read error: {e}")))?;
        let Some(proto::resolve_worker_message::Payload::Configure(cfg)) = first.payload else {
            return Err(Status::invalid_argument(
                "first message on ResolveStream must be Configure",
            ));
        };
        let caps = ResolutionCapabilities {
            relationship_ids: non_empty_set(cfg.relationship_ids),
            project_ids: non_empty_set(cfg.project_ids),
            max_batch_size: if cfg.max_batch_size == 0 {
                DEFAULT_MAX_BATCH_SIZE
            } else {
                cfg.max_batch_size as usize
            },
        };

        let (outbound_tx, outbound_rx) = mpsc::channel(OUTBOUND_BUFFER);
        let guard = self.registry.enter_stream();
        let drain_rx = self.registry.subscribe_drain();
        let coord = self.coordinator.clone();
        let config = self.config;
        let span = tracing::info_span!("grpc.demand.resolve_stream", role = "scheduler");
        tokio::spawn(
            async move {
                let _guard = guard;
                run_resolve_stream(inbound, outbound_tx, coord, caps, config, drain_rx).await;
            }
            .instrument(span),
        );

        Ok(Response::new(ReceiverStream::new(outbound_rx)))
    }

    async fn refresh_stream(
        &self,
        request: Request<Streaming<proto::RefreshWorkerMessage>>,
    ) -> Result<Response<Self::RefreshStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("stream closed before Configure"))?
            .map_err(|e| Status::invalid_argument(format!("stream read error: {e}")))?;
        let Some(proto::refresh_worker_message::Payload::Configure(cfg)) = first.payload else {
            return Err(Status::invalid_argument(
                "first message on RefreshStream must be Configure",
            ));
        };
        let caps = RefreshCapabilities {
            view_ids: non_empty_set(cfg.view_ids),
            project_ids: non_empty_set(cfg.project_ids),
            max_batch_size: if cfg.max_batch_size == 0 {
                DEFAULT_MAX_BATCH_SIZE
            } else {
                cfg.max_batch_size as usize
            },
        };

        let (outbound_tx, outbound_rx) = mpsc::channel(OUTBOUND_BUFFER);
        let guard = self.registry.enter_stream();
        let drain_rx = self.registry.subscribe_drain();
        let coord = self.coordinator.clone();
        let config = self.config;
        let span = tracing::info_span!("grpc.demand.refresh_stream", role = "scheduler");
        tokio::spawn(
            async move {
                let _guard = guard;
                run_refresh_stream(inbound, outbound_tx, coord, caps, config, drain_rx).await;
            }
            .instrument(span),
        );

        Ok(Response::new(ReceiverStream::new(outbound_rx)))
    }
}

fn non_empty_set(items: Vec<String>) -> Option<HashSet<Arc<str>>> {
    (!items.is_empty()).then(|| items.into_iter().map(Arc::from).collect())
}

struct ActiveLease<L> {
    lease: Arc<Mutex<Option<L>>>,
    deadline: Instant,
}

fn earliest_deadline<L>(leases: &HashMap<String, ActiveLease<L>>) -> Option<Instant> {
    leases.values().map(|a| a.deadline).min()
}

fn take_expired_ids<L>(leases: &HashMap<String, ActiveLease<L>>, now: Instant) -> Vec<String> {
    leases
        .iter()
        .filter(|(_, a)| a.deadline <= now)
        .map(|(id, _)| id.clone())
        .collect()
}

// ---------------------------------------------------------------------------
// ResolveStream loop
// ---------------------------------------------------------------------------

enum ResolvePullEvent {
    Done {
        request_id: String,
        result: Result<Option<ResolutionLease>, DemandTaskCoordinatorError>,
    },
}

fn resolve_error_msg(
    lease_id: String,
    request_id: Option<String>,
    code: &'static str,
    message: String,
) -> proto::ResolveServerMessage {
    proto::ResolveServerMessage {
        payload: Some(proto::resolve_server_message::Payload::Error(
            proto::StreamError {
                lease_id,
                request_id,
                code: code.into(),
                message,
            },
        )),
    }
}

async fn fail_resolution_lease(lease: ResolutionLease, reason: &str) {
    let failures: Vec<LeaseFailure<_>> = lease
        .items
        .iter()
        .map(|item| LeaseFailure {
            entity: item.entity.clone(),
            last_error: Some(reason.to_owned()),
        })
        .collect();
    let _ = lease.fail(&failures).await;
}

async fn run_resolve_stream(
    mut inbound: Streaming<proto::ResolveWorkerMessage>,
    outbound: mpsc::Sender<Result<proto::ResolveServerMessage, Status>>,
    coordinator: Arc<dyn DemandTaskCoordinator>,
    caps: ResolutionCapabilities,
    config: DemandServerConfig,
    mut drain_rx: watch::Receiver<bool>,
) {
    let lease_timeout = Duration::from_millis(config.lease_timeout_ms);
    let drain_grace = Duration::from_millis(config.drain_grace_ms);
    let (pull_tx, mut pull_rx) = mpsc::unbounded_channel::<ResolvePullEvent>();
    let (pull_cancel_tx, pull_cancel_rx) = watch::channel(false);

    let mut active: HashMap<String, ActiveLease<ResolutionLease>> = HashMap::new();
    let mut in_flight_pulls: usize = 0;
    let mut draining = *drain_rx.borrow();
    let mut drain_deadline: Option<Instant> = None;

    if draining {
        let _ = outbound
            .send(Ok(proto::ResolveServerMessage {
                payload: Some(proto::resolve_server_message::Payload::Drain(
                    proto::StreamDrain {
                        reason: "server_shutdown".into(),
                        grace_period_ms: config.drain_grace_ms,
                    },
                )),
            }))
            .await;
        drain_deadline = Some(Instant::now() + drain_grace);
    }

    loop {
        if draining && active.is_empty() {
            break;
        }
        let next_wake = match (draining, drain_deadline, earliest_deadline(&active)) {
            (true, Some(d), _) => Some(d),
            (false, _, w) => w,
            _ => None,
        };

        tokio::select! {
            _ = drain_rx.changed(), if !draining => {
                if *drain_rx.borrow() {
                    draining = true;
                    let _ = pull_cancel_tx.send(true);
                    let _ = outbound.send(Ok(proto::ResolveServerMessage {
                        payload: Some(proto::resolve_server_message::Payload::Drain(proto::StreamDrain {
                            reason: "server_shutdown".into(),
                            grace_period_ms: config.drain_grace_ms,
                        })),
                    })).await;
                    drain_deadline = Some(Instant::now() + drain_grace);
                }
            }

            Some(ev) = pull_rx.recv() => {
                let ResolvePullEvent::Done { request_id, result } = ev;
                in_flight_pulls = in_flight_pulls.saturating_sub(1);
                match result {
                    Ok(Some(lease)) if !draining => {
                        let lease_id = Uuid::new_v4().to_string();
                        let batch = proto::ResolutionBatchAssignment {
                            lease_id: lease_id.clone(),
                            project_id: lease.project_id.to_string(),
                            relationship_id: lease.relationship_id.to_string(),
                            lease_timeout_ms: config.lease_timeout_ms,
                            items: lease.items.iter().map(resolution_item_to_proto).collect(),
                        };
                        active.insert(
                            lease_id,
                            ActiveLease {
                                lease: Arc::new(Mutex::new(Some(lease))),
                                deadline: Instant::now() + lease_timeout,
                            },
                        );
                        let _ = outbound.send(Ok(proto::ResolveServerMessage {
                            payload: Some(proto::resolve_server_message::Payload::Assigned(
                                proto::ResolveAssigned {
                                    request_id,
                                    batch: Some(batch),
                                },
                            )),
                        })).await;
                    }
                    Ok(_) => {
                        let _ = outbound.send(Ok(proto::ResolveServerMessage {
                            payload: Some(proto::resolve_server_message::Payload::Assigned(
                                proto::ResolveAssigned {
                                    request_id,
                                    batch: None,
                                },
                            )),
                        })).await;
                    }
                    Err(err) => {
                        let _ = outbound.send(Ok(resolve_error_msg(
                            String::new(),
                            Some(request_id),
                            "UNAVAILABLE",
                            err.to_string(),
                        ))).await;
                    }
                }
            }

            msg = inbound.next() => {
                match msg {
                    Some(Ok(worker_msg)) => {
                        handle_resolve_worker_msg(
                            worker_msg,
                            draining,
                            &mut active,
                            &mut in_flight_pulls,
                            &coordinator,
                            &caps,
                            config,
                            lease_timeout,
                            &outbound,
                            &pull_tx,
                            &pull_cancel_rx,
                        ).await;
                    }
                    Some(Err(_)) | None => {
                        let _ = pull_cancel_tx.send(true);
                        if !draining {
                            for (_, entry) in active.drain() {
                                if let Some(lease) = entry.lease.lock().await.take() {
                                    fail_resolution_lease(lease, "worker disconnected").await;
                                }
                            }
                        }
                        // On draining disconnect, remaining leases drop neutrally (Drop::abandon).
                        break;
                    }
                }
            }

            _ = async {
                match next_wake {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                if draining {
                    // Grace period elapsed: drop remaining leases neutrally (Drop::abandon).
                    break;
                }
                let now = Instant::now();
                for lease_id in take_expired_ids(&active, now) {
                    if let Some(entry) = active.remove(&lease_id) {
                        let out = outbound.clone();
                        tokio::spawn(async move {
                            if let Some(lease) = entry.lease.lock().await.take() {
                                fail_resolution_lease(lease, "lease timeout").await;
                            }
                            let _ = out.send(Ok(resolve_error_msg(
                                lease_id,
                                None,
                                "DEADLINE_EXCEEDED",
                                "lease timeout".into(),
                            ))).await;
                        });
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_resolve_worker_msg(
    msg: proto::ResolveWorkerMessage,
    draining: bool,
    active: &mut HashMap<String, ActiveLease<ResolutionLease>>,
    in_flight_pulls: &mut usize,
    coordinator: &Arc<dyn DemandTaskCoordinator>,
    caps: &ResolutionCapabilities,
    config: DemandServerConfig,
    lease_timeout: Duration,
    outbound: &mpsc::Sender<Result<proto::ResolveServerMessage, Status>>,
    pull_tx: &mpsc::UnboundedSender<ResolvePullEvent>,
    pull_cancel_rx: &watch::Receiver<bool>,
) {
    let Some(payload) = msg.payload else {
        return;
    };
    match payload {
        proto::resolve_worker_message::Payload::Configure(_) => {
            let _ = outbound
                .send(Ok(resolve_error_msg(
                    String::new(),
                    None,
                    "INVALID_ARGUMENT",
                    "Configure already completed for this stream".into(),
                )))
                .await;
        }
        proto::resolve_worker_message::Payload::Pull(pull) => {
            if draining {
                let _ = outbound
                    .send(Ok(proto::ResolveServerMessage {
                        payload: Some(proto::resolve_server_message::Payload::Assigned(
                            proto::ResolveAssigned {
                                request_id: pull.request_id,
                                batch: None,
                            },
                        )),
                    }))
                    .await;
                return;
            }
            if *in_flight_pulls >= config.max_in_flight_pulls_per_stream
                || active.len() + *in_flight_pulls >= config.max_active_leases_per_stream
            {
                let _ = outbound
                    .send(Ok(resolve_error_msg(
                        String::new(),
                        Some(pull.request_id),
                        "RESOURCE_EXHAUSTED",
                        "too many concurrent pulls or active leases".into(),
                    )))
                    .await;
                return;
            }
            *in_flight_pulls += 1;
            let coord = coordinator.clone();
            let caps = caps.clone();
            let tx = pull_tx.clone();
            let mut cancel = pull_cancel_rx.clone();
            let wait = Duration::from_millis(pull.wait_timeout_ms.min(config.max_pull_wait_ms));
            tokio::spawn(async move {
                let result = tokio::select! {
                    _ = cancel.changed() => Ok(None),
                    res = tokio::time::timeout(wait, coord.acquire_resolution(caps)) => match res {
                        Ok(Ok(lease)) => Ok(Some(lease)),
                        Ok(Err(err)) => Err(err),
                        Err(_) => Ok(None),
                    }
                };
                let _ = tx.send(ResolvePullEvent::Done {
                    request_id: pull.request_id,
                    result,
                });
            });
        }
        proto::resolve_worker_message::Payload::ApplyTargets(req) => {
            let Some(entry) = active.get_mut(&req.lease_id) else {
                let _ = outbound
                    .send(Ok(resolve_error_msg(
                        req.lease_id,
                        Some(req.request_id),
                        "NOT_FOUND",
                        "unknown or expired lease_id".into(),
                    )))
                    .await;
                return;
            };
            entry.deadline = Instant::now() + lease_timeout;
            let lease_arc = entry.lease.clone();
            let out = outbound.clone();
            tokio::spawn(async move {
                let guard = lease_arc.lock().await;
                let Some(lease) = guard.as_ref() else {
                    let _ = out
                        .send(Ok(resolve_error_msg(
                            req.lease_id,
                            Some(req.request_id),
                            "NOT_FOUND",
                            "lease already settled or expired".into(),
                        )))
                        .await;
                    return;
                };
                let pages = match build_resolution_target_pages(lease, &req.pages) {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = out
                            .send(Ok(resolve_error_msg(
                                req.lease_id,
                                Some(req.request_id),
                                "INVALID_ARGUMENT",
                                msg,
                            )))
                            .await;
                        return;
                    }
                };
                match lease.apply_targets(&pages).await {
                    Ok(()) => {
                        let _ = out
                            .send(Ok(proto::ResolveServerMessage {
                                payload: Some(
                                    proto::resolve_server_message::Payload::TargetsApplied(
                                        proto::TargetsApplied {
                                            lease_id: req.lease_id,
                                            request_id: req.request_id,
                                        },
                                    ),
                                ),
                            }))
                            .await;
                    }
                    Err(err) => {
                        let _ = out
                            .send(Ok(resolve_error_msg(
                                req.lease_id,
                                Some(req.request_id),
                                "INTERNAL",
                                err.to_string(),
                            )))
                            .await;
                    }
                }
            });
        }
        proto::resolve_worker_message::Payload::Heartbeat(hb) => {
            if let Some(entry) = active.get_mut(&hb.lease_id) {
                entry.deadline = Instant::now() + lease_timeout;
            } else {
                let _ = outbound
                    .send(Ok(resolve_error_msg(
                        hb.lease_id,
                        None,
                        "NOT_FOUND",
                        "unknown or expired lease_id".into(),
                    )))
                    .await;
            }
        }
        proto::resolve_worker_message::Payload::Settle(req) => {
            let lease_id = req.lease_id.clone();
            let Some(entry) = active.remove(&lease_id) else {
                let _ = outbound
                    .send(Ok(resolve_error_msg(
                        lease_id,
                        None,
                        "NOT_FOUND",
                        "unknown or expired lease_id".into(),
                    )))
                    .await;
                return;
            };
            let out = outbound.clone();
            tokio::spawn(async move {
                let Some(lease) = entry.lease.lock().await.take() else {
                    return;
                };
                let (completions, failures) = match parse_resolution_settle(req) {
                    Ok(parsed) => parsed,
                    Err(msg) => {
                        drop(lease);
                        let _ = out
                            .send(Ok(resolve_error_msg(
                                lease_id,
                                None,
                                "INVALID_ARGUMENT",
                                msg,
                            )))
                            .await;
                        return;
                    }
                };
                match lease.settle(&completions, &failures).await {
                    Ok(settled) => {
                        let _ = out
                            .send(Ok(proto::ResolveServerMessage {
                                payload: Some(proto::resolve_server_message::Payload::Settled(
                                    resolution_settle_outcome_to_proto(lease_id, settled),
                                )),
                            }))
                            .await;
                    }
                    Err(err) => {
                        let code = match err {
                            ripple_views::entities::ResolveError::InvalidSettleInput(_) => {
                                "INVALID_ARGUMENT"
                            }
                            _ => "INTERNAL",
                        };
                        let _ = out
                            .send(Ok(resolve_error_msg(lease_id, None, code, err.to_string())))
                            .await;
                    }
                }
            });
        }
    }
}

// ---------------------------------------------------------------------------
// RefreshStream loop
// ---------------------------------------------------------------------------

enum RefreshPullEvent {
    Done {
        request_id: String,
        result: Result<Option<RefreshLease>, DemandTaskCoordinatorError>,
    },
}

fn refresh_error_msg(
    lease_id: String,
    request_id: Option<String>,
    code: &'static str,
    message: String,
) -> proto::RefreshServerMessage {
    proto::RefreshServerMessage {
        payload: Some(proto::refresh_server_message::Payload::Error(
            proto::StreamError {
                lease_id,
                request_id,
                code: code.into(),
                message,
            },
        )),
    }
}

async fn fail_refresh_lease(lease: RefreshLease, reason: &str) {
    let failures: Vec<LeaseFailure<_>> = lease
        .items
        .iter()
        .map(|item| LeaseFailure {
            entity: item.entity.clone(),
            last_error: Some(reason.to_owned()),
        })
        .collect();
    let _ = lease.fail(&failures).await;
}

async fn run_refresh_stream(
    mut inbound: Streaming<proto::RefreshWorkerMessage>,
    outbound: mpsc::Sender<Result<proto::RefreshServerMessage, Status>>,
    coordinator: Arc<dyn DemandTaskCoordinator>,
    caps: RefreshCapabilities,
    config: DemandServerConfig,
    mut drain_rx: watch::Receiver<bool>,
) {
    let lease_timeout = Duration::from_millis(config.lease_timeout_ms);
    let drain_grace = Duration::from_millis(config.drain_grace_ms);
    let (pull_tx, mut pull_rx) = mpsc::unbounded_channel::<RefreshPullEvent>();
    let (pull_cancel_tx, pull_cancel_rx) = watch::channel(false);

    let mut active: HashMap<String, ActiveLease<RefreshLease>> = HashMap::new();
    let mut in_flight_pulls: usize = 0;
    let mut draining = *drain_rx.borrow();
    let mut drain_deadline: Option<Instant> = None;

    if draining {
        let _ = outbound
            .send(Ok(proto::RefreshServerMessage {
                payload: Some(proto::refresh_server_message::Payload::Drain(
                    proto::StreamDrain {
                        reason: "server_shutdown".into(),
                        grace_period_ms: config.drain_grace_ms,
                    },
                )),
            }))
            .await;
        drain_deadline = Some(Instant::now() + drain_grace);
    }

    loop {
        if draining && active.is_empty() {
            break;
        }
        let next_wake = match (draining, drain_deadline, earliest_deadline(&active)) {
            (true, Some(d), _) => Some(d),
            (false, _, w) => w,
            _ => None,
        };

        tokio::select! {
            _ = drain_rx.changed(), if !draining => {
                if *drain_rx.borrow() {
                    draining = true;
                    let _ = pull_cancel_tx.send(true);
                    let _ = outbound.send(Ok(proto::RefreshServerMessage {
                        payload: Some(proto::refresh_server_message::Payload::Drain(proto::StreamDrain {
                            reason: "server_shutdown".into(),
                            grace_period_ms: config.drain_grace_ms,
                        })),
                    })).await;
                    drain_deadline = Some(Instant::now() + drain_grace);
                }
            }

            Some(ev) = pull_rx.recv() => {
                let RefreshPullEvent::Done { request_id, result } = ev;
                in_flight_pulls = in_flight_pulls.saturating_sub(1);
                match result {
                    Ok(Some(lease)) if !draining => {
                        let lease_id = Uuid::new_v4().to_string();
                        let batch = proto::RefreshBatchAssignment {
                            lease_id: lease_id.clone(),
                            project_id: lease.project_id.to_string(),
                            view_id: lease.view_id.to_string(),
                            instance_id: lease.instance_id.to_string(),
                            incarnation: lease.incarnation.to_string(),
                            destination: lease.destination.to_string(),
                            lease_timeout_ms: config.lease_timeout_ms,
                            items: lease.items.iter().map(refresh_item_to_proto).collect(),
                        };
                        active.insert(
                            lease_id,
                            ActiveLease {
                                lease: Arc::new(Mutex::new(Some(lease))),
                                deadline: Instant::now() + lease_timeout,
                            },
                        );
                        let _ = outbound.send(Ok(proto::RefreshServerMessage {
                            payload: Some(proto::refresh_server_message::Payload::Assigned(
                                proto::RefreshAssigned {
                                    request_id,
                                    batch: Some(batch),
                                },
                            )),
                        })).await;
                    }
                    Ok(_) => {
                        let _ = outbound.send(Ok(proto::RefreshServerMessage {
                            payload: Some(proto::refresh_server_message::Payload::Assigned(
                                proto::RefreshAssigned {
                                    request_id,
                                    batch: None,
                                },
                            )),
                        })).await;
                    }
                    Err(err) => {
                        let _ = outbound.send(Ok(refresh_error_msg(
                            String::new(),
                            Some(request_id),
                            "UNAVAILABLE",
                            err.to_string(),
                        ))).await;
                    }
                }
            }

            msg = inbound.next() => {
                match msg {
                    Some(Ok(worker_msg)) => {
                        handle_refresh_worker_msg(
                            worker_msg,
                            draining,
                            &mut active,
                            &mut in_flight_pulls,
                            &coordinator,
                            &caps,
                            config,
                            lease_timeout,
                            &outbound,
                            &pull_tx,
                            &pull_cancel_rx,
                        ).await;
                    }
                    Some(Err(_)) | None => {
                        let _ = pull_cancel_tx.send(true);
                        if !draining {
                            for (_, entry) in active.drain() {
                                if let Some(lease) = entry.lease.lock().await.take() {
                                    fail_refresh_lease(lease, "worker disconnected").await;
                                }
                            }
                        }
                        break;
                    }
                }
            }

            _ = async {
                match next_wake {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                if draining {
                    break;
                }
                let now = Instant::now();
                for lease_id in take_expired_ids(&active, now) {
                    if let Some(entry) = active.remove(&lease_id) {
                        let out = outbound.clone();
                        tokio::spawn(async move {
                            if let Some(lease) = entry.lease.lock().await.take() {
                                fail_refresh_lease(lease, "lease timeout").await;
                            }
                            let _ = out.send(Ok(refresh_error_msg(
                                lease_id,
                                None,
                                "DEADLINE_EXCEEDED",
                                "lease timeout".into(),
                            ))).await;
                        });
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_refresh_worker_msg(
    msg: proto::RefreshWorkerMessage,
    draining: bool,
    active: &mut HashMap<String, ActiveLease<RefreshLease>>,
    in_flight_pulls: &mut usize,
    coordinator: &Arc<dyn DemandTaskCoordinator>,
    caps: &RefreshCapabilities,
    config: DemandServerConfig,
    lease_timeout: Duration,
    outbound: &mpsc::Sender<Result<proto::RefreshServerMessage, Status>>,
    pull_tx: &mpsc::UnboundedSender<RefreshPullEvent>,
    pull_cancel_rx: &watch::Receiver<bool>,
) {
    let Some(payload) = msg.payload else {
        return;
    };
    match payload {
        proto::refresh_worker_message::Payload::Configure(_) => {
            let _ = outbound
                .send(Ok(refresh_error_msg(
                    String::new(),
                    None,
                    "INVALID_ARGUMENT",
                    "Configure already completed for this stream".into(),
                )))
                .await;
        }
        proto::refresh_worker_message::Payload::Pull(pull) => {
            if draining {
                let _ = outbound
                    .send(Ok(proto::RefreshServerMessage {
                        payload: Some(proto::refresh_server_message::Payload::Assigned(
                            proto::RefreshAssigned {
                                request_id: pull.request_id,
                                batch: None,
                            },
                        )),
                    }))
                    .await;
                return;
            }
            if *in_flight_pulls >= config.max_in_flight_pulls_per_stream
                || active.len() + *in_flight_pulls >= config.max_active_leases_per_stream
            {
                let _ = outbound
                    .send(Ok(refresh_error_msg(
                        String::new(),
                        Some(pull.request_id),
                        "RESOURCE_EXHAUSTED",
                        "too many concurrent pulls or active leases".into(),
                    )))
                    .await;
                return;
            }
            *in_flight_pulls += 1;
            let coord = coordinator.clone();
            let caps = caps.clone();
            let tx = pull_tx.clone();
            let mut cancel = pull_cancel_rx.clone();
            let wait = Duration::from_millis(pull.wait_timeout_ms.min(config.max_pull_wait_ms));
            tokio::spawn(async move {
                let result = tokio::select! {
                    _ = cancel.changed() => Ok(None),
                    res = tokio::time::timeout(wait, coord.acquire_refresh(caps)) => match res {
                        Ok(Ok(lease)) => Ok(Some(lease)),
                        Ok(Err(err)) => Err(err),
                        Err(_) => Ok(None),
                    }
                };
                let _ = tx.send(RefreshPullEvent::Done {
                    request_id: pull.request_id,
                    result,
                });
            });
        }
        proto::refresh_worker_message::Payload::Heartbeat(hb) => {
            if let Some(entry) = active.get_mut(&hb.lease_id) {
                entry.deadline = Instant::now() + lease_timeout;
            } else {
                let _ = outbound
                    .send(Ok(refresh_error_msg(
                        hb.lease_id,
                        None,
                        "NOT_FOUND",
                        "unknown or expired lease_id".into(),
                    )))
                    .await;
            }
        }
        proto::refresh_worker_message::Payload::Settle(req) => {
            let lease_id = req.lease_id.clone();
            let Some(entry) = active.remove(&lease_id) else {
                let _ = outbound
                    .send(Ok(refresh_error_msg(
                        lease_id,
                        None,
                        "NOT_FOUND",
                        "unknown or expired lease_id".into(),
                    )))
                    .await;
                return;
            };
            let out = outbound.clone();
            tokio::spawn(async move {
                let Some(lease) = entry.lease.lock().await.take() else {
                    return;
                };
                let (completions, failures) = match parse_refresh_settle(req) {
                    Ok(parsed) => parsed,
                    Err(msg) => {
                        drop(lease);
                        let _ = out
                            .send(Ok(refresh_error_msg(
                                lease_id,
                                None,
                                "INVALID_ARGUMENT",
                                msg,
                            )))
                            .await;
                        return;
                    }
                };
                match lease.settle(&completions, &failures).await {
                    Ok(settled) => {
                        let _ = out
                            .send(Ok(proto::RefreshServerMessage {
                                payload: Some(proto::refresh_server_message::Payload::Settled(
                                    refresh_settle_outcome_to_proto(lease_id, settled),
                                )),
                            }))
                            .await;
                    }
                    Err(err) => {
                        let code = match err {
                            ripple_views::entities::RefreshError::InvalidSettleInput(_) => {
                                "INVALID_ARGUMENT"
                            }
                            _ => "INTERNAL",
                        };
                        let _ = out
                            .send(Ok(refresh_error_msg(lease_id, None, code, err.to_string())))
                            .await;
                    }
                }
            });
        }
    }
}
