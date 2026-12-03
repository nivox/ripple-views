//! Durable `LifecycleTaskCoordinator` backed by `LifecycleTaskStore` with restart survival,
//! worker reattachment grace windows, lease reaping, checkpointing, and ack-based terminal outbox.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleCoordinatorStats,
    LifecycleError, LifecycleLeaseToken, LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey,
    LifecycleTaskRecord, LifecycleTaskState, SubmitPolicy,
};
use crate::{
    model::{MAX_FAILURE_ERROR_LEN, WallClock, WallTime},
    store::{ConditionalWrite, LifecycleTaskStore, StoreError, WriteOutcome},
    tasks::{
        circuit_breaker::{CircuitBreakerConfig, GroupCircuitBreaker},
        retry::RetryPolicy,
    },
};
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
    time::Instant,
};
use uuid::Uuid;

/// Configuration for `DurableLifecycleTaskCoordinator`.
#[derive(Clone, Copy, Debug)]
pub struct DurableLifecycleConfig {
    pub lease_ttl: Duration,
    pub reattach_grace: Duration,
    pub max_checkpoint_bytes: usize,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
    pub max_cas_retries: usize,
}

impl Default for DurableLifecycleConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(60),
            reattach_grace: Duration::from_secs(30),
            max_checkpoint_bytes: 64 * 1024,
            retry_policy: RetryPolicy::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            max_cas_retries: 16,
        }
    }
}

#[derive(Clone, Debug)]
struct TrackedRecord {
    record: LifecycleTaskRecord,
    /// In-memory effective lease expiry (extends `lease_expires_at` by `reattach_grace` on startup).
    effective_expiry: Option<WallTime>,
}

struct CoordinatorState {
    records: HashMap<LifecycleTaskKey, TrackedRecord>,
    breakers: GroupCircuitBreaker<(Arc<str>, Arc<str>)>,
    completed_tasks: u64,
    cancelled_tasks: u64,
    failed_tasks: u64,
    abandoned_tasks: u64,
    expired_leases: u64,
    shutdown: bool,
}

/// Durable, restart-surviving `LifecycleTaskCoordinator`.
pub struct DurableLifecycleTaskCoordinator {
    store: Arc<dyn LifecycleTaskStore>,
    clock: Arc<dyn WallClock>,
    config: DurableLifecycleConfig,
    state: Arc<Mutex<CoordinatorState>>,
    notify: Arc<Notify>,
    reaper_shutdown_tx: watch::Sender<bool>,
    reaper_join: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl DurableLifecycleTaskCoordinator {
    /// Load all persisted lifecycle tasks, apply `reattach_grace` to `Running` tasks,
    /// and start the background lease-reaper loop.
    pub async fn start(
        store: Arc<dyn LifecycleTaskStore>,
        clock: Arc<dyn WallClock>,
        config: DurableLifecycleConfig,
    ) -> Result<Arc<Self>, LifecycleError> {
        let all = store.list_all().await?;
        let startup_now = clock.now();
        let grace_ms = duration_to_ms(config.reattach_grace);
        let grace_deadline = WallTime(startup_now.0.saturating_add(grace_ms));

        let mut records = HashMap::with_capacity(all.len());
        for versioned in all {
            let record = versioned.state;
            let key = record.task.key();
            let effective_expiry = match &record.state {
                LifecycleTaskState::Running {
                    lease_expires_at, ..
                } => Some(WallTime(lease_expires_at.0.max(grace_deadline.0))),
                _ => None,
            };
            records.insert(
                key,
                TrackedRecord {
                    record,
                    effective_expiry,
                },
            );
        }

        let state = Arc::new(Mutex::new(CoordinatorState {
            records,
            breakers: GroupCircuitBreaker::new(config.circuit_breaker),
            completed_tasks: 0,
            cancelled_tasks: 0,
            failed_tasks: 0,
            abandoned_tasks: 0,
            expired_leases: 0,
            shutdown: false,
        }));
        let notify = Arc::new(Notify::new());
        let (reaper_shutdown_tx, reaper_shutdown_rx) = watch::channel(false);

        let coord = Arc::new(Self {
            store,
            clock,
            config,
            state,
            notify,
            reaper_shutdown_tx,
            reaper_join: tokio::sync::Mutex::new(None),
        });

        let reaper_coord = coord.clone();
        let join = tokio::spawn(async move {
            reaper_loop(reaper_coord, reaper_shutdown_rx).await;
        });
        *coord.reaper_join.lock().await = Some(join);

        Ok(coord)
    }

    fn validate_checkpoint(
        &self,
        checkpoint: &Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        if let Some(cp) = checkpoint {
            let size = serde_json::to_vec(cp)
                .map_err(|e| LifecycleError::new(e.to_string()))?
                .len();
            if size > self.config.max_checkpoint_bytes {
                return Err(LifecycleError::CheckpointTooLarge {
                    size,
                    limit: self.config.max_checkpoint_bytes,
                });
            }
        }
        Ok(())
    }

    async fn cas_update<F, R>(&self, key: &LifecycleTaskKey, mut f: F) -> Result<R, LifecycleError>
    where
        F: FnMut(Option<LifecycleTaskRecord>, WallTime) -> Result<CasDecision<R>, LifecycleError>,
    {
        for _ in 0..=self.config.max_cas_retries {
            let existing = self.store.read(key).await?;
            let (expected, prev_state) = match existing {
                Some(v) => (Some(v.revision), Some(v.state)),
                None => (None, None),
            };
            let now = self.clock.now();
            match f(prev_state, now)? {
                CasDecision::Noop(res) => return Ok(res),
                CasDecision::Write { next, result } => {
                    let req = ConditionalWrite::Put {
                        expected,
                        state: next.clone(),
                    };
                    match self.store.write(&req).await? {
                        WriteOutcome::Success(_) => {
                            self.sync_mirror_put(key, next, false);
                            self.notify.notify_waiters();
                            return Ok(result);
                        }
                        WriteOutcome::Conflict => continue,
                    }
                }
                CasDecision::Delete { result } => {
                    let Some(expected_rev) = expected else {
                        return Ok(result);
                    };
                    let req = ConditionalWrite::Delete {
                        entity: key.clone(),
                        expected: expected_rev,
                    };
                    match self.store.write(&req).await? {
                        WriteOutcome::Success(_) => {
                            self.sync_mirror_delete(key);
                            self.notify.notify_waiters();
                            return Ok(result);
                        }
                        WriteOutcome::Conflict => continue,
                    }
                }
            }
        }
        Err(LifecycleError::Store(StoreError::new(
            "exceeded max CAS retries on lifecycle task",
        )))
    }

    fn sync_mirror_put(
        &self,
        key: &LifecycleTaskKey,
        record: LifecycleTaskRecord,
        preserve_grace: bool,
    ) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let effective_expiry = match &record.state {
            LifecycleTaskState::Running {
                lease_expires_at, ..
            } => {
                if preserve_grace {
                    guard
                        .records
                        .get(key)
                        .and_then(|t| t.effective_expiry)
                        .map(|prev| WallTime(prev.0.max(lease_expires_at.0)))
                        .or(Some(*lease_expires_at))
                } else {
                    Some(*lease_expires_at)
                }
            }
            _ => None,
        };
        guard.records.insert(
            key.clone(),
            TrackedRecord {
                record,
                effective_expiry,
            },
        );
    }

    fn sync_mirror_delete(&self, key: &LifecycleTaskKey) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.records.remove(key);
    }

    async fn expire_overdue_leases(&self) {
        let now = self.clock.now();
        let overdue: Vec<LifecycleTaskKey> = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.shutdown {
                return;
            }
            guard
                .records
                .iter()
                .filter_map(|(key, tracked)| {
                    if matches!(tracked.record.state, LifecycleTaskState::Running { .. })
                        && tracked.effective_expiry.is_some_and(|exp| exp <= now)
                    {
                        Some(key.clone())
                    } else {
                        None
                    }
                })
                .collect()
        };

        for key in overdue {
            let retry_policy = self.config.retry_policy;
            let res = self
                .cas_update(&key, |prev, now| {
                    let Some(mut rec) = prev else {
                        return Ok(CasDecision::Noop(false));
                    };
                    let LifecycleTaskState::Running {
                        rerun_requested, ..
                    } = &rec.state
                    else {
                        return Ok(CasDecision::Noop(false));
                    };
                    if *rerun_requested {
                        rec.run_id += 1;
                        rec.state = LifecycleTaskState::Pending { eligible_at: now };
                        rec.updated_at = now;
                        rec.consecutive_failures = 0;
                        rec.last_error = None;
                        rec.checkpoint = None;
                    } else {
                        let next_failures = rec.consecutive_failures.saturating_add(1);
                        let backoff_ms =
                            duration_to_ms(retry_policy.compute_backoff(next_failures));
                        let eligible_at = WallTime(now.0.saturating_add(backoff_ms.max(1)));
                        rec.state = LifecycleTaskState::Pending { eligible_at };
                        rec.updated_at = now;
                        rec.consecutive_failures = next_failures;
                        if rec.last_error.is_none() {
                            rec.last_error = Some("lease expired".to_string());
                        }
                    }
                    Ok(CasDecision::Write {
                        next: rec,
                        result: true,
                    })
                })
                .await;

            if matches!(res, Ok(true)) {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.expired_leases += 1;
                guard
                    .breakers
                    .record_failure(group_from_key(&key), Instant::now());
            }
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum CasDecision<R> {
    Noop(R),
    Write {
        next: LifecycleTaskRecord,
        result: R,
    },
    Delete {
        result: R,
    },
}

fn duration_to_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn group_from_key(key: &LifecycleTaskKey) -> (Arc<str>, Arc<str>) {
    (key.project_id.clone(), key.view_id.clone())
}

fn task_matches_caps(task: &LifecycleTask, caps: &LifecycleCapabilities) -> bool {
    if task.is_initialize() && !caps.allow_initialize {
        return false;
    }
    if task.is_backfill() && !caps.allow_backfill {
        return false;
    }
    if task.is_reclaim() && !caps.allow_reclaim {
        return false;
    }
    if let Some(projects) = &caps.project_ids
        && !projects.contains(task.project_id())
    {
        return false;
    }
    if let Some(views) = &caps.view_ids
        && !views.contains(task.view_id())
    {
        return false;
    }
    true
}

fn truncate_error(mut msg: String) -> String {
    if msg.len() > MAX_FAILURE_ERROR_LEN {
        let mut end = MAX_FAILURE_ERROR_LEN;
        while !msg.is_char_boundary(end) {
            end -= 1;
        }
        msg.truncate(end);
    }
    msg
}

fn token_matches(record: &LifecycleTaskRecord, token: &LifecycleLeaseToken) -> bool {
    matches!(
        &record.state,
        LifecycleTaskState::Running { worker_id, lease_id, .. }
            if record.run_id == token.run_id
                && record.attempt == token.attempt
                && worker_id == &token.worker_id
                && lease_id == &token.lease_id
    )
}

async fn reaper_loop(
    coord: Arc<DurableLifecycleTaskCoordinator>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        coord.expire_overdue_leases().await;

        let next_wake = {
            let now = coord.clock.now();
            let guard = coord.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.shutdown {
                break;
            }
            guard
                .records
                .values()
                .filter_map(|t| t.effective_expiry)
                .min()
                .map(|exp| {
                    let wait_ms = exp.0.saturating_sub(now.0).max(1);
                    Instant::now() + Duration::from_millis(wait_ms)
                })
        };

        let notified = coord.notify.notified();
        match next_wake {
            Some(deadline) => {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() { break; }
                    }
                    _ = notified => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            None => {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() { break; }
                    }
                    _ = notified => {}
                }
            }
        }
    }
}

#[async_trait]
impl LifecycleTaskCoordinator for DurableLifecycleTaskCoordinator {
    async fn submit(
        &self,
        task: LifecycleTask,
        policy: SubmitPolicy,
    ) -> Result<u64, LifecycleError> {
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.shutdown {
                return Err(LifecycleError::Shutdown);
            }
        }
        let key = task.key();
        self.cas_update(&key, |prev, now| match prev {
            None => {
                let rec = LifecycleTaskRecord {
                    task: task.clone(),
                    state: LifecycleTaskState::Pending { eligible_at: now },
                    run_id: 1,
                    attempt: 0,
                    created_at: now,
                    updated_at: now,
                    consecutive_failures: 0,
                    last_error: None,
                    checkpoint: None,
                };
                Ok(CasDecision::Write {
                    next: rec,
                    result: 1,
                })
            }
            Some(mut rec) => match &mut rec.state {
                LifecycleTaskState::Pending { eligible_at } => match policy {
                    SubmitPolicy::Idempotent => Ok(CasDecision::Noop(rec.run_id)),
                    SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                        let run_id = rec.run_id;
                        rec.task = task.clone();
                        *eligible_at = now;
                        rec.updated_at = now;
                        rec.consecutive_failures = 0;
                        rec.last_error = None;
                        rec.checkpoint = None;
                        Ok(CasDecision::Write {
                            next: rec,
                            result: run_id,
                        })
                    }
                },
                LifecycleTaskState::Running {
                    cancel_requested,
                    rerun_requested,
                    ..
                } => match policy {
                    SubmitPolicy::Idempotent => Ok(CasDecision::Noop(rec.run_id)),
                    SubmitPolicy::Supersede => {
                        let run_id = rec.run_id;
                        *cancel_requested = true;
                        *rerun_requested = true;
                        rec.task = task.clone();
                        rec.updated_at = now;
                        Ok(CasDecision::Write {
                            next: rec,
                            result: run_id,
                        })
                    }
                    SubmitPolicy::Repeat => {
                        let run_id = rec.run_id;
                        *rerun_requested = true;
                        rec.task = task.clone();
                        rec.updated_at = now;
                        Ok(CasDecision::Write {
                            next: rec,
                            result: run_id,
                        })
                    }
                },
                LifecycleTaskState::Completed { .. } => match policy {
                    SubmitPolicy::Idempotent => Ok(CasDecision::Noop(rec.run_id)),
                    SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                        let next_run = rec.run_id + 1;
                        rec.task = task.clone();
                        rec.run_id = next_run;
                        rec.state = LifecycleTaskState::Pending { eligible_at: now };
                        rec.updated_at = now;
                        rec.consecutive_failures = 0;
                        rec.last_error = None;
                        rec.checkpoint = None;
                        Ok(CasDecision::Write {
                            next: rec,
                            result: next_run,
                        })
                    }
                },
                LifecycleTaskState::Cancelled { .. } => {
                    let next_run = rec.run_id + 1;
                    rec.task = task.clone();
                    rec.run_id = next_run;
                    rec.state = LifecycleTaskState::Pending { eligible_at: now };
                    rec.updated_at = now;
                    rec.consecutive_failures = 0;
                    rec.last_error = None;
                    rec.checkpoint = None;
                    Ok(CasDecision::Write {
                        next: rec,
                        result: next_run,
                    })
                }
            },
        })
        .await
    }

    async fn cancel(&self, key: &LifecycleTaskKey) -> Result<(), LifecycleError> {
        let mut cancelled_pending = false;
        self.cas_update(key, |prev, now| {
            let Some(mut rec) = prev else {
                return Ok(CasDecision::Noop(()));
            };
            match &mut rec.state {
                LifecycleTaskState::Pending { .. } => {
                    rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
                    rec.updated_at = now;
                    cancelled_pending = true;
                    Ok(CasDecision::Write {
                        next: rec,
                        result: (),
                    })
                }
                LifecycleTaskState::Running {
                    cancel_requested,
                    rerun_requested,
                    ..
                } => {
                    *cancel_requested = true;
                    *rerun_requested = false;
                    rec.updated_at = now;
                    Ok(CasDecision::Write {
                        next: rec,
                        result: (),
                    })
                }
                LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. } => {
                    Ok(CasDecision::Noop(()))
                }
            }
        })
        .await?;

        if cancelled_pending {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.cancelled_tasks += 1;
        }
        Ok(())
    }

    async fn acquire(
        &self,
        worker_id: Arc<str>,
        caps: LifecycleCapabilities,
    ) -> Result<LifecycleClaim, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        loop {
            let notified = self.notify.notified();
            let (candidate_key, wake_deadline) = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    return Err(LifecycleError::Shutdown);
                }
                let now_wall = self.clock.now();
                let now_inst = Instant::now();

                let mut best: Option<(WallTime, WallTime, LifecycleTaskKey)> = None;
                let mut earliest_future: Option<WallTime> = None;

                for (key, tracked) in &guard.records {
                    let LifecycleTaskState::Pending { eligible_at } = tracked.record.state else {
                        continue;
                    };
                    if !task_matches_caps(&tracked.record.task, &caps) {
                        continue;
                    }
                    let group = group_from_key(key);
                    if guard.breakers.is_open(&group, now_inst) {
                        continue;
                    }
                    if eligible_at <= now_wall {
                        let rank = (eligible_at, tracked.record.created_at);
                        let is_better = match &best {
                            None => true,
                            Some((b_elig, b_created, b_key)) => {
                                (rank, key) < ((*b_elig, *b_created), b_key)
                            }
                        };
                        if is_better {
                            best = Some((eligible_at, tracked.record.created_at, key.clone()));
                        }
                    } else {
                        earliest_future = Some(
                            earliest_future
                                .map_or(eligible_at, |prev| WallTime(prev.0.min(eligible_at.0))),
                        );
                    }
                }

                let mut deadline: Option<Instant> = None;
                if let Some(ts) = earliest_future {
                    let wait_ms = ts.0.saturating_sub(now_wall.0);
                    deadline = Some(now_inst + Duration::from_millis(wait_ms));
                }
                if let Some(rec) = guard.breakers.next_recovery(now_inst) {
                    deadline = Some(deadline.map_or(rec, |prev| prev.min(rec)));
                }
                (best.map(|(_, _, k)| k), deadline)
            };

            if let Some(key) = candidate_key {
                let w_id = worker_id.clone();
                let lease_id = Uuid::new_v4().to_string();
                let claimed = self
                    .cas_update(&key, |prev, now| {
                        let Some(mut rec) = prev else {
                            return Ok(CasDecision::Noop(None));
                        };
                        let LifecycleTaskState::Pending { eligible_at } = rec.state else {
                            return Ok(CasDecision::Noop(None));
                        };
                        if eligible_at > now {
                            return Ok(CasDecision::Noop(None));
                        }
                        rec.attempt += 1;
                        let lease_expires_at = WallTime(now.0.saturating_add(lease_ttl_ms));
                        rec.state = LifecycleTaskState::Running {
                            worker_id: w_id.clone(),
                            lease_id: lease_id.clone(),
                            assigned_at: now,
                            last_heartbeat_at: now,
                            lease_expires_at,
                            cancel_requested: false,
                            rerun_requested: false,
                        };
                        rec.updated_at = now;
                        let claim = LifecycleClaim {
                            token: LifecycleLeaseToken {
                                key: key.clone(),
                                worker_id: w_id.clone(),
                                run_id: rec.run_id,
                                attempt: rec.attempt,
                                lease_id: lease_id.clone(),
                            },
                            task: rec.task.clone(),
                            lease_expires_at,
                            consecutive_failures: rec.consecutive_failures,
                            checkpoint: rec.checkpoint.clone(),
                        };
                        Ok(CasDecision::Write {
                            next: rec,
                            result: Some(claim),
                        })
                    })
                    .await?;

                if let Some(claim) = claimed {
                    return Ok(claim);
                }
                continue;
            }

            match wake_deadline {
                Some(deadline) => {
                    tokio::select! {
                        _ = notified => {}
                        _ = tokio::time::sleep_until(deadline) => {}
                    }
                }
                None => {
                    notified.await;
                }
            }
        }
    }

    async fn reattach(
        &self,
        token: &LifecycleLeaseToken,
    ) -> Result<LifecycleClaim, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let lease_expires_at = WallTime(now.0.saturating_add(lease_ttl_ms));
            if let LifecycleTaskState::Running {
                last_heartbeat_at,
                lease_expires_at: exp,
                ..
            } = &mut rec.state
            {
                *last_heartbeat_at = now;
                *exp = lease_expires_at;
            }
            rec.updated_at = now;
            let claim = LifecycleClaim {
                token: token.clone(),
                task: rec.task.clone(),
                lease_expires_at,
                consecutive_failures: rec.consecutive_failures,
                checkpoint: rec.checkpoint.clone(),
            };
            Ok(CasDecision::Write {
                next: rec,
                result: claim,
            })
        })
        .await
    }

    async fn heartbeat(
        &self,
        token: &LifecycleLeaseToken,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatOutcome, LifecycleError> {
        self.validate_checkpoint(&checkpoint)?;
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let lease_expires_at = WallTime(now.0.saturating_add(lease_ttl_ms));
            let cancel_requested = if let LifecycleTaskState::Running {
                last_heartbeat_at,
                lease_expires_at: exp,
                cancel_requested,
                ..
            } = &mut rec.state
            {
                *last_heartbeat_at = now;
                *exp = lease_expires_at;
                *cancel_requested
            } else {
                false
            };
            if let Some(cp) = &checkpoint {
                rec.checkpoint = Some(cp.clone());
            }
            rec.updated_at = now;
            let outcome = if cancel_requested {
                HeartbeatOutcome::CancelRequested { lease_expires_at }
            } else {
                HeartbeatOutcome::Renewed { lease_expires_at }
            };
            Ok(CasDecision::Write {
                next: rec,
                result: outcome,
            })
        })
        .await
    }

    async fn complete(
        &self,
        token: &LifecycleLeaseToken,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let mut completed_run = false;
        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let rerun_requested = matches!(
                rec.state,
                LifecycleTaskState::Running {
                    rerun_requested: true,
                    ..
                }
            );
            if rerun_requested {
                rec.run_id += 1;
                rec.state = LifecycleTaskState::Pending { eligible_at: now };
                rec.updated_at = now;
                rec.consecutive_failures = 0;
                rec.last_error = None;
                rec.checkpoint = None;
            } else {
                rec.state = LifecycleTaskState::Completed {
                    completed_at: now,
                    output: output.clone(),
                };
                rec.updated_at = now;
                completed_run = true;
            }
            Ok(CasDecision::Write {
                next: rec,
                result: (),
            })
        })
        .await?;

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.breakers.record_success(&group_from_key(&token.key));
        if completed_run {
            guard.completed_tasks += 1;
        }
        Ok(())
    }

    async fn fail(
        &self,
        token: &LifecycleLeaseToken,
        last_error: Option<String>,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        self.validate_checkpoint(&checkpoint)?;
        let retry_policy = self.config.retry_policy;
        let truncated_err = last_error.map(truncate_error);

        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let rerun_requested = matches!(
                rec.state,
                LifecycleTaskState::Running {
                    rerun_requested: true,
                    ..
                }
            );
            if rerun_requested {
                rec.run_id += 1;
                rec.state = LifecycleTaskState::Pending { eligible_at: now };
                rec.updated_at = now;
                rec.consecutive_failures = 0;
                rec.last_error = None;
                rec.checkpoint = None;
            } else {
                let next_failures = rec.consecutive_failures.saturating_add(1);
                let backoff_ms = duration_to_ms(retry_policy.compute_backoff(next_failures));
                let eligible_at = WallTime(now.0.saturating_add(backoff_ms.max(1)));
                rec.state = LifecycleTaskState::Pending { eligible_at };
                rec.updated_at = now;
                rec.consecutive_failures = next_failures;
                rec.last_error = truncated_err.clone();
                if let Some(cp) = &checkpoint {
                    rec.checkpoint = Some(cp.clone());
                }
            }
            Ok(CasDecision::Write {
                next: rec,
                result: (),
            })
        })
        .await?;

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .breakers
            .record_failure(group_from_key(&token.key), Instant::now());
        guard.failed_tasks += 1;
        Ok(())
    }

    async fn abandon(&self, token: &LifecycleLeaseToken) -> Result<(), LifecycleError> {
        let mut was_cancelled = false;
        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let (cancel_requested, rerun_requested) = match rec.state {
                LifecycleTaskState::Running {
                    cancel_requested,
                    rerun_requested,
                    ..
                } => (cancel_requested, rerun_requested),
                _ => (false, false),
            };
            if rerun_requested {
                rec.run_id += 1;
                rec.state = LifecycleTaskState::Pending { eligible_at: now };
                rec.updated_at = now;
                rec.consecutive_failures = 0;
                rec.last_error = None;
                rec.checkpoint = None;
            } else if cancel_requested {
                rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
                rec.updated_at = now;
                was_cancelled = true;
            } else {
                rec.state = LifecycleTaskState::Pending { eligible_at: now };
                rec.updated_at = now;
            }
            Ok(CasDecision::Write {
                next: rec,
                result: (),
            })
        })
        .await?;

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if was_cancelled {
            guard.cancelled_tasks += 1;
        } else {
            guard.abandoned_tasks += 1;
        }
        Ok(())
    }

    async fn get_task(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<LifecycleTaskRecord>, LifecycleError> {
        Ok(self.store.read(key).await?.map(|v| v.state))
    }

    async fn list_unacked_terminal(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let all = self.store.list_all().await?;
        Ok(all
            .into_iter()
            .map(|v| v.state)
            .filter(|r| {
                matches!(
                    r.state,
                    LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
                )
            })
            .collect())
    }

    async fn ack_terminal(
        &self,
        key: &LifecycleTaskKey,
        run_id: u64,
    ) -> Result<bool, LifecycleError> {
        self.cas_update(key, |prev, _now| {
            let Some(rec) = prev else {
                return Ok(CasDecision::Noop(false));
            };
            let is_terminal = matches!(
                rec.state,
                LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
            );
            if is_terminal && rec.run_id == run_id {
                Ok(CasDecision::Delete { result: true })
            } else {
                Ok(CasDecision::Noop(false))
            }
        })
        .await
    }

    fn notify_clock_advanced(&self) {
        self.notify.notify_waiters();
    }

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending_tasks = 0;
        let mut in_flight_tasks = 0;
        let mut unacked_terminal_tasks = 0;
        for tracked in guard.records.values() {
            match tracked.record.state {
                LifecycleTaskState::Pending { .. } => pending_tasks += 1,
                LifecycleTaskState::Running { .. } => in_flight_tasks += 1,
                LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. } => {
                    unacked_terminal_tasks += 1
                }
            }
        }
        Ok(LifecycleCoordinatorStats {
            pending_tasks,
            in_flight_tasks,
            unacked_terminal_tasks,
            completed_tasks: guard.completed_tasks,
            cancelled_tasks: guard.cancelled_tasks,
            failed_tasks: guard.failed_tasks,
            abandoned_tasks: guard.abandoned_tasks,
            expired_leases: guard.expired_leases,
        })
    }

    async fn shutdown(&self) -> Result<(), LifecycleError> {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.shutdown = true;
        }
        let _ = self.reaper_shutdown_tx.send(true);
        self.notify.notify_waiters();
        if let Some(join) = self.reaper_join.lock().await.take() {
            let _ = join.await;
        }
        Ok(())
    }
}
