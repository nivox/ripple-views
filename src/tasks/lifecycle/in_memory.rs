//! Minimal in-memory `LifecycleTaskCoordinator` for testing view incarnation protocols.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleCoordinatorStats,
    LifecycleError, LifecycleLeaseToken, LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey,
    LifecycleTaskRecord, LifecycleTaskState, SubmitPolicy,
};
use crate::{
    model::{MAX_FAILURE_ERROR_LEN, WallClock, WallTime},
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
use tokio::{sync::Notify, time::Instant};
use uuid::Uuid;

/// Configuration for `InMemoryLifecycleTaskCoordinator`.
#[derive(Clone, Copy, Debug)]
pub struct InMemoryLifecycleConfig {
    pub lease_ttl: Duration,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
}

impl Default for InMemoryLifecycleConfig {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(60),
            retry_policy: RetryPolicy::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
        }
    }
}

struct LifecycleState {
    records: HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
    breakers: GroupCircuitBreaker<(Arc<str>, Arc<str>)>,
    completed_tasks: u64,
    cancelled_tasks: u64,
    failed_tasks: u64,
    abandoned_tasks: u64,
    shutdown: bool,
}

/// In-memory `LifecycleTaskCoordinator` supporting deduplicated submission,
/// capability filtering, `RetryPolicy` backoff, `GroupCircuitBreaker`, and token-based leases.
pub struct InMemoryLifecycleTaskCoordinator {
    clock: Arc<dyn WallClock>,
    config: InMemoryLifecycleConfig,
    state: Arc<Mutex<LifecycleState>>,
    notify: Arc<Notify>,
}

impl InMemoryLifecycleTaskCoordinator {
    pub fn new(clock: Arc<dyn WallClock>, config: InMemoryLifecycleConfig) -> Self {
        Self {
            clock,
            config,
            state: Arc::new(Mutex::new(LifecycleState {
                records: HashMap::new(),
                breakers: GroupCircuitBreaker::new(config.circuit_breaker),
                completed_tasks: 0,
                cancelled_tasks: 0,
                failed_tasks: 0,
                abandoned_tasks: 0,
                shutdown: false,
            })),
            notify: Arc::new(Notify::new()),
        }
    }
}

fn duration_to_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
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

fn group_from_key(key: &LifecycleTaskKey) -> (Arc<str>, Arc<str>) {
    (key.project_id.clone(), key.view_id.clone())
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

#[async_trait]
impl LifecycleTaskCoordinator for InMemoryLifecycleTaskCoordinator {
    async fn submit(
        &self,
        task: LifecycleTask,
        policy: SubmitPolicy,
    ) -> Result<u64, LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.shutdown {
            return Err(LifecycleError::Shutdown);
        }
        let key = task.key();
        let now = self.clock.now();
        let run_id = match guard.records.get_mut(&key) {
            None => {
                guard.records.insert(
                    key,
                    LifecycleTaskRecord {
                        task,
                        state: LifecycleTaskState::Pending { eligible_at: now },
                        run_id: 1,
                        attempt: 0,
                        created_at: now,
                        updated_at: now,
                        consecutive_failures: 0,
                        last_error: None,
                        checkpoint: None,
                    },
                );
                1
            }
            Some(rec) => match &mut rec.state {
                LifecycleTaskState::Pending { eligible_at } => match policy {
                    SubmitPolicy::Idempotent => return Ok(rec.run_id),
                    SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                        rec.task = task;
                        *eligible_at = now;
                        rec.updated_at = now;
                        rec.consecutive_failures = 0;
                        rec.last_error = None;
                        rec.checkpoint = None;
                        rec.run_id
                    }
                },
                LifecycleTaskState::Running {
                    cancel_requested,
                    rerun_requested,
                    ..
                } => match policy {
                    SubmitPolicy::Idempotent => return Ok(rec.run_id),
                    SubmitPolicy::Supersede => {
                        *cancel_requested = true;
                        *rerun_requested = true;
                        rec.task = task;
                        rec.updated_at = now;
                        rec.run_id
                    }
                    SubmitPolicy::Repeat => {
                        *rerun_requested = true;
                        rec.task = task;
                        rec.updated_at = now;
                        rec.run_id
                    }
                },
                LifecycleTaskState::Completed { .. } => match policy {
                    SubmitPolicy::Idempotent => return Ok(rec.run_id),
                    SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                        rec.run_id += 1;
                        rec.task = task;
                        rec.state = LifecycleTaskState::Pending { eligible_at: now };
                        rec.updated_at = now;
                        rec.consecutive_failures = 0;
                        rec.last_error = None;
                        rec.checkpoint = None;
                        rec.run_id
                    }
                },
                LifecycleTaskState::Cancelled { .. } => {
                    rec.run_id += 1;
                    rec.task = task;
                    rec.state = LifecycleTaskState::Pending { eligible_at: now };
                    rec.updated_at = now;
                    rec.consecutive_failures = 0;
                    rec.last_error = None;
                    rec.checkpoint = None;
                    rec.run_id
                }
            },
        };
        drop(guard);
        self.notify.notify_waiters();
        Ok(run_id)
    }

    async fn cancel(&self, key: &LifecycleTaskKey) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = self.clock.now();
        let mut cancelled_pending = false;
        if let Some(rec) = guard.records.get_mut(key) {
            match &mut rec.state {
                LifecycleTaskState::Pending { .. } => {
                    rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
                    rec.updated_at = now;
                    cancelled_pending = true;
                }
                LifecycleTaskState::Running {
                    cancel_requested,
                    rerun_requested,
                    ..
                } => {
                    *cancel_requested = true;
                    *rerun_requested = false;
                    rec.updated_at = now;
                }
                LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. } => {}
            }
        }
        if cancelled_pending {
            guard.cancelled_tasks += 1;
        }
        drop(guard);
        self.notify.notify_waiters();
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
            let wake_deadline = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    return Err(LifecycleError::Shutdown);
                }
                let now_wall = self.clock.now();
                let now_inst = Instant::now();

                let mut best: Option<(WallTime, WallTime, LifecycleTaskKey)> = None;
                let mut earliest_future: Option<WallTime> = None;

                for (key, rec) in &guard.records {
                    let LifecycleTaskState::Pending { eligible_at } = rec.state else {
                        continue;
                    };
                    if !task_matches_caps(&rec.task, &caps) {
                        continue;
                    }
                    let group = group_from_key(key);
                    if guard.breakers.is_open(&group, now_inst) {
                        continue;
                    }
                    if eligible_at <= now_wall {
                        let rank = (eligible_at, rec.created_at);
                        let is_better = match &best {
                            None => true,
                            Some((b_elig, b_created, b_key)) => {
                                (rank, key) < ((*b_elig, *b_created), b_key)
                            }
                        };
                        if is_better {
                            best = Some((eligible_at, rec.created_at, key.clone()));
                        }
                    } else {
                        earliest_future = Some(
                            earliest_future
                                .map_or(eligible_at, |prev| WallTime(prev.0.min(eligible_at.0))),
                        );
                    }
                }

                if let Some((_, _, key)) = best {
                    let rec = guard.records.get_mut(&key).expect("best key exists");
                    rec.attempt += 1;
                    let lease_id = Uuid::new_v4().to_string();
                    let lease_expires_at = WallTime(now_wall.0.saturating_add(lease_ttl_ms));
                    rec.state = LifecycleTaskState::Running {
                        worker_id: worker_id.clone(),
                        lease_id: lease_id.clone(),
                        assigned_at: now_wall,
                        last_heartbeat_at: now_wall,
                        lease_expires_at,
                        cancel_requested: false,
                        rerun_requested: false,
                    };
                    rec.updated_at = now_wall;
                    return Ok(LifecycleClaim {
                        token: LifecycleLeaseToken {
                            key,
                            worker_id,
                            run_id: rec.run_id,
                            attempt: rec.attempt,
                            lease_id,
                        },
                        task: rec.task.clone(),
                        lease_expires_at,
                        consecutive_failures: rec.consecutive_failures,
                        checkpoint: rec.checkpoint.clone(),
                    });
                }

                let mut deadline: Option<Instant> = None;
                if let Some(ts) = earliest_future {
                    let wait_ms = ts.0.saturating_sub(now_wall.0);
                    deadline = Some(now_inst + Duration::from_millis(wait_ms));
                }
                if let Some(rec) = guard.breakers.next_recovery(now_inst) {
                    deadline = Some(deadline.map_or(rec, |prev| prev.min(rec)));
                }
                deadline
            };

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
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rec = guard
            .records
            .get_mut(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(rec, token) {
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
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
        Ok(LifecycleClaim {
            token: token.clone(),
            task: rec.task.clone(),
            lease_expires_at,
            consecutive_failures: rec.consecutive_failures,
            checkpoint: rec.checkpoint.clone(),
        })
    }

    async fn heartbeat(
        &self,
        token: &LifecycleLeaseToken,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatOutcome, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rec = guard
            .records
            .get_mut(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(rec, token) {
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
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
        if let Some(cp) = checkpoint {
            rec.checkpoint = Some(cp);
        }
        rec.updated_at = now;
        Ok(if cancel_requested {
            HeartbeatOutcome::CancelRequested { lease_expires_at }
        } else {
            HeartbeatOutcome::Renewed { lease_expires_at }
        })
    }

    async fn complete(
        &self,
        token: &LifecycleLeaseToken,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rec = guard
            .records
            .get_mut(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(rec, token) {
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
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
                output,
            };
            rec.updated_at = now;
            guard.completed_tasks += 1;
        }
        guard.breakers.record_success(&group_from_key(&token.key));
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn fail(
        &self,
        token: &LifecycleLeaseToken,
        last_error: Option<String>,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rec = guard
            .records
            .get_mut(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(rec, token) {
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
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
            let backoff_ms =
                duration_to_ms(self.config.retry_policy.compute_backoff(next_failures));
            let eligible_at = WallTime(now.0.saturating_add(backoff_ms.max(1)));
            rec.state = LifecycleTaskState::Pending { eligible_at };
            rec.updated_at = now;
            rec.consecutive_failures = next_failures;
            rec.last_error = last_error.map(truncate_error);
            if let Some(cp) = checkpoint {
                rec.checkpoint = Some(cp);
            }
        }
        guard
            .breakers
            .record_failure(group_from_key(&token.key), Instant::now());
        guard.failed_tasks += 1;
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn abandon(&self, token: &LifecycleLeaseToken) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let rec = guard
            .records
            .get_mut(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(rec, token) {
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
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
            guard.abandoned_tasks += 1;
        } else if cancel_requested {
            rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
            rec.updated_at = now;
            guard.cancelled_tasks += 1;
        } else {
            rec.state = LifecycleTaskState::Pending { eligible_at: now };
            rec.updated_at = now;
            guard.abandoned_tasks += 1;
        }
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn get_task(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<LifecycleTaskRecord>, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.records.get(key).cloned())
    }

    async fn list_unacked_terminal(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .records
            .values()
            .filter(|r| {
                matches!(
                    r.state,
                    LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
                )
            })
            .cloned()
            .collect())
    }

    async fn ack_terminal(
        &self,
        key: &LifecycleTaskKey,
        run_id: u64,
    ) -> Result<bool, LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let should_remove = guard.records.get(key).is_some_and(|r| {
            r.run_id == run_id
                && matches!(
                    r.state,
                    LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
                )
        });
        if should_remove {
            guard.records.remove(key);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn notify_clock_advanced(&self) {
        self.notify.notify_waiters();
    }

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending_tasks = 0;
        let mut in_flight_tasks = 0;
        let mut unacked_terminal_tasks = 0;
        for rec in guard.records.values() {
            match rec.state {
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
            expired_leases: 0,
        })
    }

    async fn shutdown(&self) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.shutdown = true;
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }
}
