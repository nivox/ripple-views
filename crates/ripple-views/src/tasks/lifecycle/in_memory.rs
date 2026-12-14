//! Minimal in-memory `LifecycleTaskCoordinator` for testing view incarnation protocols.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleCoordinatorStats,
    LifecycleError, LifecycleLeaseToken, LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey,
    LifecycleTaskRecord, SubmitPolicy,
    state::{
        AbandonOutcome, FailOutcome, LifecycleBreakerGroup, LifecycleTransition, apply_abandon,
        apply_cancel, apply_claim, apply_complete, apply_fail, apply_heartbeat, apply_reattach,
        apply_submit, count_record_states, duration_to_ms, group_from_key, is_terminal,
        select_next_pending_candidate, token_matches, validate_complete_output, wait_for_wakeup,
    },
};
use crate::{
    model::{WallClock, WallTime},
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
    breakers: GroupCircuitBreaker<LifecycleBreakerGroup>,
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
    terminal_notify: Arc<Notify>,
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
            terminal_notify: Arc::new(Notify::new()),
        }
    }

    fn with_leased_record<F, R>(
        &self,
        token: &LifecycleLeaseToken,
        f: F,
    ) -> Result<R, LifecycleError>
    where
        F: FnOnce(&mut LifecycleState, &mut LifecycleTaskRecord, WallTime) -> R,
    {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut rec = guard
            .records
            .remove(&token.key)
            .ok_or(LifecycleError::LeaseLost)?;
        if !token_matches(&rec, token) {
            guard.records.insert(token.key.clone(), rec);
            return Err(LifecycleError::LeaseLost);
        }
        let now = self.clock.now();
        let result = f(&mut guard, &mut rec, now);
        guard.records.insert(token.key.clone(), rec);
        Ok(result)
    }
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
        let prev = guard.records.get(&key).cloned();
        let run_id = match apply_submit(prev, &task, policy, now) {
            LifecycleTransition::Noop(run_id) => return Ok(run_id),
            LifecycleTransition::Write { next, result } => {
                guard.records.insert(key, next);
                result
            }
        };
        drop(guard);
        self.notify.notify_waiters();
        Ok(run_id)
    }

    async fn cancel(&self, key: &LifecycleTaskKey) -> Result<(), LifecycleError> {
        let mut cancelled_pending_now = false;
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = self.clock.now();
            let prev = guard.records.get(key).cloned();
            if let LifecycleTransition::Write {
                next,
                result: cancelled_pending,
            } = apply_cancel(prev, now)
            {
                guard.records.insert(key.clone(), next);
                if cancelled_pending {
                    guard.cancelled_tasks += 1;
                    cancelled_pending_now = true;
                }
            }
        }
        self.notify.notify_waiters();
        if cancelled_pending_now {
            self.terminal_notify.notify_one();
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
            let wake_deadline = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    return Err(LifecycleError::Shutdown);
                }
                let now_wall = self.clock.now();
                let selection = select_next_pending_candidate(
                    guard.records.iter(),
                    &caps,
                    &guard.breakers,
                    now_wall,
                    Instant::now(),
                );

                if let Some(key) = selection.best_key {
                    let prev = guard.records.remove(&key);
                    let lease_id = Uuid::new_v4().to_string();
                    if let LifecycleTransition::Write {
                        next,
                        result: Some(claim),
                    } = apply_claim(prev, &key, &worker_id, &lease_id, lease_ttl_ms, now_wall)
                    {
                        guard.records.insert(key, next);
                        return Ok(claim);
                    }
                }

                selection.wake_deadline
            };

            wait_for_wakeup(notified, wake_deadline).await;
        }
    }

    async fn reattach(
        &self,
        token: &LifecycleLeaseToken,
    ) -> Result<LifecycleClaim, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        self.with_leased_record(token, |_guard, rec, now| {
            apply_reattach(rec, token, lease_ttl_ms, now)
        })
    }

    async fn heartbeat(
        &self,
        token: &LifecycleLeaseToken,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<HeartbeatOutcome, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        self.with_leased_record(token, |_guard, rec, now| {
            apply_heartbeat(rec, checkpoint.as_ref(), lease_ttl_ms, now)
        })
    }

    async fn complete(
        &self,
        token: &LifecycleLeaseToken,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let completed_run = self.with_leased_record(token, |guard, rec, now| {
            validate_complete_output(token.key.kind, output.as_ref())?;
            let completed = apply_complete(rec, output.as_ref(), now);
            if completed {
                guard.completed_tasks += 1;
            }
            guard.breakers.record_success(&group_from_key(&token.key));
            Ok::<bool, LifecycleError>(completed)
        })??;
        self.notify.notify_waiters();
        if completed_run {
            self.terminal_notify.notify_one();
        }
        Ok(())
    }

    async fn fail(
        &self,
        token: &LifecycleLeaseToken,
        last_error: Option<String>,
        checkpoint: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let retry_policy = self.config.retry_policy;
        let outcome = self.with_leased_record(token, |guard, rec, now| {
            let outcome = apply_fail(
                rec,
                retry_policy,
                last_error.as_deref(),
                checkpoint.as_ref(),
                now,
            );
            match outcome {
                FailOutcome::Cancelled => guard.cancelled_tasks += 1,
                FailOutcome::RetryScheduled | FailOutcome::RerunScheduled => {
                    guard
                        .breakers
                        .record_failure(group_from_key(&token.key), Instant::now());
                    guard.failed_tasks += 1;
                }
            }
            outcome
        })?;
        self.notify.notify_waiters();
        if matches!(outcome, FailOutcome::Cancelled) {
            self.terminal_notify.notify_one();
        }
        Ok(())
    }

    async fn abandon(&self, token: &LifecycleLeaseToken) -> Result<(), LifecycleError> {
        let outcome = self.with_leased_record(token, |guard, rec, now| {
            let outcome = apply_abandon(rec, now);
            match outcome {
                AbandonOutcome::Cancelled => guard.cancelled_tasks += 1,
                AbandonOutcome::Abandoned => guard.abandoned_tasks += 1,
            }
            outcome
        })?;
        self.notify.notify_waiters();
        if matches!(outcome, AbandonOutcome::Cancelled) {
            self.terminal_notify.notify_one();
        }
        Ok(())
    }

    async fn get_task(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<LifecycleTaskRecord>, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.records.get(key).cloned())
    }

    async fn list_tasks(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard.records.values().cloned().collect())
    }

    async fn list_unacked_terminal(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(guard
            .records
            .values()
            .filter(|r| is_terminal(&r.state))
            .cloned()
            .collect())
    }

    async fn ack_terminal(
        &self,
        key: &LifecycleTaskKey,
        run_id: u64,
    ) -> Result<bool, LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let should_remove = guard
            .records
            .get(key)
            .is_some_and(|r| r.run_id == run_id && is_terminal(&r.state));
        if should_remove {
            guard.records.remove(key);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn terminal_notify(&self) -> Arc<Notify> {
        self.terminal_notify.clone()
    }

    fn notify_clock_advanced(&self) {
        self.notify.notify_waiters();
    }

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let counts = count_record_states(guard.records.values());
        Ok(LifecycleCoordinatorStats {
            pending_tasks: counts.pending,
            in_flight_tasks: counts.in_flight,
            unacked_terminal_tasks: counts.unacked_terminal,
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
