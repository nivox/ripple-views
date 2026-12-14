//! Durable `LifecycleTaskCoordinator` backed by `LifecycleTaskStore` with restart survival,
//! worker reattachment grace windows, lease reaping, checkpointing, and ack-based terminal outbox.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleCoordinatorStats,
    LifecycleError, LifecycleLeaseToken, LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey,
    LifecycleTaskRecord, LifecycleTaskState, SubmitPolicy,
    state::{
        AbandonOutcome, ExpiryOutcome, FailOutcome, LifecycleBreakerGroup, LifecycleTransition,
        apply_abandon, apply_cancel, apply_claim, apply_complete, apply_fail, apply_heartbeat,
        apply_lease_expiry, apply_reattach, apply_submit, count_record_states, duration_to_ms,
        group_from_key, is_terminal, select_next_pending_candidate, token_matches,
        validate_complete_output, wait_for_wakeup,
    },
};
use crate::{
    model::{WallClock, WallTime},
    store::{ConditionalWrite, LifecycleTaskStore, StoreError, StoreRevision, WriteOutcome},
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
    /// Highest `StoreRevision` observed per key (including deletes) to fence out-of-order mirror updates.
    last_revisions: HashMap<LifecycleTaskKey, StoreRevision>,
    breakers: GroupCircuitBreaker<LifecycleBreakerGroup>,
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
    terminal_notify: Arc<Notify>,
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
        let mut last_revisions = HashMap::with_capacity(all.len());
        for versioned in all {
            let record = versioned.state;
            let revision = versioned.revision;
            let key = record.task.key();
            let effective_expiry = match &record.state {
                LifecycleTaskState::Running {
                    lease_expires_at, ..
                } => Some(WallTime(lease_expires_at.0.max(grace_deadline.0))),
                _ => None,
            };
            last_revisions.insert(key.clone(), revision.clone());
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
            last_revisions,
            breakers: GroupCircuitBreaker::new(config.circuit_breaker),
            completed_tasks: 0,
            cancelled_tasks: 0,
            failed_tasks: 0,
            abandoned_tasks: 0,
            expired_leases: 0,
            shutdown: false,
        }));
        let notify = Arc::new(Notify::new());
        let terminal_notify = Arc::new(Notify::new());
        let (reaper_shutdown_tx, reaper_shutdown_rx) = watch::channel(false);

        let coord = Arc::new(Self {
            store,
            clock,
            config,
            state,
            notify,
            terminal_notify,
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
                        WriteOutcome::Success(new_rev) => {
                            self.sync_mirror_put(key, next, new_rev, false);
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
                        WriteOutcome::Success(new_rev) => {
                            self.sync_mirror_delete(key, new_rev);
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

    async fn cas_update_leased<F, R>(
        &self,
        token: &LifecycleLeaseToken,
        mut f: F,
    ) -> Result<R, LifecycleError>
    where
        F: FnMut(&mut LifecycleTaskRecord, WallTime) -> R,
    {
        self.cas_update(&token.key, |prev, now| {
            let Some(mut rec) = prev else {
                return Err(LifecycleError::LeaseLost);
            };
            if !token_matches(&rec, token) {
                return Err(LifecycleError::LeaseLost);
            }
            let result = f(&mut rec, now);
            Ok(CasDecision::Write { next: rec, result })
        })
        .await
    }

    fn sync_mirror_put(
        &self,
        key: &LifecycleTaskKey,
        record: LifecycleTaskRecord,
        revision: StoreRevision,
        preserve_grace: bool,
    ) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .last_revisions
            .get(key)
            .is_some_and(|prev| &revision <= prev)
        {
            return;
        }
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
        guard.last_revisions.insert(key.clone(), revision.clone());
        guard.records.insert(
            key.clone(),
            TrackedRecord {
                record,
                effective_expiry,
            },
        );
    }

    fn sync_mirror_delete(&self, key: &LifecycleTaskKey, revision: StoreRevision) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .last_revisions
            .get(key)
            .is_some_and(|prev| &revision <= prev)
        {
            return;
        }
        guard.last_revisions.insert(key.clone(), revision);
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
                        return Ok(CasDecision::Noop(ExpiryOutcome::NotRunning));
                    };
                    let outcome = apply_lease_expiry(&mut rec, retry_policy, now);
                    if matches!(outcome, ExpiryOutcome::NotRunning) {
                        Ok(CasDecision::Noop(outcome))
                    } else {
                        Ok(CasDecision::Write {
                            next: rec,
                            result: outcome,
                        })
                    }
                })
                .await;

            match res {
                Ok(ExpiryOutcome::RetryScheduled | ExpiryOutcome::RerunScheduled) => {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.expired_leases += 1;
                    guard
                        .breakers
                        .record_failure(group_from_key(&key), Instant::now());
                }
                Ok(ExpiryOutcome::Cancelled) => {
                    {
                        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        guard.expired_leases += 1;
                        guard.cancelled_tasks += 1;
                    }
                    self.terminal_notify.notify_one();
                }
                Ok(ExpiryOutcome::NotRunning) | Err(_) => {}
            }
        }
    }
}

/// Decision returned by a CAS mutation closure on `LifecycleTaskStore`.
///
/// Type parameters:
/// - `R`: Return value yielded once the CAS operation commits or short-circuits as a no-op.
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

impl<R> From<LifecycleTransition<R>> for CasDecision<R> {
    fn from(transition: LifecycleTransition<R>) -> Self {
        match transition {
            LifecycleTransition::Noop(result) => Self::Noop(result),
            LifecycleTransition::Write { next, result } => Self::Write { next, result },
        }
    }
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
        self.cas_update(&key, |prev, now| {
            Ok(apply_submit(prev, &task, policy, now).into())
        })
        .await
    }

    async fn cancel(&self, key: &LifecycleTaskKey) -> Result<(), LifecycleError> {
        let cancelled_pending = self
            .cas_update(key, |prev, now| Ok(apply_cancel(prev, now).into()))
            .await?;

        if cancelled_pending {
            {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.cancelled_tasks += 1;
            }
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
            let selection = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    return Err(LifecycleError::Shutdown);
                }
                select_next_pending_candidate(
                    guard.records.iter().map(|(k, t)| (k, &t.record)),
                    &caps,
                    &guard.breakers,
                    self.clock.now(),
                    Instant::now(),
                )
            };

            if let Some(key) = selection.best_key {
                let lease_id = Uuid::new_v4().to_string();
                let claimed = self
                    .cas_update(&key, |prev, now| {
                        Ok(
                            apply_claim(prev, &key, &worker_id, &lease_id, lease_ttl_ms, now)
                                .into(),
                        )
                    })
                    .await?;

                if let Some(claim) = claimed {
                    return Ok(claim);
                }
                continue;
            }

            wait_for_wakeup(notified, selection.wake_deadline).await;
        }
    }

    async fn reattach(
        &self,
        token: &LifecycleLeaseToken,
    ) -> Result<LifecycleClaim, LifecycleError> {
        let lease_ttl_ms = duration_to_ms(self.config.lease_ttl);
        self.cas_update_leased(token, |rec, now| {
            apply_reattach(rec, token, lease_ttl_ms, now)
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
        self.cas_update_leased(token, |rec, now| {
            apply_heartbeat(rec, checkpoint.as_ref(), lease_ttl_ms, now)
        })
        .await
    }

    async fn complete(
        &self,
        token: &LifecycleLeaseToken,
        output: Option<serde_json::Value>,
    ) -> Result<(), LifecycleError> {
        let completed_run = self
            .cas_update(&token.key, |prev, now| {
                let Some(mut rec) = prev else {
                    return Err(LifecycleError::LeaseLost);
                };
                if !token_matches(&rec, token) {
                    return Err(LifecycleError::LeaseLost);
                }
                validate_complete_output(token.key.kind, output.as_ref())?;
                let result = apply_complete(&mut rec, output.as_ref(), now);
                Ok(CasDecision::Write { next: rec, result })
            })
            .await?;

        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.breakers.record_success(&group_from_key(&token.key));
            if completed_run {
                guard.completed_tasks += 1;
            }
        }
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
        self.validate_checkpoint(&checkpoint)?;
        let retry_policy = self.config.retry_policy;
        let outcome = self
            .cas_update_leased(token, |rec, now| {
                apply_fail(
                    rec,
                    retry_policy,
                    last_error.as_deref(),
                    checkpoint.as_ref(),
                    now,
                )
            })
            .await?;

        match outcome {
            FailOutcome::Cancelled => {
                {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.cancelled_tasks += 1;
                }
                self.terminal_notify.notify_one();
            }
            FailOutcome::RetryScheduled | FailOutcome::RerunScheduled => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard
                    .breakers
                    .record_failure(group_from_key(&token.key), Instant::now());
                guard.failed_tasks += 1;
            }
        }
        Ok(())
    }

    async fn abandon(&self, token: &LifecycleLeaseToken) -> Result<(), LifecycleError> {
        let outcome = self.cas_update_leased(token, apply_abandon).await?;

        match outcome {
            AbandonOutcome::Cancelled => {
                {
                    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.cancelled_tasks += 1;
                }
                self.terminal_notify.notify_one();
            }
            AbandonOutcome::Abandoned => {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.abandoned_tasks += 1;
            }
        }
        Ok(())
    }

    async fn get_task(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<LifecycleTaskRecord>, LifecycleError> {
        Ok(self.store.read(key).await?.map(|v| v.state))
    }

    async fn list_tasks(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let all = self.store.list_all().await?;
        Ok(all.into_iter().map(|v| v.state).collect())
    }

    async fn list_unacked_terminal(&self) -> Result<Vec<LifecycleTaskRecord>, LifecycleError> {
        let all = self.store.list_all().await?;
        Ok(all
            .into_iter()
            .map(|v| v.state)
            .filter(|r| is_terminal(&r.state))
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
            if is_terminal(&rec.state) && rec.run_id == run_id {
                Ok(CasDecision::Delete { result: true })
            } else {
                Ok(CasDecision::Noop(false))
            }
        })
        .await
    }

    fn terminal_notify(&self) -> Arc<Notify> {
        self.terminal_notify.clone()
    }

    fn notify_clock_advanced(&self) {
        self.notify.notify_waiters();
    }

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let counts = count_record_states(guard.records.values().map(|t| &t.record));
        Ok(LifecycleCoordinatorStats {
            pending_tasks: counts.pending,
            in_flight_tasks: counts.in_flight,
            unacked_terminal_tasks: counts.unacked_terminal,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::ManualWallClock, sqlite::SqliteEntityStore};

    fn sample_record(run_id: u64, now: WallTime) -> LifecycleTaskRecord {
        LifecycleTaskRecord {
            task: LifecycleTask::InitializeViewIncarnation {
                project_id: "p1".into(),
                view_id: "v1".into(),
                instance_id: "main".into(),
                incarnation: "inc1".into(),
            },
            state: LifecycleTaskState::Pending { eligible_at: now },
            run_id,
            attempt: 0,
            created_at: now,
            updated_at: now,
            consecutive_failures: 0,
            last_error: None,
            checkpoint: None,
        }
    }

    #[tokio::test]
    async fn mirror_fencing_ignores_stale_put_and_delete() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteEntityStore::open(&dir.path().join("lifecycle.sqlite"))
            .await
            .unwrap();
        let store = Arc::new(db.lifecycle_builder().build().await.unwrap());
        let clock = Arc::new(ManualWallClock::new(WallTime(1_000)));
        let coord =
            DurableLifecycleTaskCoordinator::start(store, clock, DurableLifecycleConfig::default())
                .await
                .unwrap();

        let rec1 = sample_record(1, WallTime(1_000));
        let rec2 = sample_record(2, WallTime(2_000));
        let key = rec1.task.key();

        let rev1 = StoreRevision::new(1u64.to_be_bytes());
        let rev2 = rev1.next().unwrap();
        let rev3 = rev2.next().unwrap();

        // Newer put wins; stale or equal put is ignored.
        coord.sync_mirror_put(&key, rec2.clone(), rev2.clone(), false);
        coord.sync_mirror_put(&key, rec1.clone(), rev1.clone(), false);
        coord.sync_mirror_put(&key, rec1.clone(), rev2.clone(), false);
        {
            let guard = coord.state.lock().unwrap();
            let tracked = guard.records.get(&key).unwrap();
            assert_eq!(tracked.record.run_id, 2);
            assert_eq!(guard.last_revisions.get(&key), Some(&rev2));
        }

        // Delete at rev3 removes the record; stale put at rev2 must not resurrect it.
        coord.sync_mirror_delete(&key, rev3.clone());
        coord.sync_mirror_put(&key, rec2.clone(), rev2, false);
        {
            let guard = coord.state.lock().unwrap();
            assert!(!guard.records.contains_key(&key));
            assert_eq!(guard.last_revisions.get(&key), Some(&rev3));
        }

        // Newer put at rev4 succeeds; stale delete at rev3 must not remove it.
        let rev4 = rev3.next().unwrap();
        coord.sync_mirror_put(&key, rec2, rev4.clone(), false);
        coord.sync_mirror_delete(&key, rev3);
        {
            let guard = coord.state.lock().unwrap();
            assert_eq!(guard.last_revisions.get(&key), Some(&rev4));
        }

        coord.shutdown().await.unwrap();
    }
}
