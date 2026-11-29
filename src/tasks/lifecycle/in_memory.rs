//! Minimal in-memory `LifecycleTaskCoordinator` for testing view incarnation protocols.

use super::{
    LifecycleCapabilities, LifecycleCoordinatorStats, LifecycleError, LifecycleTask,
    LifecycleTaskCoordinator,
    lease::{LifecycleTaskLease, LifecycleTaskLeaseBackend},
};
use crate::{
    model::{SourceClock, Timestamp},
    tasks::{
        circuit_breaker::{CircuitBreakerConfig, GroupCircuitBreaker},
        retry::RetryPolicy,
    },
};
use async_trait::async_trait;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::{sync::Notify, time::Instant};

/// Configuration for `InMemoryLifecycleTaskCoordinator`.
#[derive(Clone, Copy, Debug, Default)]
pub struct InMemoryLifecycleConfig {
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
}

#[derive(Clone, Debug)]
struct QueuedLifecycleTask {
    seq: u64,
    eligible_at: Timestamp,
    consecutive_failures: u32,
    #[allow(dead_code)]
    last_error: Option<String>,
}

struct LifecycleState {
    next_seq: u64,
    ready: HashMap<LifecycleTask, QueuedLifecycleTask>,
    in_flight: HashSet<LifecycleTask>,
    breakers: GroupCircuitBreaker<(Arc<str>, Arc<str>)>,
    completed_tasks: u64,
    failed_tasks: u64,
    abandoned_tasks: u64,
    shutdown: bool,
}

/// In-memory `LifecycleTaskCoordinator` supporting deduplicated submission,
/// capability filtering, `RetryPolicy` backoff, `GroupCircuitBreaker`, and `Drop` abandonment.
pub struct InMemoryLifecycleTaskCoordinator {
    clock: Arc<dyn SourceClock>,
    config: InMemoryLifecycleConfig,
    state: Arc<Mutex<LifecycleState>>,
    notify: Arc<Notify>,
}

impl InMemoryLifecycleTaskCoordinator {
    pub fn new(clock: Arc<dyn SourceClock>, config: InMemoryLifecycleConfig) -> Self {
        Self {
            clock,
            config,
            state: Arc::new(Mutex::new(LifecycleState {
                next_seq: 0,
                ready: HashMap::new(),
                in_flight: HashSet::new(),
                breakers: GroupCircuitBreaker::new(config.circuit_breaker),
                completed_tasks: 0,
                failed_tasks: 0,
                abandoned_tasks: 0,
                shutdown: false,
            })),
            notify: Arc::new(Notify::new()),
        }
    }
}

fn task_matches_caps(task: &LifecycleTask, caps: &LifecycleCapabilities) -> bool {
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

fn task_group(task: &LifecycleTask) -> (Arc<str>, Arc<str>) {
    (task.project_id().clone(), task.view_id().clone())
}

#[async_trait]
impl LifecycleTaskCoordinator for InMemoryLifecycleTaskCoordinator {
    async fn submit(&self, task: LifecycleTask) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.shutdown {
            return Err(LifecycleError::Shutdown);
        }
        if guard.in_flight.contains(&task) || guard.ready.contains_key(&task) {
            return Ok(());
        }
        let seq = guard.next_seq;
        guard.next_seq += 1;
        let now = self.clock.now();
        guard.ready.insert(
            task,
            QueuedLifecycleTask {
                seq,
                eligible_at: now,
                consecutive_failures: 0,
                last_error: None,
            },
        );
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn acquire(
        &self,
        caps: LifecycleCapabilities,
    ) -> Result<LifecycleTaskLease, LifecycleError> {
        loop {
            let notified = self.notify.notified();
            let wake_deadline = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if guard.shutdown {
                    return Err(LifecycleError::Shutdown);
                }
                let now_src = self.clock.now();
                let now_inst = Instant::now();

                let mut best: Option<(LifecycleTask, QueuedLifecycleTask)> = None;
                let mut earliest_future: Option<Timestamp> = None;

                for (task, meta) in &guard.ready {
                    if !task_matches_caps(task, &caps) {
                        continue;
                    }
                    let group = task_group(task);
                    if guard.breakers.is_open(&group, now_inst) {
                        continue;
                    }
                    if meta.eligible_at <= now_src {
                        let is_better = match &best {
                            None => true,
                            Some((_, best_meta)) => {
                                (meta.eligible_at, meta.seq)
                                    < (best_meta.eligible_at, best_meta.seq)
                            }
                        };
                        if is_better {
                            best = Some((task.clone(), meta.clone()));
                        }
                    } else {
                        earliest_future = Some(
                            earliest_future
                                .map_or(meta.eligible_at, |prev| prev.min(meta.eligible_at)),
                        );
                    }
                }

                if let Some((task, meta)) = best {
                    guard.ready.remove(&task);
                    guard.in_flight.insert(task.clone());
                    let backend = Box::new(InMemoryLifecycleLeaseBackend {
                        task: task.clone(),
                        meta: meta.clone(),
                        clock: self.clock.clone(),
                        retry_policy: self.config.retry_policy,
                        state: self.state.clone(),
                        notify: self.notify.clone(),
                    });
                    return Ok(LifecycleTaskLease::new(
                        task,
                        meta.consecutive_failures,
                        backend,
                    ));
                }

                let mut deadline: Option<Instant> = None;
                if let Some(ts) = earliest_future
                    && let Some(dur) = self.clock.duration_until(ts)
                {
                    deadline = Some(now_inst + dur);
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

    fn notify_clock_advanced(&self) {
        self.notify.notify_waiters();
    }

    async fn stats(&self) -> Result<LifecycleCoordinatorStats, LifecycleError> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(LifecycleCoordinatorStats {
            in_flight_tasks: guard.in_flight.len(),
            completed_tasks: guard.completed_tasks,
            failed_tasks: guard.failed_tasks,
            abandoned_tasks: guard.abandoned_tasks,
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

struct InMemoryLifecycleLeaseBackend {
    task: LifecycleTask,
    meta: QueuedLifecycleTask,
    clock: Arc<dyn SourceClock>,
    retry_policy: RetryPolicy,
    state: Arc<Mutex<LifecycleState>>,
    notify: Arc<Notify>,
}

#[async_trait]
impl LifecycleTaskLeaseBackend for InMemoryLifecycleLeaseBackend {
    async fn complete(self: Box<Self>) -> Result<(), LifecycleError> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.in_flight.remove(&self.task);
        guard.breakers.record_success(&task_group(&self.task));
        guard.completed_tasks += 1;
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    async fn fail(self: Box<Self>, last_error: Option<String>) -> Result<(), LifecycleError> {
        let next_failures = self.meta.consecutive_failures.saturating_add(1);
        let retry_after = self
            .retry_policy
            .next_retry_after(self.clock.as_ref(), next_failures);

        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.in_flight.remove(&self.task);
        guard
            .breakers
            .record_failure(task_group(&self.task), Instant::now());
        guard.failed_tasks += 1;
        if !guard.shutdown {
            guard.ready.insert(
                self.task,
                QueuedLifecycleTask {
                    seq: self.meta.seq,
                    eligible_at: retry_after,
                    consecutive_failures: next_failures,
                    last_error,
                },
            );
        }
        drop(guard);
        self.notify.notify_waiters();
        Ok(())
    }

    fn abandon(self: Box<Self>) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.in_flight.remove(&self.task);
        guard.abandoned_tasks += 1;
        if !guard.shutdown {
            guard.ready.insert(self.task, self.meta);
        }
        drop(guard);
        self.notify.notify_waiters();
    }
}
