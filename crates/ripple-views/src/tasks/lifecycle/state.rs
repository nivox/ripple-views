//! Shared pure state machine, scheduling, and helper functions for lifecycle coordinators.

use super::{
    HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleError, LifecycleLeaseToken,
    LifecycleTask, LifecycleTaskKey, LifecycleTaskKind, LifecycleTaskRecord, LifecycleTaskState,
    SubmitPolicy,
};
use crate::{
    model::{MAX_FAILURE_ERROR_LEN, WallTime},
    tasks::{circuit_breaker::GroupCircuitBreaker, retry::RetryPolicy},
};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

/// Outcome of a pure lifecycle state transition.
///
/// Type parameters:
/// - `R`: Caller-facing result value yielded by the transition (for example, the assigned `run_id`,
///   whether a pending task was cancelled, or an optional `LifecycleClaim`).
#[allow(clippy::large_enum_variant)]
pub(super) enum LifecycleTransition<R> {
    Noop(R),
    Write {
        next: LifecycleTaskRecord,
        result: R,
    },
}

/// Outcome of abandoning a running lifecycle task lease.
pub(super) enum AbandonOutcome {
    Cancelled,
    Abandoned,
}

/// Outcome of failing a running lifecycle task lease.
pub(super) enum FailOutcome {
    RetryScheduled,
    Cancelled,
    RerunScheduled,
}

/// Outcome of expiring an overdue running lifecycle task lease.
pub(super) enum ExpiryOutcome {
    NotRunning,
    RetryScheduled,
    Cancelled,
    RerunScheduled,
}

/// Circuit breaker group key isolating external tasks from internal cleanup tasks.
pub(super) type LifecycleBreakerGroup = (LifecycleTaskKind, Arc<str>, Option<Arc<str>>);

/// Result of scanning pending lifecycle records for the next eligible task.
pub(super) struct CandidateSelection {
    pub best_key: Option<LifecycleTaskKey>,
    pub wake_deadline: Option<Instant>,
}

/// Counts of lifecycle records partitioned by state.
pub(super) struct RecordStateCounts {
    pub pending: usize,
    pub in_flight: usize,
    pub unacked_terminal: usize,
}

pub(super) fn duration_to_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

pub(super) fn group_from_key(key: &LifecycleTaskKey) -> LifecycleBreakerGroup {
    (key.kind, key.project_id().clone(), key.view_id().cloned())
}

pub(super) fn validate_complete_output(
    kind: LifecycleTaskKind,
    output: Option<&serde_json::Value>,
) -> Result<(), LifecycleError> {
    if kind != LifecycleTaskKind::Initialize {
        return Ok(());
    }
    let valid = output
        .and_then(|v| v.as_object())
        .and_then(|obj| obj.get("destination"))
        .and_then(|v| v.as_str())
        .is_some_and(|s| !s.is_empty());
    if valid {
        Ok(())
    } else {
        Err(LifecycleError::InvalidOutput {
            message: "InitializeViewIncarnation requires output {\"destination\": \"<non-empty string>\"}".to_string(),
        })
    }
}

pub(super) fn is_terminal(state: &LifecycleTaskState) -> bool {
    matches!(
        state,
        LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
    )
}

pub(super) fn token_matches(record: &LifecycleTaskRecord, token: &LifecycleLeaseToken) -> bool {
    matches!(
        &record.state,
        LifecycleTaskState::Running { worker_id, lease_id, .. }
            if record.run_id == token.run_id
                && record.attempt == token.attempt
                && worker_id == &token.worker_id
                && lease_id == &token.lease_id
    )
}

pub(super) fn truncate_error(mut msg: String) -> String {
    if msg.len() > MAX_FAILURE_ERROR_LEN {
        let mut end = MAX_FAILURE_ERROR_LEN;
        while !msg.is_char_boundary(end) {
            end -= 1;
        }
        msg.truncate(end);
    }
    msg
}

pub(super) fn task_matches_caps(task: &LifecycleTask, caps: &LifecycleCapabilities) -> bool {
    match caps {
        LifecycleCapabilities::External {
            project_ids,
            view_ids,
            allow_initialize,
            allow_backfill,
            allow_reclaim,
        } => {
            if task.is_internal() {
                return false;
            }
            if task.is_initialize() && !allow_initialize {
                return false;
            }
            if task.is_backfill() && !allow_backfill {
                return false;
            }
            if task.is_reclaim() && !allow_reclaim {
                return false;
            }
            if let Some(projects) = project_ids
                && !projects.contains(task.project_id())
            {
                return false;
            }
            if let Some(views) = view_ids
                && task.view_id().is_none_or(|vid| !views.contains(vid))
            {
                return false;
            }
            true
        }
        LifecycleCapabilities::Internal {
            allow_cleanup_view_incarnation,
            allow_cleanup_project_entities,
        } => match task {
            LifecycleTask::CleanupViewIncarnationEntities { .. } => *allow_cleanup_view_incarnation,
            LifecycleTask::CleanupProjectEntities { .. } => *allow_cleanup_project_entities,
            _ => false,
        },
    }
}

pub(super) fn count_record_states<'a>(
    records: impl IntoIterator<Item = &'a LifecycleTaskRecord>,
) -> RecordStateCounts {
    let mut counts = RecordStateCounts {
        pending: 0,
        in_flight: 0,
        unacked_terminal: 0,
    };
    for rec in records {
        match rec.state {
            LifecycleTaskState::Pending { .. } => counts.pending += 1,
            LifecycleTaskState::Running { .. } => counts.in_flight += 1,
            LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. } => {
                counts.unacked_terminal += 1
            }
        }
    }
    counts
}

pub(super) fn select_next_pending_candidate<'a>(
    records: impl IntoIterator<Item = (&'a LifecycleTaskKey, &'a LifecycleTaskRecord)>,
    caps: &LifecycleCapabilities,
    breakers: &GroupCircuitBreaker<LifecycleBreakerGroup>,
    now_wall: WallTime,
    now_inst: Instant,
) -> CandidateSelection {
    let mut best: Option<(WallTime, WallTime, &'a LifecycleTaskKey)> = None;
    let mut earliest_future: Option<WallTime> = None;

    for (key, rec) in records {
        let LifecycleTaskState::Pending { eligible_at } = rec.state else {
            continue;
        };
        if !task_matches_caps(&rec.task, caps) || breakers.is_open(&group_from_key(key), now_inst) {
            continue;
        }
        if eligible_at <= now_wall {
            let rank = (eligible_at, rec.created_at, key);
            if best.is_none_or(|b| rank < b) {
                best = Some(rank);
            }
        } else {
            earliest_future = Some(
                earliest_future.map_or(eligible_at, |prev| WallTime(prev.0.min(eligible_at.0))),
            );
        }
    }

    let mut wake_deadline =
        earliest_future.map(|ts| now_inst + Duration::from_millis(ts.0.saturating_sub(now_wall.0)));
    if let Some(rec) = breakers.next_recovery(now_inst) {
        wake_deadline = Some(wake_deadline.map_or(rec, |prev| prev.min(rec)));
    }

    CandidateSelection {
        best_key: best.map(|(_, _, k)| k.clone()),
        wake_deadline,
    }
}

pub(super) async fn wait_for_wakeup(
    notified: tokio::sync::futures::Notified<'_>,
    wake_deadline: Option<Instant>,
) {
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

fn reset_for_next_run(rec: &mut LifecycleTaskRecord, now: WallTime) {
    rec.run_id += 1;
    rec.state = LifecycleTaskState::Pending { eligible_at: now };
    rec.updated_at = now;
    rec.consecutive_failures = 0;
    rec.last_error = None;
    rec.checkpoint = None;
}

fn schedule_retry(rec: &mut LifecycleTaskRecord, retry_policy: RetryPolicy, now: WallTime) {
    let next_failures = rec.consecutive_failures.saturating_add(1);
    let backoff_ms = duration_to_ms(retry_policy.compute_backoff(next_failures));
    rec.state = LifecycleTaskState::Pending {
        eligible_at: WallTime(now.0.saturating_add(backoff_ms.max(1))),
    };
    rec.updated_at = now;
    rec.consecutive_failures = next_failures;
}

pub(super) fn apply_submit(
    prev: Option<LifecycleTaskRecord>,
    task: &LifecycleTask,
    policy: SubmitPolicy,
    now: WallTime,
) -> LifecycleTransition<u64> {
    let Some(mut rec) = prev else {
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
        return LifecycleTransition::Write {
            next: rec,
            result: 1,
        };
    };

    match &mut rec.state {
        LifecycleTaskState::Pending { eligible_at } => match policy {
            SubmitPolicy::Idempotent => LifecycleTransition::Noop(rec.run_id),
            SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                let run_id = rec.run_id;
                rec.task = task.clone();
                *eligible_at = now;
                rec.updated_at = now;
                rec.consecutive_failures = 0;
                rec.last_error = None;
                rec.checkpoint = None;
                LifecycleTransition::Write {
                    next: rec,
                    result: run_id,
                }
            }
        },
        LifecycleTaskState::Running {
            cancel_requested,
            rerun_requested,
            ..
        } => match policy {
            SubmitPolicy::Idempotent => LifecycleTransition::Noop(rec.run_id),
            SubmitPolicy::Supersede => {
                let run_id = rec.run_id;
                *cancel_requested = true;
                *rerun_requested = true;
                rec.task = task.clone();
                rec.updated_at = now;
                LifecycleTransition::Write {
                    next: rec,
                    result: run_id,
                }
            }
            SubmitPolicy::Repeat => {
                let run_id = rec.run_id;
                *rerun_requested = true;
                rec.task = task.clone();
                rec.updated_at = now;
                LifecycleTransition::Write {
                    next: rec,
                    result: run_id,
                }
            }
        },
        LifecycleTaskState::Completed { .. } => match policy {
            SubmitPolicy::Idempotent => LifecycleTransition::Noop(rec.run_id),
            SubmitPolicy::Supersede | SubmitPolicy::Repeat => {
                rec.task = task.clone();
                reset_for_next_run(&mut rec, now);
                let run_id = rec.run_id;
                LifecycleTransition::Write {
                    next: rec,
                    result: run_id,
                }
            }
        },
        LifecycleTaskState::Cancelled { .. } => {
            rec.task = task.clone();
            reset_for_next_run(&mut rec, now);
            let run_id = rec.run_id;
            LifecycleTransition::Write {
                next: rec,
                result: run_id,
            }
        }
    }
}

pub(super) fn apply_cancel(
    prev: Option<LifecycleTaskRecord>,
    now: WallTime,
) -> LifecycleTransition<bool> {
    let Some(mut rec) = prev else {
        return LifecycleTransition::Noop(false);
    };
    match &mut rec.state {
        LifecycleTaskState::Pending { .. } => {
            rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
            rec.updated_at = now;
            LifecycleTransition::Write {
                next: rec,
                result: true,
            }
        }
        LifecycleTaskState::Running {
            cancel_requested,
            rerun_requested,
            ..
        } => {
            *cancel_requested = true;
            *rerun_requested = false;
            rec.updated_at = now;
            LifecycleTransition::Write {
                next: rec,
                result: false,
            }
        }
        LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. } => {
            LifecycleTransition::Noop(false)
        }
    }
}

pub(super) fn apply_claim(
    prev: Option<LifecycleTaskRecord>,
    key: &LifecycleTaskKey,
    worker_id: &Arc<str>,
    lease_id: &str,
    lease_ttl_ms: u64,
    now: WallTime,
) -> LifecycleTransition<Option<LifecycleClaim>> {
    let Some(mut rec) = prev else {
        return LifecycleTransition::Noop(None);
    };
    let LifecycleTaskState::Pending { eligible_at } = rec.state else {
        return LifecycleTransition::Noop(None);
    };
    if eligible_at > now {
        return LifecycleTransition::Noop(None);
    }

    rec.attempt += 1;
    let lease_expires_at = WallTime(now.0.saturating_add(lease_ttl_ms));
    rec.state = LifecycleTaskState::Running {
        worker_id: worker_id.clone(),
        lease_id: lease_id.to_string(),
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
            worker_id: worker_id.clone(),
            run_id: rec.run_id,
            attempt: rec.attempt,
            lease_id: lease_id.to_string(),
        },
        task: rec.task.clone(),
        lease_expires_at,
        consecutive_failures: rec.consecutive_failures,
        checkpoint: rec.checkpoint.clone(),
    };
    LifecycleTransition::Write {
        next: rec,
        result: Some(claim),
    }
}

pub(super) fn apply_reattach(
    rec: &mut LifecycleTaskRecord,
    token: &LifecycleLeaseToken,
    lease_ttl_ms: u64,
    now: WallTime,
) -> LifecycleClaim {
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
    LifecycleClaim {
        token: token.clone(),
        task: rec.task.clone(),
        lease_expires_at,
        consecutive_failures: rec.consecutive_failures,
        checkpoint: rec.checkpoint.clone(),
    }
}

pub(super) fn apply_heartbeat(
    rec: &mut LifecycleTaskRecord,
    checkpoint: Option<&serde_json::Value>,
    lease_ttl_ms: u64,
    now: WallTime,
) -> HeartbeatOutcome {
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
        rec.checkpoint = Some(cp.clone());
    }
    rec.updated_at = now;
    if cancel_requested {
        HeartbeatOutcome::CancelRequested { lease_expires_at }
    } else {
        HeartbeatOutcome::Renewed { lease_expires_at }
    }
}

pub(super) fn apply_complete(
    rec: &mut LifecycleTaskRecord,
    output: Option<&serde_json::Value>,
    now: WallTime,
) -> bool {
    let rerun_requested = matches!(
        rec.state,
        LifecycleTaskState::Running {
            rerun_requested: true,
            ..
        }
    );
    if rerun_requested {
        reset_for_next_run(rec, now);
        false
    } else {
        rec.state = LifecycleTaskState::Completed {
            completed_at: now,
            output: output.cloned(),
        };
        rec.updated_at = now;
        true
    }
}

pub(super) fn apply_fail(
    rec: &mut LifecycleTaskRecord,
    retry_policy: RetryPolicy,
    last_error: Option<&str>,
    checkpoint: Option<&serde_json::Value>,
    now: WallTime,
) -> FailOutcome {
    let (cancel_requested, rerun_requested) = match rec.state {
        LifecycleTaskState::Running {
            cancel_requested,
            rerun_requested,
            ..
        } => (cancel_requested, rerun_requested),
        _ => (false, false),
    };
    if rerun_requested {
        reset_for_next_run(rec, now);
        FailOutcome::RerunScheduled
    } else if cancel_requested {
        rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
        rec.updated_at = now;
        if let Some(err) = last_error {
            rec.last_error = Some(truncate_error(err.to_string()));
        }
        if let Some(cp) = checkpoint {
            rec.checkpoint = Some(cp.clone());
        }
        FailOutcome::Cancelled
    } else {
        schedule_retry(rec, retry_policy, now);
        rec.last_error = last_error.map(|s| truncate_error(s.to_string()));
        if let Some(cp) = checkpoint {
            rec.checkpoint = Some(cp.clone());
        }
        FailOutcome::RetryScheduled
    }
}

pub(super) fn apply_abandon(rec: &mut LifecycleTaskRecord, now: WallTime) -> AbandonOutcome {
    let (cancel_requested, rerun_requested) = match rec.state {
        LifecycleTaskState::Running {
            cancel_requested,
            rerun_requested,
            ..
        } => (cancel_requested, rerun_requested),
        _ => (false, false),
    };
    if rerun_requested {
        reset_for_next_run(rec, now);
        AbandonOutcome::Abandoned
    } else if cancel_requested {
        rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
        rec.updated_at = now;
        AbandonOutcome::Cancelled
    } else {
        rec.state = LifecycleTaskState::Pending { eligible_at: now };
        rec.updated_at = now;
        AbandonOutcome::Abandoned
    }
}

pub(super) fn apply_lease_expiry(
    rec: &mut LifecycleTaskRecord,
    retry_policy: RetryPolicy,
    now: WallTime,
) -> ExpiryOutcome {
    let LifecycleTaskState::Running {
        cancel_requested,
        rerun_requested,
        ..
    } = rec.state
    else {
        return ExpiryOutcome::NotRunning;
    };
    if rerun_requested {
        reset_for_next_run(rec, now);
        ExpiryOutcome::RerunScheduled
    } else if cancel_requested {
        rec.state = LifecycleTaskState::Cancelled { cancelled_at: now };
        rec.updated_at = now;
        if rec.last_error.is_none() {
            rec.last_error = Some("lease expired".to_string());
        }
        ExpiryOutcome::Cancelled
    } else {
        schedule_retry(rec, retry_policy, now);
        if rec.last_error.is_none() {
            rec.last_error = Some("lease expired".to_string());
        }
        ExpiryOutcome::RetryScheduled
    }
}
