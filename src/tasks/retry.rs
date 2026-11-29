//! Shared retry backoff policy and per-item failure payload for task leases.

use crate::model::{SourceClock, Timestamp};
use std::time::Duration;

/// Exponential backoff policy for durable `FailureState` and retry scheduling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(300),
        }
    }
}

impl RetryPolicy {
    pub fn compute_backoff(&self, consecutive_failures: u32) -> Duration {
        let exp = consecutive_failures.saturating_sub(1).min(20);
        let factor = 1u32.checked_shl(exp).unwrap_or(u32::MAX);
        self.base_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }

    pub fn next_retry_after(
        &self,
        clock: &dyn SourceClock,
        consecutive_failures: u32,
    ) -> Timestamp {
        let delay = clock.duration_to_logical(self.compute_backoff(consecutive_failures));
        clock.now().saturating_add(delay.max(1))
    }
}

/// Per-item failure payload passed to lease `fail` methods.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseFailure<K> {
    pub entity: K,
    pub last_error: Option<String>,
}
