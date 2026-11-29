//! In-memory per-group circuit breaker to prevent failure-write storms during outages.

use std::{collections::HashMap, hash::Hash, time::Duration};
use tokio::time::Instant;

/// Configuration for per-group circuit breakers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct BreakerEntry {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

/// Reusable per-group circuit breaker for demand and lifecycle coordinators.
pub struct GroupCircuitBreaker<G> {
    config: CircuitBreakerConfig,
    entries: HashMap<G, BreakerEntry>,
}

impl<G: Clone + Eq + Hash> GroupCircuitBreaker<G> {
    pub fn new(config: CircuitBreakerConfig) -> Self {
        Self {
            config,
            entries: HashMap::new(),
        }
    }

    pub fn is_open(&self, group: &G, now: Instant) -> bool {
        self.entries
            .get(group)
            .and_then(|e| e.open_until)
            .is_some_and(|until| until > now)
    }

    pub fn record_success(&mut self, group: &G) {
        self.entries.remove(group);
    }

    /// Record a failure for `group`. Returns `true` if the circuit is now open.
    pub fn record_failure(&mut self, group: G, now: Instant) -> bool {
        if self.config.failure_threshold == 0 {
            return false;
        }
        let entry = self.entries.entry(group).or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        if entry.consecutive_failures >= self.config.failure_threshold {
            let exp = entry
                .consecutive_failures
                .saturating_sub(self.config.failure_threshold)
                .min(20);
            let factor = 1u32.checked_shl(exp).unwrap_or(u32::MAX);
            let backoff = self
                .config
                .base_backoff
                .saturating_mul(factor)
                .min(self.config.max_backoff);
            entry.open_until = Some(now + backoff);
            return true;
        }
        false
    }

    /// Force-open a group briefly (used as a fallback when recording `FailureState` to the store fails).
    pub fn trip_store_fallback(&mut self, group: G, now: Instant) {
        let entry = self.entries.entry(group).or_default();
        entry.consecutive_failures = entry
            .consecutive_failures
            .max(self.config.failure_threshold)
            .saturating_add(1);
        let until = now + self.config.base_backoff.min(self.config.max_backoff);
        entry.open_until = Some(entry.open_until.map_or(until, |prev| prev.max(until)));
    }

    pub fn next_recovery(&self, now: Instant) -> Option<Instant> {
        self.entries
            .values()
            .filter_map(|e| e.open_until)
            .filter(|&until| until > now)
            .min()
    }
}
