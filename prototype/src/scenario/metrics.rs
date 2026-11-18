use serde::Serialize;
use std::time::Duration;

/// Fixed-size histogram: eight buckets per power of two in nanoseconds.
/// Percentiles are bucket upper bounds (at most about 12.5% above a sample).
pub(super) struct Histogram {
    buckets: [u64; 513],
    count: u64,
    total_seconds: f64,
    max_seconds: f64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: [0; 513],
            count: 0,
            total_seconds: 0.0,
            max_seconds: 0.0,
        }
    }
}

impl Histogram {
    pub fn record(&mut self, duration: Duration) {
        let nanos = duration.as_nanos().min(u64::MAX as u128) as u64;
        let bucket = if nanos == 0 {
            0
        } else {
            let exponent = 63 - nanos.leading_zeros() as usize;
            let base = 1_u64 << exponent;
            let width = (base / 8).max(1);
            1 + exponent * 8 + ((nanos - base) / width).min(7) as usize
        };
        self.buckets[bucket] += 1;
        self.count += 1;
        self.total_seconds += duration.as_secs_f64();
        self.max_seconds = self.max_seconds.max(duration.as_secs_f64());
    }

    fn percentile_ms(&self, percentile: u64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let threshold = self.count.saturating_mul(percentile).div_ceil(100);
        let mut cumulative = 0;
        for (index, count) in self.buckets.iter().enumerate() {
            cumulative += count;
            if cumulative >= threshold {
                if index == 0 {
                    return 0.0;
                }
                let exponent = (index - 1) / 8;
                let sub = (index - 1) % 8;
                let base = 1_u64 << exponent;
                let width = (base / 8).max(1);
                return base.saturating_add(width.saturating_mul(sub as u64 + 1).saturating_sub(1))
                    as f64
                    / 1_000_000.0;
            }
        }
        self.max_seconds * 1000.0
    }

    pub fn summary(&self) -> LatencySummary {
        LatencySummary {
            count: self.count,
            total_seconds: self.total_seconds,
            mean_ms: if self.count == 0 {
                0.0
            } else {
                self.total_seconds * 1000.0 / self.count as f64
            },
            p50_ms: self.percentile_ms(50),
            p95_ms: self.percentile_ms(95),
            p99_ms: self.percentile_ms(99),
            max_ms: self.max_seconds * 1000.0,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct LatencySummary {
    pub count: u64,
    pub total_seconds: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct RunReport {
    /// Concurrent occupancy excludes awaited I/O; sequential occupancy includes it.
    pub coordinator_mode: String,
    /// Sum of overlapping coordination operation durations, including I/O.
    pub coordination_operation_seconds: f64,
    pub peak_coordination_operations: usize,
    pub coordination_queue_wait_seconds: f64,
    /// Coordinator loop iterations, not source-time ticks.
    pub rounds: usize,
    pub parallelism: usize,
    pub tasks_created: usize,
    pub tasks_completed: usize,
    pub resolver_pages: usize,
    pub materializations: usize,
    pub result_batch_limit: usize,
    pub application_batches: usize,
    pub result_application_attempts: usize,
    pub max_result_batch: usize,
    pub deferred_result_attempts: usize,
    pub average_result_batch_size: f64,
    pub amortized_result_apply_ms: f64,
    pub elapsed_seconds: f64,
    /// Sequential: includes backend I/O. Concurrent: synchronous owner work only.
    pub coordination_busy_seconds: f64,
    pub coordinator_occupancy: f64,
    pub peak_worker_concurrency: usize,
    pub peak_result_backlog: usize,
    pub peak_admitted_tasks: usize,
    pub worker_utilization: f64,
    pub completed_tasks_per_second: f64,
    /// Sum of overlapping worker durations divided by worker capacity. This is
    /// a lower bound; dependencies and serialized coordination add wall time.
    pub ideal_worker_seconds: f64,
    pub worker_execution: LatencySummary,
    pub resolver_execution: LatencySummary,
    pub materializer_execution: LatencySummary,
    pub admission: LatencySummary,
    pub idle_check: LatencySummary,
    /// Readiness first observed after admission/page application -> worker start.
    /// Includes worker-capacity waiting and coordinator/runtime dispatch delay.
    pub dispatch_wait: LatencySummary,
    /// Worker return -> start of serialized result application.
    pub result_wait: LatencySummary,
    /// Per-invocation settlement after application begins. Inputs in a shared
    /// batch overlap; do not add these totals to obtain coordinator busy time.
    pub result_apply: LatencySummary,
    /// Batch-call durations, including deferred attempts. Concurrent calls overlap.
    pub result_batch_apply: LatencySummary,
    /// First observation after task admission -> final durable reconciliation.
    pub task_lifetime: LatencySummary,
}

#[derive(Default)]
pub(super) struct Timings {
    pub worker: Histogram,
    pub resolver: Histogram,
    pub materializer: Histogram,
    pub admission: Histogram,
    pub idle: Histogram,
    pub dispatch: Histogram,
    pub result_wait: Histogram,
    pub apply: Histogram,
    pub batch_apply: Histogram,
    pub lifetime: Histogram,
}

impl Timings {
    pub fn finish(self, report: &mut RunReport) {
        report.worker_execution = self.worker.summary();
        report.resolver_execution = self.resolver.summary();
        report.materializer_execution = self.materializer.summary();
        report.admission = self.admission.summary();
        report.idle_check = self.idle.summary();
        report.dispatch_wait = self.dispatch.summary();
        report.result_wait = self.result_wait.summary();
        report.result_apply = self.apply.summary();
        report.result_batch_apply = self.batch_apply.summary();
        report.task_lifetime = self.lifetime.summary();
        if report.application_batches > 0 {
            report.average_result_batch_size =
                report.result_application_attempts as f64 / report.application_batches as f64;
        }
        if report.result_apply.count > 0 {
            report.amortized_result_apply_ms =
                report.result_batch_apply.total_seconds * 1000.0 / report.result_apply.count as f64;
        }
        report.ideal_worker_seconds =
            report.worker_execution.total_seconds / report.parallelism as f64;
        if report.elapsed_seconds > 0.0 {
            report.coordinator_occupancy =
                report.coordination_busy_seconds / report.elapsed_seconds;
            report.worker_utilization = report.ideal_worker_seconds / report.elapsed_seconds;
            report.completed_tasks_per_second =
                report.tasks_completed as f64 / report.elapsed_seconds;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentile_bounds_and_totals_are_consistent() {
        let mut histogram = Histogram::default();
        for micros in 1..=100 {
            histogram.record(Duration::from_micros(micros));
        }
        let summary = histogram.summary();
        assert_eq!(summary.count, 100);
        assert!((summary.total_seconds - 0.00505).abs() < 1e-12);
        assert!(summary.p50_ms >= 0.05 && summary.p50_ms <= 0.05625);
        assert!(summary.p95_ms >= 0.095 && summary.p95_ms <= 0.106875);
        assert_eq!(summary.max_ms, 0.1);
    }
}
