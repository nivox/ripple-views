//! Strongly typed OpenTelemetry metrics for `BoundedHorizonCoordinator`.

/// Identifies whether a scheduler lane manages source resolution or view refresh work.
#[derive(Clone, Copy, Debug)]
pub(super) enum LaneKind {
    Source,
    View,
}

#[cfg(feature = "opentelemetry")]
impl LaneKind {
    pub(super) fn lease_label(self) -> &'static str {
        match self {
            Self::Source => "resolution",
            Self::View => "refresh",
        }
    }

    pub(super) fn refill_label(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::View => "view",
        }
    }
}

/// Terminal outcome recorded when a lease finishes or is abandoned.
#[derive(Clone, Copy, Debug)]
pub(super) enum LeaseOutcome {
    Completed,
    Failed,
    StoreError,
    Abandoned,
}

#[cfg(feature = "opentelemetry")]
impl LeaseOutcome {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::StoreError => "store_error",
            Self::Abandoned => "abandoned",
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct BoundedHorizonMetrics {
    #[cfg(feature = "opentelemetry")]
    inner: Option<OtelInstruments>,
}

#[cfg(feature = "opentelemetry")]
#[derive(Clone)]
struct OtelInstruments {
    leases_finished: opentelemetry::metrics::Counter<u64>,
    refills_started: opentelemetry::metrics::Counter<u64>,
    circuit_breaker_trips: opentelemetry::metrics::Counter<u64>,
}

impl BoundedHorizonMetrics {
    #[cfg(feature = "opentelemetry")]
    pub(super) fn new(meter: Option<&opentelemetry::metrics::Meter>) -> Self {
        Self {
            inner: meter.map(|m| OtelInstruments {
                leases_finished: m
                    .u64_counter("ripple_views.tasks.leases_finished")
                    .with_description("Demand leases completed, failed, or abandoned")
                    .build(),
                refills_started: m
                    .u64_counter("ripple_views.tasks.refills_started")
                    .with_description("Bounded-horizon refill scans started")
                    .build(),
                circuit_breaker_trips: m
                    .u64_counter("ripple_views.tasks.circuit_breaker_trips")
                    .with_description("Group circuit breaker trips")
                    .build(),
            }),
        }
    }

    #[cfg(not(feature = "opentelemetry"))]
    pub(super) fn disabled() -> Self {
        Self {}
    }

    pub(super) fn record_lease(&self, kind: LaneKind, outcome: LeaseOutcome) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = (kind, outcome);
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.leases_finished.add(
                1,
                &[
                    opentelemetry::KeyValue::new("task.kind", kind.lease_label()),
                    opentelemetry::KeyValue::new("task.outcome", outcome.as_str()),
                ],
            );
        }
    }

    pub(super) fn record_refill(&self, kind: LaneKind) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = kind;
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.refills_started.add(
                1,
                &[opentelemetry::KeyValue::new(
                    "task.kind",
                    kind.refill_label(),
                )],
            );
        }
    }

    pub(super) fn record_breaker_trip(&self, kind: LaneKind) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = kind;
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.circuit_breaker_trips.add(
                1,
                &[opentelemetry::KeyValue::new(
                    "task.kind",
                    kind.lease_label(),
                )],
            );
        }
    }
}
