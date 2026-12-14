//! Optional OpenTelemetry metrics for entity management operations (GC, diagnostics).

use super::{
    gc::{EvictionReport, GcError},
    observer::EntityDiagnostic,
};

#[cfg(feature = "opentelemetry")]
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter},
};

/// Lightweight, clonable handle for emitting entity management observability metrics.
///
/// Zero-cost no-op when the `opentelemetry` feature is disabled or no `Meter` is configured.
#[derive(Clone, Default)]
pub struct EntityMetrics {
    #[cfg(feature = "opentelemetry")]
    inner: Option<OtelInstruments>,
}

#[cfg(feature = "opentelemetry")]
#[derive(Clone)]
struct OtelInstruments {
    gc_records: Counter<u64>,
    gc_errors: Counter<u64>,
    diagnostics: Counter<u64>,
}

impl EntityMetrics {
    pub fn disabled() -> Self {
        Self {
            #[cfg(feature = "opentelemetry")]
            inner: None,
        }
    }

    #[cfg(feature = "opentelemetry")]
    pub fn new(meter: Option<&Meter>) -> Self {
        Self {
            inner: meter.map(|m| OtelInstruments {
                gc_records: m
                    .u64_counter("ripple_views.gc.records")
                    .with_description("Records processed by garbage collection")
                    .build(),
                gc_errors: m
                    .u64_counter("ripple_views.gc.errors")
                    .with_description("Errors encountered during garbage collection")
                    .build(),
                diagnostics: m
                    .u64_counter("ripple_views.diagnostics")
                    .with_description("Non-fatal entity diagnostics emitted")
                    .build(),
            }),
        }
    }

    pub fn record_gc_report(
        &self,
        role: &'static str,
        mode: &'static str,
        report: &EvictionReport,
    ) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = (role, mode, report);

        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            let counts = [
                ("evicted", report.evicted),
                ("pruned", report.pruned),
                ("conflict", report.conflicts),
                ("skipped_pending", report.skipped_pending),
                ("skipped_not_expired", report.skipped_not_expired),
                ("skipped_not_found", report.skipped_not_found),
            ];
            for (outcome, count) in counts {
                if count > 0 {
                    inst.gc_records.add(
                        count as u64,
                        &[
                            KeyValue::new("gc.role", role),
                            KeyValue::new("gc.mode", mode),
                            KeyValue::new("gc.outcome", outcome),
                        ],
                    );
                }
            }
        }
    }

    pub fn record_gc_error(&self, err: &GcError) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = err;

        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            let kind = match err {
                GcError::ConfigStore(_) => "config_store",
                GcError::Store(_) => "store",
            };
            inst.gc_errors.add(1, &[KeyValue::new("error.kind", kind)]);
        }
    }

    pub fn record_diagnostics(&self, diagnostics: &[EntityDiagnostic]) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = diagnostics;

        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            for diag in diagnostics {
                let kind = match diag {
                    EntityDiagnostic::ProjectView(_) => "project_view",
                    EntityDiagnostic::UnknownRelationshipInResolution { .. } => {
                        "unknown_relationship"
                    }
                    EntityDiagnostic::UnknownViewInRefreshSettlement { .. } => "unknown_view",
                };
                inst.diagnostics
                    .add(1, &[KeyValue::new("diagnostic.kind", kind)]);
            }
        }
    }
}
