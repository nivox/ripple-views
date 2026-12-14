//! Optional OpenTelemetry tracing and metrics provider lifecycle.

use crate::{config::ObservabilityConfig, error::ServerError};

/// Roles active in the single-instance four-role server binary.
pub const ACTIVE_ROLES: [&str; 4] = ["control-plane", "ingestor", "scheduler", "housekeeper"];

#[cfg(feature = "opentelemetry")]
mod otel {
    use super::*;
    use opentelemetry::{
        Array, KeyValue, Value,
        global::BoxedTracer,
        metrics::{Meter, MeterProvider},
        trace::TracerProvider,
    };
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::{
        Resource,
        metrics::{PeriodicReader, SdkMeterProvider},
        trace::{SdkTracer, SdkTracerProvider},
    };
    use std::time::Duration;

    /// Builds the standard OpenTelemetry `Resource` carrying `service.name`, `node.id`,
    /// and `ripple.roles`.
    pub fn build_resource(cfg: &ObservabilityConfig) -> Resource {
        let node_id = cfg
            .node_id
            .clone()
            .unwrap_or_else(|| "single-instance".to_string());
        let roles = Value::Array(Array::String(
            ACTIVE_ROLES.iter().map(|r| (*r).into()).collect(),
        ));
        Resource::builder()
            .with_service_name(cfg.service_name.clone())
            .with_attributes([
                KeyValue::new("node.id", node_id),
                KeyValue::new("ripple.roles", roles),
            ])
            .build()
    }

    /// Holds optional OpenTelemetry SDK tracer and meter providers for clean flushing on shutdown.
    #[derive(Default)]
    pub struct ObservabilityHandles {
        tracer_provider: Option<SdkTracerProvider>,
        meter_provider: Option<SdkMeterProvider>,
    }

    impl ObservabilityHandles {
        pub fn noop() -> Self {
            Self::default()
        }

        pub fn from_providers(
            tracer_provider: Option<SdkTracerProvider>,
            meter_provider: Option<SdkMeterProvider>,
        ) -> Self {
            Self {
                tracer_provider,
                meter_provider,
            }
        }

        pub fn from_config(cfg: &ObservabilityConfig) -> Result<Self, ServerError> {
            let Some(endpoint) = cfg.otlp_endpoint.as_deref() else {
                return Ok(Self::noop());
            };
            let resource = build_resource(cfg);
            let span_exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint)
                .build()
                .map_err(|e| {
                    ServerError::Config(format!("failed to build OTLP span exporter: {e}"))
                })?;
            let tracer_provider = SdkTracerProvider::builder()
                .with_resource(resource.clone())
                .with_batch_exporter(span_exporter)
                .build();

            let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint)
                .build()
                .map_err(|e| {
                    ServerError::Config(format!("failed to build OTLP metric exporter: {e}"))
                })?;
            let reader = PeriodicReader::builder(metric_exporter)
                .with_interval(Duration::from_millis(cfg.metric_export_interval_ms))
                .build();
            let meter_provider = SdkMeterProvider::builder()
                .with_resource(resource)
                .with_reader(reader)
                .build();

            Ok(Self {
                tracer_provider: Some(tracer_provider),
                meter_provider: Some(meter_provider),
            })
        }

        pub fn boxed_tracer(&self, scope: &'static str) -> Option<BoxedTracer> {
            self.tracer_provider
                .as_ref()
                .map(|p| BoxedTracer::new(Box::new(p.tracer(scope))))
        }

        pub fn sdk_tracer(&self, scope: &'static str) -> Option<SdkTracer> {
            self.tracer_provider.as_ref().map(|p| p.tracer(scope))
        }

        pub fn meter(&self, scope: &'static str) -> Option<Meter> {
            self.meter_provider.as_ref().map(|p| p.meter(scope))
        }

        pub async fn shutdown(self) {
            let tracer_provider = self.tracer_provider;
            let meter_provider = self.meter_provider;
            if tracer_provider.is_none() && meter_provider.is_none() {
                return;
            }
            let _ = tokio::task::spawn_blocking(move || {
                let timeout = Duration::from_secs(2);
                if let Some(tp) = tracer_provider {
                    if let Err(err) = tp.force_flush() {
                        tracing::warn!(error = %err, "failed to flush OpenTelemetry tracer provider");
                    }
                    if let Err(err) = tp.shutdown_with_timeout(timeout) {
                        tracing::warn!(error = %err, "failed to shut down OpenTelemetry tracer provider");
                    }
                }
                if let Some(mp) = meter_provider {
                    if let Err(err) = mp.force_flush() {
                        tracing::warn!(error = %err, "failed to flush OpenTelemetry meter provider");
                    }
                    if let Err(err) = mp.shutdown_with_timeout(timeout) {
                        tracing::warn!(error = %err, "failed to shut down OpenTelemetry meter provider");
                    }
                }
            })
            .await;
        }
    }
}

#[cfg(not(feature = "opentelemetry"))]
mod otel {
    use super::*;

    /// Zero-cost stub when compiled without the `opentelemetry` feature.
    #[derive(Default)]
    pub struct ObservabilityHandles;

    impl ObservabilityHandles {
        pub fn noop() -> Self {
            Self
        }

        pub fn from_config(cfg: &ObservabilityConfig) -> Result<Self, ServerError> {
            if cfg.otlp_endpoint.is_some() {
                tracing::warn!(
                    "observability.otlp_endpoint is configured, but ripple-views-server was built without `--features opentelemetry`; OTLP export is disabled"
                );
            }
            Ok(Self)
        }

        pub async fn shutdown(self) {}
    }
}

pub use otel::ObservabilityHandles;
#[cfg(feature = "opentelemetry")]
pub use otel::build_resource;
