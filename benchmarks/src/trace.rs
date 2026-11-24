//! In-memory OpenTelemetry collection for benchmark components.

use opentelemetry::{Context, global::BoxedTracer, trace::TracerProvider};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, Span, SpanData, SpanProcessor},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

/// A trial-local provider that retains completed spans without using global
/// OpenTelemetry state or an exporter.
pub struct TraceRecorder {
    provider: SdkTracerProvider,
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl Default for TraceRecorder {
    fn default() -> Self {
        let spans = Arc::new(Mutex::new(Vec::new()));
        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::AlwaysOn)
            .with_span_processor(InMemory(spans.clone()))
            .build();
        Self { provider, spans }
    }
}

impl TraceRecorder {
    pub fn tracer(&self, scope: &'static str) -> BoxedTracer {
        BoxedTracer::new(Box::new(self.provider.tracer(scope)))
    }

    /// Take the spans collected so far. Join instrumented workers before calling
    /// this when the caller needs a complete record of their operations.
    pub fn drain(&self) -> Vec<SpanData> {
        std::mem::take(&mut *self.spans.lock().expect("trace recorder lock"))
    }
}

#[derive(Debug)]
struct InMemory(Arc<Mutex<Vec<SpanData>>>);

impl SpanProcessor for InMemory {
    fn on_start(&self, _span: &mut Span, _context: &Context) {}

    fn on_end(&self, span: SpanData) {
        self.0.lock().expect("trace recorder lock").push(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}
