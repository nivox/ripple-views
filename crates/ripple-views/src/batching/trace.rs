use std::{future::Future, time::SystemTime};

#[cfg(feature = "opentelemetry")]
use std::sync::Arc;

#[cfg(feature = "opentelemetry")]
use opentelemetry::{
    KeyValue,
    global::{BoxedSpan, BoxedTracer},
    trace::{Span, Tracer},
};

#[derive(Clone, Copy)]
pub(super) enum BatchKind {
    Read,
    Write,
}

impl BatchKind {
    #[cfg(feature = "opentelemetry")]
    fn span_name(self) -> &'static str {
        match self {
            Self::Read => "store.read_batch",
            Self::Write => "store.write_batch",
        }
    }

    #[cfg(feature = "opentelemetry")]
    fn call_name(self, point: bool) -> &'static str {
        match (self, point) {
            (Self::Read, true) => "read",
            (Self::Read, false) => "read_many",
            (Self::Write, true) => "write",
            (Self::Write, false) => "write_many",
        }
    }
}

#[derive(Clone)]
pub(super) struct BatchTracer {
    #[cfg(feature = "opentelemetry")]
    tracer: Option<Arc<BoxedTracer>>,
    #[cfg(feature = "opentelemetry")]
    role: &'static str,
    kind: BatchKind,
}

pub(super) struct BatchSpan {
    #[cfg(feature = "opentelemetry")]
    span: Option<BoxedSpan>,
}

impl BatchTracer {
    #[cfg(feature = "opentelemetry")]
    pub(super) fn new(tracer: Option<BoxedTracer>, role: &'static str) -> Self {
        Self {
            tracer: tracer.map(Arc::new),
            role,
            kind: BatchKind::Write,
        }
    }

    #[cfg(not(feature = "opentelemetry"))]
    pub(super) fn disabled() -> Self {
        Self {
            kind: BatchKind::Write,
        }
    }

    pub(super) fn for_kind(&self, kind: BatchKind) -> Self {
        Self {
            #[cfg(feature = "opentelemetry")]
            tracer: self.tracer.clone(),
            #[cfg(feature = "opentelemetry")]
            role: self.role,
            kind,
        }
    }

    pub(super) fn collection_started(&self) -> Option<SystemTime> {
        #[cfg(feature = "opentelemetry")]
        if self.tracer.is_some() {
            return Some(SystemTime::now());
        }
        None
    }

    pub(super) fn start(
        &self,
        requests: usize,
        items: usize,
        point: bool,
        remaining: impl FnOnce() -> usize,
        collection_started: Option<SystemTime>,
    ) -> BatchSpan {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = (
            requests,
            items,
            point,
            remaining,
            collection_started,
            self.kind,
        );

        BatchSpan {
            #[cfg(feature = "opentelemetry")]
            span: self.tracer.as_ref().map(|tracer| {
                let mut span = tracer
                    .span_builder(self.kind.span_name())
                    .with_attributes(vec![
                        KeyValue::new("store.role", self.role),
                        KeyValue::new("store.call", self.kind.call_name(point)),
                        KeyValue::new("batch.requests", requests as i64),
                        KeyValue::new("batch.items", items as i64),
                        KeyValue::new("queue.remaining", remaining() as i64),
                    ])
                    .start(tracer.as_ref());
                if let Some(started) = collection_started {
                    span.add_event_with_timestamp("collection.started", started, Vec::new());
                }
                span
            }),
        }
    }
}

impl BatchSpan {
    pub(super) fn prepared(&mut self) {
        #[cfg(feature = "opentelemetry")]
        if let Some(span) = &mut self.span {
            span.add_event("batch.prepared", Vec::new());
        }
    }

    pub(super) fn reply_started(&mut self) {
        #[cfg(feature = "opentelemetry")]
        if let Some(span) = &mut self.span {
            span.add_event("reply.started", Vec::new());
        }
    }

    pub(super) async fn call<F: Future>(&mut self, call: F) -> F::Output {
        #[cfg(feature = "opentelemetry")]
        if let Some(span) = &mut self.span {
            span.add_event("backend.started", Vec::new());
        }
        let result = call.await;
        #[cfg(feature = "opentelemetry")]
        if let Some(span) = &mut self.span {
            span.add_event("backend.finished", Vec::new());
        }
        result
    }

    pub(super) fn finish(self) {
        #[cfg(feature = "opentelemetry")]
        if let Some(mut span) = self.span {
            span.end();
        }
    }
}
