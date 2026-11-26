use super::{PhaseReport, Result, invalid, millis};
use opentelemetry::Value;
use opentelemetry_sdk::trace::SpanData;
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, SystemTime},
};

#[derive(Serialize)]
pub struct WriteTraceReport {
    pub source: WriteLaneTrace,
    pub view: WriteLaneTrace,
}

#[derive(Serialize)]
pub struct WriteLaneTrace {
    pub point_calls: u64,
    pub bulk_calls: u64,
    pub request_count: usize,
    pub batch_sizes: BTreeMap<usize, usize>,
    pub remaining_queue_depth: BTreeMap<usize, usize>,
    pub collection_ms: Option<Durations>,
    pub dispatch_ms: Option<Durations>,
    pub executor_wait_ms: Option<Durations>,
    pub backend_ms: Option<Durations>,
    pub reply_handoff_ms: Option<Durations>,
    pub reply_ms: Option<Durations>,
    pub inter_call_gap_ms: Option<Durations>,
    pub calls_started_before_previous_reply_finished: usize,
    pub batches_collected_during_previous_call: usize,
    pub backend_ms_by_batch_size: BTreeMap<usize, Durations>,
}

#[derive(Serialize)]
pub struct Durations {
    pub count: usize,
    pub total: f64,
    pub p50: f64,
    pub p95: f64,
}

impl Durations {
    fn summarize(mut values: Vec<Duration>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        values.sort_unstable();
        let count = values.len();
        let percentile = |percent: usize| millis(values[(count * percent).div_ceil(100) - 1]);
        Some(Self {
            count,
            total: values.iter().map(|&value| millis(value)).sum(),
            p50: percentile(50),
            p95: percentile(95),
        })
    }
}

pub(crate) type WriteTraceSlot<'a> = (
    (u64, u64, u64),
    (u64, u64, u64),
    &'a mut Option<WriteTraceReport>,
);

pub(crate) fn attach_to_slots(
    slots: &mut [WriteTraceSlot<'_>],
    spans: Vec<SpanData>,
) -> Result<()> {
    let mut source = VecDeque::new();
    let mut view = VecDeque::new();
    for span in spans {
        if span.name != "store.write_batch" {
            continue;
        }
        match attr(&span, "store.role")? {
            Value::String(role) if role.as_str() == "source" => source.push_back(span),
            Value::String(role) if role.as_str() == "view" => view.push_back(span),
            _ => return Err(invalid("write trace has an invalid store role")),
        }
    }

    // Each role has one serial write lane. Match spans to phases by native
    // call counts after the lanes have drained, including the last span whose
    // caller may have resumed before Span::end.
    for (source_calls, view_calls, slot) in slots {
        **slot = Some(WriteTraceReport {
            source: summarize_counts(&mut source, *source_calls)?,
            view: summarize_counts(&mut view, *view_calls)?,
        });
    }
    if !source.is_empty() || !view.is_empty() {
        return Err(invalid("recorded write spans beyond the measured phases"));
    }

    Ok(())
}

pub(super) fn attach(phases: &mut [PhaseReport], spans: Vec<SpanData>) -> Result<()> {
    let mut slots: Vec<WriteTraceSlot<'_>> = phases
        .iter_mut()
        .map(|phase| {
            (
                (
                    phase.native_calls.source.write,
                    phase.native_calls.source.write_many,
                    phase.native_calls.source.write_items,
                ),
                (
                    phase.native_calls.view.write,
                    phase.native_calls.view.write_many,
                    phase.native_calls.view.write_items,
                ),
                &mut phase.write_trace,
            )
        })
        .collect();
    attach_to_slots(&mut slots, spans)
}

fn summarize_counts(
    spans: &mut VecDeque<SpanData>,
    calls: (u64, u64, u64),
) -> Result<WriteLaneTrace> {
    let mut trace = WriteLaneTrace {
        point_calls: 0,
        bulk_calls: 0,
        request_count: 0,
        batch_sizes: BTreeMap::new(),
        remaining_queue_depth: BTreeMap::new(),
        collection_ms: None,
        dispatch_ms: None,
        executor_wait_ms: None,
        backend_ms: None,
        reply_handoff_ms: None,
        reply_ms: None,
        inter_call_gap_ms: None,
        calls_started_before_previous_reply_finished: 0,
        batches_collected_during_previous_call: 0,
        backend_ms_by_batch_size: BTreeMap::new(),
    };
    let mut dispatch = Vec::new();
    let mut collection = Vec::new();
    let mut executor_wait = Vec::new();
    let mut backend = Vec::new();
    let mut handoff = Vec::new();
    let mut replies = Vec::new();
    let mut gaps = Vec::new();
    let mut by_size: BTreeMap<usize, Vec<Duration>> = BTreeMap::new();
    let mut items = 0;
    let mut previous = None;
    for _ in 0..(calls.0 + calls.1) {
        let span = spans
            .pop_front()
            .ok_or_else(|| invalid("missing native write span"))?;
        match attr(&span, "store.call")? {
            Value::String(kind) if kind.as_str() == "write" => trace.point_calls += 1,
            Value::String(kind) if kind.as_str() == "write_many" => trace.bulk_calls += 1,
            _ => return Err(invalid("write trace has an invalid native call kind")),
        }
        let size = count(&span, "batch.items")?;
        items += size as u64;
        trace.request_count += count(&span, "batch.requests")?;
        *trace.batch_sizes.entry(size).or_default() += 1;
        *trace
            .remaining_queue_depth
            .entry(count(&span, "queue.remaining")?)
            .or_default() += 1;

        let started = event_time(&span, "backend.started")?;
        let collection_started = event_time(&span, "collection.started")?;
        let prepared = event_time(&span, "batch.prepared")?;
        let finished = event_time(&span, "backend.finished")?;
        let reply_started = event_time(&span, "reply.started")?;
        let duration = finished.duration_since(started)?;
        dispatch.push(started.duration_since(span.start_time)?);
        collection.push(span.start_time.duration_since(collection_started)?);
        executor_wait.push(started.duration_since(prepared)?);
        backend.push(duration);
        by_size.entry(size).or_default().push(duration);
        handoff.push(reply_started.duration_since(finished)?);
        replies.push(span.end_time.duration_since(reply_started)?);
        if let Some((previous_backend_start, previous_backend_end, previous_reply_end)) = previous {
            gaps.push(started.duration_since(previous_backend_end)?);
            trace.calls_started_before_previous_reply_finished +=
                usize::from(started < previous_reply_end);
            trace.batches_collected_during_previous_call += usize::from(
                collection_started < previous_backend_end
                    && span.start_time > previous_backend_start,
            );
        }
        previous = Some((started, finished, span.end_time));
    }

    if trace.point_calls != calls.0 || trace.bulk_calls != calls.1 || items != calls.2 {
        return Err(invalid("write spans disagree with native call counts"));
    }
    trace.dispatch_ms = Durations::summarize(dispatch);
    trace.collection_ms = Durations::summarize(collection);
    trace.executor_wait_ms = Durations::summarize(executor_wait);
    trace.backend_ms = Durations::summarize(backend);
    trace.reply_handoff_ms = Durations::summarize(handoff);
    trace.reply_ms = Durations::summarize(replies);
    trace.inter_call_gap_ms = Durations::summarize(gaps);
    for (size, durations) in by_size {
        if let Some(summary) = Durations::summarize(durations) {
            trace.backend_ms_by_batch_size.insert(size, summary);
        }
    }
    Ok(trace)
}

fn attr<'a>(span: &'a SpanData, name: &str) -> Result<&'a Value> {
    span.attributes
        .iter()
        .find(|entry| entry.key.as_str() == name)
        .map(|entry| &entry.value)
        .ok_or_else(|| invalid(format!("missing trace attribute {name}")))
}

fn count(span: &SpanData, name: &str) -> Result<usize> {
    match attr(span, name)? {
        Value::I64(value) => Ok(usize::try_from(*value)?),
        _ => Err(invalid(format!("trace attribute {name} is not an integer"))),
    }
}

fn event_time(span: &SpanData, name: &str) -> Result<SystemTime> {
    span.events
        .events
        .iter()
        .find(|event| event.name == name)
        .map(|event| event.timestamp)
        .ok_or_else(|| invalid(format!("missing trace event {name}")))
}
