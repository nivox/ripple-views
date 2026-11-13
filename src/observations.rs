//! Opt-in process-wide diagnostics for one experiment per process. No scheduling
//! decisions consult these observations. Event storage and visit history are bounded.
use crate::{EntityRef, EntityState, Task, WorkKind};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

static OBSERVER: OnceLock<Observer> = OnceLock::new();
const EVENT_CAPACITY: usize = 8192;
const EVENT_BYTES: usize = 8 * 1024 * 1024;
const VISIT_CAPACITY: usize = 512;
pub const COMMIT_THRESHOLD_NS: u64 = 50_000_000;
pub const PUBLICATION_THRESHOLD_NS: u64 = 200_000_000;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Context {
    pub operation: u64,
    pub refill: u64,
    pub write_batch: u64,
    pub sampled: bool,
}
tokio::task_local! { static CONTEXT: Context; }
pub fn context() -> Context {
    CONTEXT.try_with(|c| *c).unwrap_or_default()
}
pub async fn scope<F: Future>(ctx: Context, future: F) -> F::Output {
    if active().is_some() {
        CONTEXT.scope(ctx, future).await
    } else {
        future.await
    }
}
pub fn enable(stride: u64) -> bool {
    OBSERVER.set(Observer::new(stride.max(1))).is_ok()
}
pub fn active() -> Option<&'static Observer> {
    OBSERVER.get()
}
pub fn next_id() -> u64 {
    active().map_or(0, |o| o.next.fetch_add(1, Ordering::Relaxed))
}

#[derive(Default)]
struct State {
    counters: BTreeMap<&'static str, u64>,
    histograms: BTreeMap<&'static str, [u64; 64]>,
    events: VecDeque<(Value, usize)>,
    event_bytes: usize,
    event_drops: u64,
    events_recorded: u64,
    visits: BTreeMap<String, (u64, u64)>,
    visit_order: VecDeque<String>,
    visit_evictions: u64,
    last_wrap_ns: Option<u64>,
}
pub struct Observer {
    clock: Instant,
    stride: u64,
    next: AtomicU64,
    state: Mutex<State>,
}
impl Observer {
    fn new(stride: u64) -> Self {
        Self {
            clock: Instant::now(),
            stride,
            next: AtomicU64::new(1),
            state: Mutex::new(State::default()),
        }
    }
    pub fn now(&self) -> u64 {
        self.at(Instant::now())
    }
    pub fn at(&self, instant: Instant) -> u64 {
        instant
            .saturating_duration_since(self.clock)
            .as_nanos()
            .min(u64::MAX as u128) as u64
    }
    pub fn sampled(&self, id: u64) -> bool {
        id != 0 && id.is_multiple_of(self.stride)
    }
    pub fn entity_sampled(&self, entity: &EntityRef) -> bool {
        // Commerce IDs end in a common chain index. No entity list/history
        // grows with the workload; other ID shapes simply use the whole ID.
        fingerprint(
            entity
                .entity_id
                .rsplit('-')
                .next()
                .unwrap_or_default()
                .as_bytes(),
        )
        .is_multiple_of(self.stride)
    }
    pub fn count(&self, key: &'static str, n: u64) {
        *self.state.lock().unwrap().counters.entry(key).or_default() += n;
    }
    pub fn span(&self, key: &'static str, nanos: u64) {
        histogram(&mut self.state.lock().unwrap(), key, nanos);
    }
    pub fn event(&self, kind: &'static str, retain: bool, data: impl FnOnce() -> Value) {
        if !retain {
            return;
        }
        let event = json!({"at_ns":self.now(), "kind":kind, "data":data()});
        let bytes = serde_json::to_vec(&event)
            .expect("JSON value serialization")
            .len();
        let mut state = self.state.lock().unwrap();
        if bytes > EVENT_BYTES {
            state.event_drops += 1;
            return;
        }
        while state.events.len() == EVENT_CAPACITY || state.event_bytes + bytes > EVENT_BYTES {
            let (_, removed_bytes) = state.events.pop_front().expect("buffer contains events");
            state.event_bytes -= removed_bytes;
            state.event_drops += 1;
        }
        state.events.push_back((event, bytes));
        state.event_bytes += bytes;
        state.events_recorded += 1;
    }
    pub fn snapshot(&self) -> Value {
        let s = self.state.lock().unwrap();
        json!({"at_ns":self.now(),"counters":s.counters,
            "histograms":s.histograms.iter().map(|(k,v)| (*k,v.to_vec())).collect::<BTreeMap<_,_>>(),
            "event_drops":s.event_drops,"events_recorded":s.events_recorded,
            "buffered_events":s.events.len(),"event_capacity":EVENT_CAPACITY,"event_bytes":s.event_bytes,"event_byte_capacity":EVENT_BYTES,
            "visit_capacity":VISIT_CAPACITY,"visit_entries":s.visits.len(),"visit_evictions":s.visit_evictions,
            "stride":self.stride,"commit_threshold_ns":COMMIT_THRESHOLD_NS,
            "publication_threshold_ns":PUBLICATION_THRESHOLD_NS})
    }
    /// The harness exports between one-second samples, outside the hot path.
    pub fn take_events(&self) -> Vec<Value> {
        let mut state = self.state.lock().unwrap();
        state.event_bytes = 0;
        state.events.drain(..).map(|(event, _)| event).collect()
    }
    pub(crate) fn cursor_wrap(&self) {
        let now = self.now();
        let mut s = self.state.lock().unwrap();
        if let Some(before) = s.last_wrap_ns {
            histogram(&mut s, "cursor_wrap_interval_ns", now - before);
        }
        s.last_wrap_ns = Some(now);
    }
    pub fn visit(&self, state: &EntityState, kind: &WorkKind, latest: u64, occupied: bool) {
        if !self.entity_sampled(&state.entity) {
            return;
        }
        let slot = match kind {
            WorkKind::Resolve { rule, .. } => format!("resolve:{}", rule.id),
            WorkKind::Refresh { subscription } => format!("refresh:{}", subscription.id),
        };
        let key = format!("{}:{slot}", state.entity.key());
        let revision = match kind {
            WorkKind::Resolve { revision, .. } => *revision,
            _ => 0,
        };
        let signature =
            fingerprint(format!("{}:{revision}:{latest}", state.version.lifetime).as_bytes());
        let now = self.now();
        let mut s = self.state.lock().unwrap();
        *s.counters.entry("sampled_slot_visits").or_default() += 1;
        if let Some((previous, at)) = s.visits.get(&key).copied() {
            let key = if previous == signature {
                "sampled_repeat_same_demand"
            } else {
                "sampled_new_revision_or_lifetime"
            };
            *s.counters.entry(key).or_default() += 1;
            if previous == signature && occupied {
                *s.counters.entry("sampled_repeat_occupied").or_default() += 1;
            }
            histogram(&mut s, "slot_revisit_ns", now - at);
        } else if s.visits.len() == VISIT_CAPACITY {
            let old = s.visit_order.pop_front().unwrap();
            s.visits.remove(&old);
            s.visit_evictions += 1;
        }
        if !s.visits.contains_key(&key) {
            s.visit_order.push_back(key.clone());
        }
        s.visits.insert(key, (signature, now));
    }
    pub fn task(&self, kind: &'static str, input: &Task) {
        self.event(kind, self.entity_sampled(&input.entity), || json!({
            "context":context(),"input":input.id,"entity":input.entity,"lifetime":input.record_lifetime,
            "bounds":input.bounds,"work":input.kind}));
    }
}
fn histogram(state: &mut State, key: &'static str, nanos: u64) {
    let bucket = (63 - nanos.max(1).leading_zeros()) as usize;
    state.histograms.entry(key).or_insert([0; 64])[bucket] += 1;
}
fn fingerprint(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct Admission {
    pub counts: BTreeMap<&'static str, u64>,
    pub scans: Vec<Value>,
    pub limit: &'static str,
}
pub(crate) fn add(report: &mut Option<Admission>, key: &'static str, n: usize) {
    if let Some(report) = report {
        *report.counts.entry(key).or_default() += n as u64;
    }
}
impl Admission {
    pub fn publish(&self) {
        if let Some(o) = active() {
            let mut s = o.state.lock().unwrap();
            for (key, n) in &self.counts {
                *s.counters.entry(key).or_default() += n;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_events_report_overflow_and_export_without_losing_counters() {
        let o = Observer::new(64);
        o.count("requests", EVENT_CAPACITY as u64 + 3);
        for id in 0..EVENT_CAPACITY + 3 {
            o.event("fixture", true, || json!({"id":id}));
        }
        let s = o.snapshot();
        assert_eq!(s["event_drops"], 3);
        assert_eq!(s["buffered_events"], EVENT_CAPACITY);
        let events = o.take_events();
        assert_eq!(events.first().unwrap()["data"]["id"], 3);
        assert_eq!(events.last().unwrap()["data"]["id"], EVENT_CAPACITY + 2);
        assert!(o.take_events().is_empty());
        assert_eq!(o.snapshot()["counters"]["requests"], EVENT_CAPACITY + 3);
        assert_eq!(o.snapshot()["event_bytes"], 0);
        o.event(
            "oversized",
            true,
            || json!({"payload":"x".repeat(EVENT_BYTES)}),
        );
        assert!(o.take_events().is_empty());
        assert_eq!(o.snapshot()["event_drops"], 4);
    }
}
