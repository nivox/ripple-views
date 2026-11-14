//! Open-loop, mixed-level commerce arrivals; four sequential task workers.
#[path = "sustained/controls.rs"]
mod controls;
use controls::{Options as LoadOptions, PortableReads};
use ripple_views::{
    batching::{BatchedJournal, BatchedStore},
    concurrent::{ConcurrentOptions, CoordinatorHandle, WorkerHandle},
    engine::TaskResult,
    scenario::{BackendFactory, SqliteFileBackend, commerce_configuration, commerce_entity},
    telemetry::{Telemetry, TimedJournal, TimedStore},
    worker::{Assignment, InputAck, WorkRequest},
    *,
};
use serde::Serialize;
use std::{
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};

struct Span {
    calls: AtomicU64,
    nanos: AtomicU64,
    max: AtomicU64,
    bins: [AtomicU64; 64],
}
impl Default for Span {
    fn default() -> Self {
        Self {
            calls: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
            max: AtomicU64::new(0),
            bins: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}
impl Span {
    fn record(&self, d: Duration) {
        let n = d.as_nanos().min(u64::MAX as u128) as u64;
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.nanos.fetch_add(n, Ordering::Relaxed);
        self.max.fetch_max(n, Ordering::Relaxed);
        let bin = if n == 0 {
            0
        } else {
            (64 - n.leading_zeros() as usize).min(63)
        };
        self.bins[bin].fetch_add(1, Ordering::Relaxed);
    }
    fn snapshot(&self) -> serde_json::Value {
        let calls = self.calls.load(Ordering::Relaxed);
        let nanos = self.nanos.load(Ordering::Relaxed);
        let threshold = calls.saturating_mul(95).div_ceil(100);
        let mut seen = 0;
        let mut p95 = 0_u64;
        if calls > 0 {
            for (i, bin) in self.bins.iter().enumerate() {
                seen += bin.load(Ordering::Relaxed);
                if seen >= threshold {
                    p95 = 1_u64 << i;
                    break;
                }
            }
        }
        serde_json::json!({"calls":calls,"total_seconds":nanos as f64/1e9,"mean_ms":if calls>0{nanos as f64/calls as f64/1e6}else{0.0},"p95_upper_ms":p95 as f64/1e6,"max_ms":self.max.load(Ordering::Relaxed) as f64/1e6})
    }
}
#[derive(Default)]
struct Stats {
    free_task_slot_wait_nanos: AtomicU64,
    offered: AtomicU64,
    enqueued: AtomicU64,
    dropped: AtomicU64,
    started: AtomicU64,
    acked: AtomicU64,
    ingest_active: AtomicUsize,
    worker_active: AtomicUsize,
    worker_peak: AtomicUsize,
    inputs: AtomicU64,
    tasks: AtomicU64,
    callbacks: AtomicU64,
    resolves: AtomicU64,
    refreshes: AtomicU64,
    resolve_by_rule: [AtomicU64; 2],
    refresh_by_view: [AtomicU64; 2],
    ingest_by_type: [AtomicU64; 3],
    ingest: Span,
    selection: Span,
    observer_snapshot: Span,
    apply: Span,
    worker: Span,
}
struct State {
    trace: Arc<Vec<(usize, usize)>>,
    tick: u64,
    versions: Vec<[u64; 3]>,
    price: Vec<u64>,
    product: Vec<[u64; 3]>,
    dirty_price: Vec<Option<Instant>>,
    dirty_product: Vec<Option<Instant>>,
    pending_changes: Vec<Vec<PendingChange>>,
    publication_latencies: Vec<PublicationLatency>,
}
struct PendingChange {
    ordinal: u64,
    kind: usize,
    offered_at: Instant,
    outstanding_outputs: u8,
}
#[derive(Serialize)]
struct PublicationLatency {
    ordinal: u64,
    source_type: &'static str,
    nanos: u64,
    offered_ns: Option<u64>,
    published_ns: Option<u64>,
}
fn latency_summary(samples: &[&PublicationLatency]) -> serde_json::Value {
    let mut nanos: Vec<_> = samples.iter().map(|s| s.nanos).collect();
    nanos.sort_unstable();
    let count = nanos.len();
    if count == 0 {
        return serde_json::json!({"count":0,"min_ms":null,"max_ms":null,"avg_ms":null,"p95_ms":null});
    }
    let total: u128 = nanos.iter().map(|n| u128::from(*n)).sum();
    serde_json::json!({"count":count,"min_ms":nanos[0] as f64/1e6,
        "max_ms":nanos[count-1] as f64/1e6,"avg_ms":total as f64/count as f64/1e6,
        "p50_ms":nanos[count.saturating_mul(50).div_ceil(100)-1] as f64/1e6,
        "p95_ms":nanos[count.saturating_mul(95).div_ceil(100)-1] as f64/1e6,
        "p99_ms":nanos[count.saturating_mul(99).div_ceil(100)-1] as f64/1e6})
}
impl State {
    fn new(n: usize) -> Self {
        Self {
            trace: Arc::new(Vec::new()),
            tick: 1,
            versions: vec![[1; 3]; n],
            price: vec![0; n],
            product: vec![[0; 3]; n],
            dirty_price: vec![Some(Instant::now()); n],
            dirty_product: vec![Some(Instant::now()); n],
            pending_changes: (0..n).map(|_| Vec::new()).collect(),
            publication_latencies: Vec::new(),
        }
    }
    fn change(&mut self, ordinal: u64, offered_at: Instant) -> Change {
        let (kind, index) = self
            .trace
            .get(ordinal as usize)
            .copied()
            .unwrap_or((ordinal as usize % 3, ordinal as usize % self.versions.len()));
        self.tick += 1;
        self.versions[index][kind] += 1;
        let now = Instant::now();
        if kind == 0 {
            self.dirty_price[index].get_or_insert(now);
        }
        self.dirty_product[index].get_or_insert(now);
        self.pending_changes[index].push(PendingChange {
            ordinal,
            kind,
            offered_at,
            outstanding_outputs: if kind == 0 { 3 } else { 2 },
        });
        if let Some(o) = observations::active() {
            o.event("source_change",o.entity_sampled(&entity(kind,index)),||serde_json::json!({
            "ordinal":ordinal,"chain":index,"entity":entity(kind,index),"source_version":self.versions[index][kind],
            "logical_time":self.tick,"offered_ns":o.at(offered_at),"registered_ns":o.now()}));
        }
        Change {
            entity: entity(kind, index),
            changed_at: self.tick,
            metadata: Metadata::new(),
        }
    }
    fn publish(&mut self, input: &Task) -> Result<u64> {
        let index = index(&input.entity)?;
        let WorkKind::Refresh { subscription } = &input.kind else {
            return Err(Error::Invalid("refresh contract".into()));
        };
        let published_output = match subscription.id.as_str() {
            "s-price" => {
                self.price[index] = self.versions[index][0];
                self.dirty_price[index] = None;
                1
            }
            "s-product" => {
                self.product[index] = self.versions[index];
                self.dirty_product[index] = None;
                2
            }
            _ => return Err(Error::Invalid("unknown output".into())),
        };
        // The same mutex protects source mutation, publication and completion:
        // each publication includes all changes already registered for this product.
        let now = Instant::now();
        let completed = &mut self.publication_latencies;
        self.pending_changes[index].retain_mut(|change| {
            change.outstanding_outputs &= !published_output;
            if change.outstanding_outputs != 0 {
                return true;
            }
            completed.push(PublicationLatency {
                ordinal: change.ordinal,
                source_type: ["Price", "Variant", "Product"][change.kind],
                nanos: now
                    .duration_since(change.offered_at)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64,
                offered_ns: observations::active().map(|o|o.at(change.offered_at)),
                published_ns: observations::active().map(|o|o.at(now)),
            });
            if let Some(o) = observations::active() {
                let nanos=now.duration_since(change.offered_at).as_nanos() as u64;
                if nanos>=observations::PUBLICATION_THRESHOLD_NS {o.count("slow_publications",1);}
                o.event("publication",o.entity_sampled(&input.entity)||nanos>=observations::PUBLICATION_THRESHOLD_NS,||serde_json::json!({
                    "ordinal":change.ordinal,"chain":index,"source_type":(["Price","Variant","Product"][change.kind]),
                    "input":input.id,"entity":input.entity,"offered_ns":o.at(change.offered_at),"published_ns":o.at(now),"latency_ns":nanos}));
            }
            false
        });
        Ok(self.tick + 1)
    }
    fn debt(&self) -> Debt {
        let mut debt = Debt::default();
        for i in 0..self.versions.len() {
            let price = self.versions[i][0] - self.price[i];
            let product = (0..3)
                .map(|j| self.versions[i][j] - self.product[i][j])
                .sum::<u64>();
            debt.stale_outputs += usize::from(price > 0) + usize::from(product > 0);
            debt.price_stale_outputs += usize::from(price > 0);
            debt.product_stale_outputs += usize::from(product > 0);
            debt.missing_versions += price + product;
            for since in [self.dirty_price[i], self.dirty_product[i]]
                .into_iter()
                .flatten()
            {
                debt.oldest_dirty_seconds =
                    debt.oldest_dirty_seconds.max(since.elapsed().as_secs_f64());
            }
        }
        debt
    }
}
#[derive(Default, Serialize)]
struct Debt {
    stale_outputs: usize,
    price_stale_outputs: usize,
    product_stale_outputs: usize,
    missing_versions: u64,
    oldest_dirty_seconds: f64,
}
fn entity(kind: usize, i: usize) -> EntityRef {
    let (ty, prefix) = match kind {
        0 => ("Price", "price"),
        1 => ("Variant", "variant"),
        _ => ("Product", "product"),
    };
    commerce_entity(ty, format!("{prefix}-{i:08}"))
}
fn index(entity: &EntityRef) -> Result<usize> {
    entity
        .entity_id
        .rsplit('-')
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Invalid("entity identity".into()))
}
async fn execute(
    batch: Assignment,
    worker: WorkerHandle,
    source: Arc<Mutex<State>>,
    stats: Arc<Stats>,
) -> Result<()> {
    let active = stats.worker_active.fetch_add(1, Ordering::SeqCst) + 1;
    stats.worker_peak.fetch_max(active, Ordering::SeqCst);
    struct Guard(Arc<Stats>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.worker_active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let _guard = Guard(stats.clone());
    let mut pending = Vec::new();
    for assigned in batch.inputs {
        let input = assigned.task;
        let start = Instant::now();
        let result = match &input.kind {
            WorkKind::Resolve { rule, .. } => {
                let i = index(&input.entity)?;
                let target = match rule.id.as_str() {
                    "price-variant" => entity(1, i),
                    "variant-product" => entity(2, i),
                    _ => return Err(Error::Invalid("unknown rule".into())),
                };
                stats.resolves.fetch_add(1, Ordering::Relaxed);
                stats.resolve_by_rule[usize::from(rule.id == "variant-product")]
                    .fetch_add(1, Ordering::Relaxed);
                TaskResult::Resolution {
                    task_id: input.id,
                    page: ResolutionPage {
                        targets: vec![Target {
                            entity: target,
                            metadata: Metadata::new(),
                        }],
                        continuation: None,
                    },
                }
            }
            WorkKind::Refresh { .. } => {
                let covered_through = source.lock().unwrap().publish(&input)?;
                stats.refreshes.fetch_add(1, Ordering::Relaxed);
                if let WorkKind::Refresh { subscription } = &input.kind {
                    stats.refresh_by_view[usize::from(subscription.id == "s-product")]
                        .fetch_add(1, Ordering::Relaxed);
                }
                TaskResult::Refresh {
                    task_id: input.id,
                    covered_through,
                }
            }
        };
        stats.worker.record(start.elapsed());
        stats.callbacks.fetch_add(1, Ordering::Relaxed);
        pending.push(result);
    }
    let submission_id = uuid::Uuid::new_v4().to_string();
    let mut completed = std::collections::BTreeSet::new();
    let start = Instant::now();
    let mut status = worker.submit_results(&submission_id, pending).await?;
    stats.apply.record(start.elapsed());
    for _ in 0..100000 {
        for acknowledgement in &status.inputs {
            match acknowledgement.state {
                InputAck::Complete if completed.insert(acknowledgement.input_id.clone()) => {
                    stats.inputs.fetch_add(1, Ordering::Relaxed);
                }
                InputAck::Continue { .. } => {
                    return Err(Error::Invalid("unexpected pagination".into()));
                }
                _ => {}
            }
        }
        if status.is_complete() {
            worker.acknowledge_submission(&submission_id).await?;
            return Ok(());
        }
        tokio::task::yield_now().await;
        let start = Instant::now();
        status = worker.retry_submission(&submission_id).await?;
        stats.apply.record(start.elapsed());
    }
    Err(Error::Backend("result retry budget".into()))
}
struct FreeTaskSlotWait<'a> {
    stats: &'a Stats,
    slots: usize,
    started: Instant,
}
impl Drop for FreeTaskSlotWait<'_> {
    fn drop(&mut self) {
        let nanos = self
            .started
            .elapsed()
            .as_nanos()
            .saturating_mul(self.slots as u128)
            .min(u64::MAX as u128) as u64;
        self.stats
            .free_task_slot_wait_nanos
            .fetch_add(nanos, Ordering::Relaxed);
    }
}
async fn drive(
    handle: CoordinatorHandle,
    source: Arc<Mutex<State>>,
    stats: Arc<Stats>,
    stop: Arc<AtomicBool>,
    options: LoadOptions,
) -> Result<()> {
    let mut jobs = JoinSet::new();
    let worker = handle.worker();
    let mut notifications = handle.ready_notifications();
    let mut last_progress = Instant::now();
    loop {
        notifications.borrow_and_update();
        while jobs.len() < 4 {
            let start = Instant::now();
            let batch = {
                let _wait = FreeTaskSlotWait {
                    stats: &stats,
                    slots: 4 - jobs.len(),
                    started: Instant::now(),
                };
                if options.ready_queue {
                    worker.take_ready().await?
                } else {
                    worker
                        .request_work(WorkRequest::Batches {
                            now: u64::MAX,
                            limit: 1,
                            max_inputs: 32,
                            max_bytes: 1024 * 1024,
                        })
                        .await?
                        .assignments
                        .into_iter()
                        .next()
                }
            };
            stats.selection.record(start.elapsed());
            let Some(batch) = batch else {
                break;
            };
            stats.tasks.fetch_add(1, Ordering::Relaxed);
            let h = worker.clone();
            let s = source.clone();
            let t = stats.clone();
            jobs.spawn(async move { execute(batch, h, s, t).await });
        }
        let _wait = FreeTaskSlotWait {
            stats: &stats,
            slots: 4 - jobs.len(),
            started: Instant::now(),
        };
        if jobs.is_empty() {
            handle.reconcile().await?;
            if stop.load(Ordering::SeqCst) && handle.is_idle().await? {
                return Ok(());
            }
            if last_progress.elapsed() > Duration::from_secs(180) {
                return Err(Error::Backend("driver progress timeout".into()));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        } else {
            tokio::select! {
                result = jobs.join_next() => { result.expect("job present")??; }
                changed = notifications.changed(), if options.ready_queue && jobs.len() < 4 => {
                    changed.map_err(|_| Error::Backend("ready queue closed".into()))?;
                    continue;
                }
            }
            last_progress = Instant::now();
            while let Some(result) = jobs.try_join_next() {
                result??;
            }
        }
    }
}
#[derive(Serialize)]
struct Sample {
    seconds: f64,
    free_task_slot_wait_seconds: f64,
    offered: u64,
    enqueued: u64,
    started: u64,
    acked: u64,
    dropped: u64,
    backlog: u64,
    debt: Debt,
    completed_inputs: u64,
    worker_callbacks: u64,
}
fn sample(start: Instant, stats: &Stats, source: &Mutex<State>) -> Sample {
    let enqueued = stats.enqueued.load(Ordering::Relaxed);
    let acked = stats.acked.load(Ordering::Relaxed);
    Sample {
        seconds: start.elapsed().as_secs_f64(),
        free_task_slot_wait_seconds: stats.free_task_slot_wait_nanos.load(Ordering::Relaxed) as f64
            / 1e9,
        offered: stats.offered.load(Ordering::Relaxed),
        enqueued,
        started: stats.started.load(Ordering::Relaxed),
        acked,
        dropped: stats.dropped.load(Ordering::Relaxed),
        backlog: enqueued.saturating_sub(acked),
        debt: source.lock().unwrap().debt(),
        completed_inputs: stats.inputs.load(Ordering::Relaxed),
        worker_callbacks: stats.callbacks.load(Ordering::Relaxed),
    }
}
fn arg(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}
fn process_snapshot() -> serde_json::Value {
    // Linux counters remain in ticks; the runner records getconf CLK_TCK.
    let stat = std::fs::read_to_string("/proc/self/stat").ok();
    let fields = stat
        .as_deref()
        .and_then(|s| s.rsplit_once(')'))
        .map(|(_, s)| s.split_whitespace().collect::<Vec<_>>());
    let status = std::fs::read_to_string("/proc/self/status").ok();
    serde_json::json!({"at_ns":observations::active().map(|o|o.now()),
        "user_ticks":fields.as_ref().and_then(|f|f.get(11)).and_then(|s|s.parse::<u64>().ok()),
        "system_ticks":fields.as_ref().and_then(|f|f.get(12)).and_then(|s|s.parse::<u64>().ok()),
        "rss_kib":status.as_deref().and_then(|s|s.lines().find(|l|l.starts_with("VmRSS:"))).and_then(|l|l.split_whitespace().nth(1)).and_then(|s|s.parse::<u64>().ok())})
}
fn export_observations(file: &mut BufWriter<std::fs::File>) -> Result<()> {
    if let Some(o) = observations::active() {
        for event in o.take_events() {
            writeln!(file, "{}", event)?;
        }
        file.flush()?;
    }
    Ok(())
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    if arg("RIPPLE_LOAD_OBSERVATIONS", 0) != 0 {
        observations::enable(arg("RIPPLE_LOAD_OBSERVATION_STRIDE", 128));
    }
    let process_start = process_snapshot();
    let options = LoadOptions::from_env()?;
    let rate = arg("RIPPLE_LOAD_RATE", 400);
    let seconds = arg("RIPPLE_LOAD_SECONDS", 20);
    let products = arg("RIPPLE_LOAD_PRODUCTS", 1024) as usize;
    if products.is_multiple_of(3) {
        return Err(Error::Invalid(
            "product count must be coprime with three for this generator".into(),
        ));
    }
    options.validate(products)?;
    let total = rate
        .checked_mul(seconds)
        .ok_or_else(|| Error::Invalid("load volume overflow".into()))?;
    let trace = Arc::new(options.trace(
        usize::try_from(total).map_err(|_| Error::Invalid("load trace too large".into()))?,
        products,
    ));
    let operations = arg("RIPPLE_LOAD_OPERATIONS", 16) as usize;
    let parallelism = arg("RIPPLE_LOAD_INGRESS", 64) as usize;
    let policy_name = std::env::var("RIPPLE_LOAD_POLICY").unwrap_or_else(|_| "round-robin".into());
    let policy = match policy_name.as_str() {
        "round-robin" => SchedulingPolicy::RoundRobin,
        "max-latency" => SchedulingPolicy::MaxLatency,
        _ => {
            return Err(Error::Invalid(
                "RIPPLE_LOAD_POLICY must be round-robin or max-latency".into(),
            ));
        }
    };
    if rate == 0 || seconds == 0 || products == 0 || parallelism == 0 {
        return Err(Error::Invalid("positive load settings required".into()));
    }
    let dir = PathBuf::from(
        std::env::var("RIPPLE_LOAD_DIR").unwrap_or_else(|_| "/tmp/ripple-sustained".into()),
    );
    if dir.join("backend").exists() {
        return Err(Error::Invalid(
            "load test requires a fresh artifact/backend directory".into(),
        ));
    }
    tokio::fs::create_dir_all(&dir).await?;
    let mut observation_file =
        BufWriter::new(std::fs::File::create(dir.join("observation-events.jsonl"))?);
    let backend = SqliteFileBackend::new(dir.join("backend"));
    let handles = backend.open().await?;
    let storage_timings = arg("RIPPLE_LOAD_STORAGE_TIMINGS", 0) != 0;
    if let Some(diagnostics) = &handles.diagnostics {
        diagnostics.enable_storage_timings(storage_timings);
    }
    let native = Arc::new(Telemetry::default());
    let logical = Arc::new(Telemetry::default());
    let raw: Arc<dyn CoordinationStore> =
        Arc::new(TimedStore::new(handles.store.clone(), native.clone()));
    let raw = if options.portable_reads {
        Arc::new(PortableReads(raw)) as Arc<dyn CoordinationStore>
    } else {
        raw
    };
    let store = BatchedStore::new(raw, 64)?;
    let journal = BatchedJournal::new(
        Arc::new(TimedJournal::new(handles.journal.clone(), native.clone())),
        64,
    )?;
    let mut config = commerce_configuration();
    for project in &mut config.projects {
        for subscription in &mut project.subscriptions {
            subscription.view.stability_period = 0;
        }
    }
    let owner = controls::open_owner(
        options.checkpointed,
        Arc::new(TimedStore::new(Arc::new(store.clone()), logical.clone())),
        Arc::new(TimedJournal::new(
            Arc::new(journal.clone()),
            logical.clone(),
        )),
        config.clone(),
        ConcurrentOptions {
            max_operations: operations,
            mailbox_capacity: 128,
        },
        policy,
    )
    .await?;
    let handle = owner.handle();
    if options.ready_queue {
        handle
            .configure_ready_queue(
                u64::MAX,
                ripple_views::ready::ReadyQueueOptions {
                    discovery_cache: (arg("RIPPLE_LOAD_CACHE", 0) != 0).then(Default::default),
                    ..Default::default()
                },
            )
            .await?;
    }
    let mut trace_file = std::fs::File::create(dir.join("workload-trace.jsonl"))?;
    for (ordinal, (kind, index)) in trace.iter().enumerate() {
        writeln!(
            trace_file,
            "{}",
            serde_json::json!({"ordinal":ordinal,"source_type":(["Price","Variant","Product"][*kind]),"entity_index":index})
        )?;
    }
    drop(trace_file);
    let trace_crc32 = format!(
        "{:08x}",
        crc32fast::hash(&std::fs::read(dir.join("workload-trace.jsonl"))?)
    );
    let mut state = State::new(products);
    state.trace = trace.clone();
    let source = Arc::new(Mutex::new(state));
    let boot_stats = Arc::new(Stats::default());
    let boot_stop = Arc::new(AtomicBool::new(false));
    let boot = tokio::spawn(drive(
        handle.clone(),
        source.clone(),
        boot_stats,
        boot_stop.clone(),
        options,
    ));
    let mut jobs = JoinSet::new();
    for i in 0..products {
        if jobs.len() >= parallelism {
            jobs.join_next().await.unwrap()??;
        }
        let h = handle.clone();
        jobs.spawn(async move {
            h.ingest(Change {
                entity: entity(0, i),
                changed_at: 1,
                metadata: Metadata::new(),
            })
            .await
        });
    }
    while let Some(result) = jobs.join_next().await {
        result??;
    }
    boot_stop.store(true, Ordering::SeqCst);
    boot.await??;
    if source.lock().unwrap().debt().missing_versions != 0 {
        return Err(Error::Invalid("bootstrap oracle".into()));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match handle.reset_metrics().await {
                Err(Error::Invalid(message))
                    if message == "cannot reset metrics while operations are active" =>
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                result => return result,
            }
        }
    })
    .await
    .map_err(|_| Error::Backend("metric reset quiescence timeout".into()))??;
    let ready_before = handle.snapshot().await?.ready_queue;
    let native_before = native.snapshot();
    let logical_before = logical.snapshot();
    let writes_before = if let Some(d) = &handles.diagnostics {
        Some(d.write_metrics().await?)
    } else {
        None
    };
    export_observations(&mut observation_file)?;
    let observations_before = observations::active().map(|o| o.snapshot());
    let process_before = process_snapshot();
    let stats = Arc::new(Stats::default());
    let stop = Arc::new(AtomicBool::new(false));
    let driver = tokio::spawn(drive(
        handle.clone(),
        source.clone(),
        stats.clone(),
        stop.clone(),
        options,
    ));
    let (tx, mut rx) = mpsc::channel::<(u64, Instant)>(4096);
    let ingest_stats = stats.clone();
    let ingest_handle = handle.clone();
    let ingest_source = source.clone();
    let ingress_trace = trace.clone();
    let dispatcher = tokio::spawn(async move {
        let mut jobs = JoinSet::new();
        while let Some((ordinal, offered_at)) = rx.recv().await {
            if jobs.len() >= parallelism {
                jobs.join_next().await.unwrap()??;
            }
            let h = ingest_handle.clone();
            let s = ingest_source.clone();
            let t = ingest_stats.clone();
            let kind = ingress_trace[ordinal as usize].0;
            jobs.spawn(async move {
                t.started.fetch_add(1, Ordering::Relaxed);
                t.ingest_active.fetch_add(1, Ordering::Relaxed);
                let change = s.lock().unwrap().change(ordinal, offered_at);
                let start = Instant::now();
                let result = h.ingest(change).await;
                t.ingest.record(start.elapsed());
                t.ingest_active.fetch_sub(1, Ordering::Relaxed);
                result?;
                t.acked.fetch_add(1, Ordering::Relaxed);
                t.ingest_by_type[kind].fetch_add(1, Ordering::Relaxed);
                Ok::<_, Error>(())
            });
        }
        while let Some(result) = jobs.join_next().await {
            result??;
        }
        Ok::<_, Error>(())
    });
    let start = Instant::now();
    let mut actual_offers = BufWriter::new(std::fs::File::create(dir.join("actual-offers.jsonl"))?);
    let mut rows = std::fs::File::create(dir.join("samples.jsonl"))?;
    let mut ordinal = 0;
    let mut next_sample = 1.0;
    let mut samples = Vec::new();
    while ordinal < total {
        let due = ((start.elapsed().as_secs_f64() * rate as f64) as u64).min(total);
        while ordinal < due {
            stats.offered.fetch_add(1, Ordering::Relaxed);
            let offered_at = Instant::now();
            writeln!(
                actual_offers,
                "{}",
                serde_json::json!({"ordinal":ordinal,"arrival_ns":offered_at.duration_since(start).as_nanos(),
                "run_ns":observations::active().map(|o|o.at(offered_at))})
            )?;
            match tx.try_send((ordinal, offered_at)) {
                Ok(()) => {
                    stats.enqueued.fetch_add(1, Ordering::Relaxed);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    stats.dropped.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => return Err(Error::Backend("ingress dispatcher closed".into())),
            }
            ordinal += 1;
        }
        if start.elapsed().as_secs_f64() >= next_sample {
            let row = sample(start, &stats, &source);
            let observed_at = Instant::now();
            let queue = handle.snapshot().await?.ready_queue;
            stats.observer_snapshot.record(observed_at.elapsed());
            writeln!(
                rows,
                "{}",
                serde_json::json!({"sample":&row,"ready_queue":queue,"observations":observations::active().map(|o|o.snapshot()),"process":process_snapshot(),"native":native.snapshot().delta(&native_before),"logical":logical.snapshot().delta(&logical_before),"phases":{"ingestion":stats.ingest.snapshot(),"task_acquisition":stats.selection.snapshot(),"observer_snapshot":stats.observer_snapshot.snapshot(),"application":stats.apply.snapshot()}})
            )?;
            rows.flush()?;
            export_observations(&mut observation_file)?;
            samples.push(row);
            next_sample += 1.0;
        }
        if driver.is_finished() {
            return Err(Error::Backend(
                "worker driver stopped during arrivals".into(),
            ));
        }
        if ordinal < total {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let at_stop = sample(start, &stats, &source);
    let phases_at_stop = serde_json::json!({"ingestion":stats.ingest.snapshot(),"task_acquisition":stats.selection.snapshot(),"observer_snapshot":stats.observer_snapshot.snapshot(),"result_application":stats.apply.snapshot(),"worker_callbacks":stats.worker.snapshot()});
    let stop_snapshot = handle.snapshot().await?;
    let owner_at_stop = stop_snapshot.metrics;
    let ready_at_stop = stop_snapshot.ready_queue;
    let native_at_stop = native.snapshot().delta(&native_before);
    let logical_at_stop = logical.snapshot().delta(&logical_before);
    actual_offers.flush()?;
    let observations_at_stop = observations::active().map(|o| o.snapshot());
    let process_at_stop = process_snapshot();
    let writes_at_stop = if let Some(d) = &handles.diagnostics {
        Some(d.write_metrics().await?)
    } else {
        None
    };
    drop(tx);
    tokio::time::timeout(Duration::from_secs(120), dispatcher)
        .await
        .map_err(|_| Error::Backend("ingress drain timeout".into()))???;
    stop.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(120), driver)
        .await
        .map_err(|_| Error::Backend("task drain timeout".into()))???;
    let drained = sample(start, &stats, &source);
    if drained.acked != drained.enqueued
        || drained.debt.missing_versions != 0
        || drained.debt.stale_outputs != 0
    {
        return Err(Error::Invalid("final source/output oracle mismatch".into()));
    }
    let publication_latency = {
        let source = source.lock().unwrap();
        if source.publication_latencies.len() as u64 != drained.enqueued
            || source
                .pending_changes
                .iter()
                .any(|pending| !pending.is_empty())
        {
            return Err(Error::Invalid(
                "publication latency accounting mismatch".into(),
            ));
        }
        let mut rows = std::fs::File::create(dir.join("publication-latencies.jsonl"))?;
        for observation in &source.publication_latencies {
            writeln!(rows, "{}", serde_json::to_string(observation)?)?;
        }
        let all: Vec<_> = source.publication_latencies.iter().collect();
        let mut by_source = serde_json::Map::new();
        for kind in ["Price", "Variant", "Product"] {
            let observations: Vec<_> = all
                .iter()
                .copied()
                .filter(|s| s.source_type == kind)
                .collect();
            by_source.insert(kind.into(), latency_summary(&observations));
        }
        serde_json::json!({"definition":"offered to all affected outputs published; bootstrap excluded; drain included",
            "percentile":"exact nearest rank", "all":latency_summary(&all), "by_source_type":by_source})
    };
    let native_final = native.snapshot().delta(&native_before);
    let logical_final = logical.snapshot().delta(&logical_before);
    let ready_final = handle.snapshot().await?.ready_queue;
    let observations_after_drain = observations::active().map(|o| o.snapshot());
    let process_after_drain = process_snapshot();
    let metrics = owner.shutdown().await?;
    store.shutdown().await?;
    journal.shutdown().await?;
    let mut engine = if options.checkpointed {
        Engine::open_checkpointed(handles.store.clone(), handles.journal.clone(), config).await?
    } else {
        Engine::open_ephemeral(handles.store.clone(), config).await?
    };
    if !engine.is_idle().await? {
        return Err(Error::Invalid("reopen not idle".into()));
    }
    drop(engine);
    let first = samples.iter().find(|s| s.seconds >= seconds as f64 * 0.25);
    let last = samples.last();
    let trend=first.zip(last).map(|(a,b)|{let span=(b.seconds-a.seconds).max(0.001);serde_json::json!({"ack_per_second":(b.acked-a.acked) as f64/span,"ingress_backlog_growth_per_second":(b.backlog as f64-a.backlog as f64)/span,"missing_version_growth_per_second":(b.debt.missing_versions as f64-a.debt.missing_versions as f64)/span,"oldest_dirty_growth_seconds_per_second":(b.debt.oldest_dirty_seconds-a.debt.oldest_dirty_seconds)/span})});
    let writes_after = if let Some(d) = &handles.diagnostics {
        Some(d.write_metrics().await?)
    } else {
        None
    };
    let summary = serde_json::json!({"rate":rate,"duration_seconds":seconds,"products":products,"entity_keyspace":products*3,"worker_slots":4,"worker_delay_ms":0,"entities_per_task_cap":32,"coordinator_operations":operations,"ingress_parallelism":parallelism,"queue_capacity":4096,"at_arrival_stop":at_stop,"after_drain":drained,"drain_seconds":drained.seconds-at_stop.seconds,"trend":trend,"oracle_verified":true,"native_during_arrivals":native_at_stop,"logical_during_arrivals":logical_at_stop,"native_including_drain":native_final,"logical_including_drain":logical_final,"owner_during_arrivals":owner_at_stop,"owner_including_drain":metrics,"phases_during_arrivals":phases_at_stop,"phases":{"ingestion":stats.ingest.snapshot(),"task_acquisition":stats.selection.snapshot(),"observer_snapshot":stats.observer_snapshot.snapshot(),"result_application":stats.apply.snapshot(),"worker_callbacks":stats.worker.snapshot()},"completed_inputs":stats.inputs.load(Ordering::Relaxed),"admitted_tasks":stats.tasks.load(Ordering::Relaxed),"resolver_by_rule":stats.resolve_by_rule.each_ref().map(|c|c.load(Ordering::Relaxed)),"refresh_by_view":stats.refresh_by_view.each_ref().map(|c|c.load(Ordering::Relaxed)),"resolver_callbacks":stats.resolves.load(Ordering::Relaxed),"refresh_callbacks":stats.refreshes.load(Ordering::Relaxed),"worker_peak":stats.worker_peak.load(Ordering::SeqCst),"acknowledged_by_source_type":stats.ingest_by_type.each_ref().map(|c|c.load(Ordering::Relaxed)),"write_metrics_before":writes_before,"write_metrics_after":writes_after});
    let summary = {
        let mut summary = summary;
        summary["worker_protocol"] = serde_json::json!("assignments-and-submission-receipts-v1");
        summary["observations_before_arrivals"] = serde_json::json!(observations_before);
        summary["observations_at_arrival_stop"] = serde_json::json!(observations_at_stop);
        summary["observations_after_drain"] = serde_json::json!(observations_after_drain);
        summary["observations_after_reopen"] =
            serde_json::json!(observations::active().map(|o| o.snapshot()));
        summary["process_phases"] = serde_json::json!({"start":process_start,"before_arrivals":process_before,"arrival_stop":process_at_stop,"after_drain":process_after_drain,"after_reopen":process_snapshot()});
        summary["write_metrics_at_arrival_stop"] = serde_json::json!(writes_at_stop);
        summary["storage_timings_enabled"] = serde_json::json!(storage_timings);
        summary["discovery_cache_enabled"] =
            serde_json::json!(arg("RIPPLE_LOAD_CACHE", 0) != 0 && options.ready_queue);
        summary["policy"] = serde_json::json!(policy_name);
        summary["publication_latency"] = publication_latency;
        summary["execution_mode"] = serde_json::json!(if options.checkpointed {
            "checkpointed"
        } else {
            "ephemeral"
        });
        summary["experiment_controls"] = serde_json::json!(options);
        summary["sqlite_connection_mode"] = serde_json::json!("separated");
        summary["point_read_batching"] = serde_json::json!(true);
        summary["workload_trace_crc32"] = serde_json::json!(trace_crc32);
        summary["workload_trace_definition"] = serde_json::json!(
            "explicit ordered source-type/entity multiset; actual offer timestamps are runtime emission times; no planned-time substitution"
        );
        summary["free_task_slot_wait_seconds"] =
            serde_json::json!(stats.free_task_slot_wait_nanos.load(Ordering::Relaxed) as f64 / 1e9);
        summary["free_task_slot_wait_definition"] = serde_json::json!(
            "sum of free driver task slots times acquisition/passive wait; includes idle/no-demand time; not eligible-work starvation; bootstrap excluded"
        );
        summary["ready_queue_before_arrivals"] = serde_json::json!(ready_before);
        summary["ready_queue_at_arrival_stop"] = serde_json::json!(ready_at_stop);
        summary["ready_queue_after_drain"] = serde_json::json!(ready_final);
        summary["ready_queue_counters"] = serde_json::json!(
            "cumulative owner counters; subtract before_arrivals for measured interval"
        );
        summary
    };
    export_observations(&mut observation_file)?;
    std::fs::write(
        dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    println!("{summary}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refresh(view: &str) -> Task {
        let subscription = commerce_configuration().projects[0]
            .subscriptions
            .iter()
            .find(|s| s.id == view)
            .unwrap()
            .clone();
        Task {
            id: view.into(),
            entity: entity(if view == "s-price" { 0 } else { 2 }, 0),
            record_lifetime: "test".into(),
            bounds: Bounds::at(1),
            metadata: Metadata::new(),
            kind: WorkKind::Refresh { subscription },
            created_at: 1,
            eligible_at: 1,
        }
    }

    #[test]
    fn publication_latency_requires_every_affected_output_and_counts_coalesced_changes() {
        for price_first in [false, true] {
            let mut state = State::new(1);
            let price = refresh("s-price");
            let product = refresh("s-product");
            state.publish(&price).unwrap();
            state.publish(&product).unwrap();
            assert!(state.publication_latencies.is_empty(), "exclude bootstrap");
            for ordinal in [0, 3, 1] {
                state.change(ordinal, Instant::now() - Duration::from_secs(1));
            }
            state
                .publish(if price_first { &price } else { &product })
                .unwrap();
            assert_eq!(state.publication_latencies.len(), usize::from(!price_first));
            state
                .publish(if price_first { &product } else { &price })
                .unwrap();
            assert_eq!(state.publication_latencies.len(), 3);
            assert!(state.pending_changes[0].is_empty());
            assert!(
                state
                    .publication_latencies
                    .iter()
                    .all(|l| l.nanos >= 1_000_000_000)
            );
            state.publish(&price).unwrap();
            state.publish(&product).unwrap();
            assert_eq!(
                state.publication_latencies.len(),
                3,
                "count each change once"
            );
        }
    }

    #[test]
    fn later_changes_need_new_publication_even_when_previous_change_is_partly_visible() {
        let mut state = State::new(1);
        state.change(0, Instant::now());
        state.publish(&refresh("s-price")).unwrap();
        state.change(3, Instant::now());
        state.publish(&refresh("s-product")).unwrap();
        assert_eq!(state.publication_latencies.len(), 1);
        assert_eq!(state.publication_latencies[0].ordinal, 0);
        state.publish(&refresh("s-price")).unwrap();
        assert_eq!(state.publication_latencies.len(), 2);
        assert_eq!(state.publication_latencies[1].ordinal, 3);
    }

    #[test]
    fn grouped_trace_publication_types_follow_actual_source_not_ordinal_modulo() {
        let mut state = State::new(4);
        state.trace = Arc::new(
            LoadOptions {
                ready_queue: true,
                checkpointed: false,
                portable_reads: false,
                sequence: controls::Sequence::Grouped,
                seed: 1,
            }
            .trace(12, 4),
        );
        for (ordinal, kind) in [(4, "Variant"), (8, "Product"), (0, "Price")] {
            let change = state.change(ordinal, Instant::now());
            assert_eq!(change.entity.entity_type, kind);
            let mut product = refresh("s-product");
            product.entity.entity_id = change.entity.entity_id.clone();
            state.publish(&product).unwrap();
            if kind == "Price" {
                let mut price = refresh("s-price");
                price.entity.entity_id = change.entity.entity_id;
                state.publish(&price).unwrap();
            }
            let observation = state.publication_latencies.last().unwrap();
            assert_eq!(observation.ordinal, ordinal);
            assert_eq!(observation.source_type, kind);
        }
    }

    #[test]
    fn latency_statistics_use_exact_nearest_rank_including_empty_input() {
        let observations: Vec<_> = (1..=20)
            .rev()
            .map(|n| PublicationLatency {
                ordinal: n,
                source_type: "Price",
                nanos: n * 1_000_000,
                offered_ns: None,
                published_ns: None,
            })
            .collect();
        let summary = latency_summary(&observations.iter().collect::<Vec<_>>());
        assert_eq!(
            summary,
            serde_json::json!({"count":20,"min_ms":1.0,"max_ms":20.0,"avg_ms":10.5,"p50_ms":10.0,"p95_ms":19.0,"p99_ms":20.0})
        );
        assert_eq!(latency_summary(&[])["count"], 0);
        assert!(latency_summary(&[])["p95_ms"].is_null());
    }
}
