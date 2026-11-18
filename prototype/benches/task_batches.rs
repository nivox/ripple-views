//! Durable multi-entity task ownership at a fixed four worker slots.
//!
//! Workers execute each task's entity callbacks sequentially, with no synthetic
//! processing delay. Every measured run checks its complete commerce outputs
//! and the journal's per-input completion responsibility after timing ends.
use ripple_views::{
    Error, Journal, JournalEvent, Result, Task, WorkKind,
    scenario::{
        BackendFactory, BackendWriteMetrics, BatchCoordinatorMode, BatchRunOptions, BatchRunReport,
        BatchScenarioRunner, FixtureWorkers, OutputKey, PublishedDocument, SqliteFileBackend,
        SqliteMemoryBackend, commerce_entity, commerce_scenario,
    },
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    time::Instant,
};

const WORKERS: usize = 4;

fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::Invalid(message.into()))
}

fn positive(name: &str, fallback: usize) -> Result<usize> {
    let value = std::env::var(name).unwrap_or_else(|_| fallback.to_string());
    value
        .parse()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::Invalid(format!("{name} must be positive")))
}

fn sizes(name: &str, fallback: &str, maximum: usize) -> Result<Vec<usize>> {
    let value = std::env::var(name).unwrap_or_else(|_| fallback.into());
    let mut values = value
        .split(',')
        .map(|part| {
            part.trim()
                .parse::<usize>()
                .ok()
                .filter(|value| *value > 0 && *value <= maximum)
                .ok_or_else(|| Error::Invalid(format!("{name} values must be in 1..={maximum}")))
        })
        .collect::<Result<Vec<_>>>()?;
    values.sort_unstable();
    values.dedup();
    if values.is_empty() {
        return invalid(format!("{name} must not be empty"));
    }
    Ok(values)
}

#[derive(Clone, Copy)]
enum Mode {
    Sequential,
    Concurrent(usize),
}
impl Mode {
    fn configuration(self) -> BatchCoordinatorMode {
        match self {
            Self::Sequential => BatchCoordinatorMode::Sequential,
            Self::Concurrent(operations) => BatchCoordinatorMode::Concurrent { operations },
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Sequential => "sequential",
            Self::Concurrent(_) => "concurrent",
        }
    }
    fn operations(self) -> usize {
        match self {
            Self::Sequential => 1,
            Self::Concurrent(operations) => operations,
        }
    }
}

fn modes() -> Result<Vec<Mode>> {
    let value = std::env::var("RIPPLE_TASK_BENCH_MODES")
        .unwrap_or_else(|_| "sequential,concurrent:1,concurrent:4,concurrent:16".into());
    value
        .split(',')
        .map(|part| {
            let part = part.trim();
            if part == "sequential" {
                return Ok(Mode::Sequential);
            }
            let operations = part
                .strip_prefix("concurrent:")
                .and_then(|part| part.parse::<usize>().ok())
                .filter(|value| (1..=1024).contains(value))
                .ok_or_else(|| {
                    Error::Invalid(
                        "RIPPLE_TASK_BENCH_MODES accepts sequential,concurrent:N (N=1..1024)"
                            .into(),
                    )
                })?;
            Ok(Mode::Concurrent(operations))
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Arrival {
    Preload,
    Offered(u64),
}
fn arrivals() -> Result<Vec<Arrival>> {
    std::env::var("RIPPLE_TASK_BENCH_ARRIVALS")
        .unwrap_or_else(|_| "preload".into())
        .split(',')
        .map(|part| {
            let part = part.trim();
            if part == "preload" {
                return Ok(Arrival::Preload);
            }
            part.parse().map(Arrival::Offered).map_err(|_| {
                Error::Invalid(
                    "RIPPLE_TASK_BENCH_ARRIVALS accepts preload or an offered rate (0=burst)"
                        .into(),
                )
            })
        })
        .collect()
}

async fn verify_outputs(workers: &FixtureWorkers, products: usize) -> Result<()> {
    let mut expected = BTreeMap::new();
    for index in 0..products {
        for (entity, subscription_id, view_id, value) in [
            (
                commerce_entity("Price", format!("price-{index:08}")),
                "s-price",
                "prices",
                json!([{ "centAmount": index + 100 }]),
            ),
            (
                commerce_entity("Product", format!("product-{index:08}")),
                "s-product",
                "products",
                json!([{ "name": format!("Product {index}") }, { "sku": format!("sku-{index}") },
                    { "centAmount": index + 100 }]),
            ),
        ] {
            expected.insert(
                OutputKey {
                    entity,
                    subscription_id: subscription_id.into(),
                    view_id: view_id.into(),
                    definition_version: 1,
                },
                PublishedDocument {
                    covered_through: 100,
                    value,
                },
            );
        }
    }
    if workers.outputs().await != expected {
        return invalid("task benchmark full commerce output/identity/coverage oracle failed");
    }
    Ok(())
}

#[derive(Default, Serialize)]
struct JournalSummary {
    records: u64,
    task_creation_records: usize,
    multi_entity_task_records: usize,
    legacy_single_input_records: usize,
    admitted_inputs: usize,
    completed_inputs: usize,
    reconciled_inputs: usize,
    max_task_json_bytes: usize,
    total_task_json_bytes: u64,
    input_histogram: BTreeMap<usize, usize>,
}

fn compatible(left: &Task, right: &Task) -> bool {
    left.entity.project_id == right.entity.project_id
        && left.entity.incarnation_id == right.entity.incarnation_id
        && left.entity.source_system == right.entity.source_system
        && left.entity.entity_type == right.entity.entity_type
        && match (&left.kind, &right.kind) {
            (WorkKind::Resolve { rule: left, .. }, WorkKind::Resolve { rule: right, .. }) => {
                left == right
            }
            (
                WorkKind::Refresh { subscription: left },
                WorkKind::Refresh {
                    subscription: right,
                },
            ) => left == right,
            _ => false,
        }
}

async fn inspect_journal(
    journal: &dyn Journal,
    max_inputs: usize,
    max_task_bytes: usize,
    expected_inputs: usize,
) -> Result<JournalSummary> {
    let mut summary = JournalSummary::default();
    let mut created = BTreeSet::new();
    let mut completed = BTreeSet::new();
    let mut reconciled = BTreeSet::new();
    let mut groups = BTreeSet::new();
    let mut offset = 0;
    loop {
        let page = journal.read(offset, 64).await?;
        if page.entries.is_empty() {
            break;
        }
        if page.next_offset <= offset {
            return invalid("benchmark journal cursor did not advance");
        }
        offset = page.next_offset;
        for entry in page.entries {
            summary.records += 1;
            let inputs = match entry.event {
                JournalEvent::Initialized { .. } => continue,
                JournalEvent::TaskCreated(task) => {
                    summary.legacy_single_input_records += 1;
                    vec![task]
                }
                JournalEvent::TaskBatchCreated(batch) => {
                    let bytes = serde_json::to_vec(&batch)?.len();
                    if bytes > max_task_bytes {
                        return invalid("durable task exceeds requested byte bound");
                    }
                    summary.max_task_json_bytes = summary.max_task_json_bytes.max(bytes);
                    summary.total_task_json_bytes += bytes as u64;
                    if !groups.insert(batch.id) {
                        return invalid("duplicate durable task batch identity");
                    }
                    if batch.inputs.len() > 1 {
                        summary.multi_entity_task_records += 1;
                    }
                    batch.inputs
                }
                JournalEvent::InputProgress { task_id, .. } => {
                    if !created.contains(&task_id) || completed.contains(&task_id) {
                        return invalid("benchmark journal has progress for a nonlive input");
                    }
                    continue;
                }
                JournalEvent::InputCompleted { task_id, .. } => {
                    if !created.contains(&task_id) || !completed.insert(task_id) {
                        return invalid("benchmark journal has unknown/repeated input completion");
                    }
                    summary.completed_inputs += 1;
                    continue;
                }
                JournalEvent::Reconciled { task_id } => {
                    if !completed.contains(&task_id) || !reconciled.insert(task_id) {
                        return invalid("benchmark journal has unknown/repeated reconciliation");
                    }
                    summary.reconciled_inputs += 1;
                    continue;
                }
            };
            if inputs.is_empty() || inputs.len() > max_inputs {
                return invalid("durable task exceeds requested input bound");
            }
            let mut entities = BTreeSet::new();
            for input in &inputs {
                if !compatible(&inputs[0], input)
                    || !entities.insert(input.entity.clone())
                    || !created.insert(input.id.clone())
                    || input.bounds != ripple_views::Bounds::at(10)
                {
                    return invalid(
                        "benchmark task has incompatible/duplicate inputs or changed bounds",
                    );
                }
            }
            summary.task_creation_records += 1;
            summary.admitted_inputs += inputs.len();
            *summary.input_histogram.entry(inputs.len()).or_default() += 1;
        }
    }
    if created != completed || completed != reconciled || created.len() != expected_inputs {
        return invalid("benchmark left unfinished or unreconciled logical inputs");
    }
    if summary.records != journal.len().await? {
        return invalid("journal inspection count mismatch");
    }
    Ok(summary)
}

fn verify_report(
    report: &BatchRunReport,
    journal: &JournalSummary,
    expected: usize,
    max_inputs: usize,
) -> Result<()> {
    if report.completed_inputs != expected
        || report.admitted_inputs != expected
        || report.admitted_batches != journal.task_creation_records
        || report.completed_batches != journal.task_creation_records
        || report.batch_input_histogram != journal.input_histogram
        || report.max_batch_inputs > max_inputs
        || report.worker_peak == 0
        || report.worker_peak > WORKERS
        || report.entity_execution_peak > WORKERS
        || journal.legacy_single_input_records != 0
    {
        return invalid("task benchmark report/input accounting or four-worker bound failed");
    }
    Ok(())
}

fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator != 0).then(|| numerator as f64 / denominator as f64)
}

fn write_delta(before: &BackendWriteMetrics, after: &BackendWriteMetrics) -> BackendWriteMetrics {
    BackendWriteMetrics {
        sqlite_timings: after
            .sqlite_timings
            .as_ref()
            .zip(before.sqlite_timings.as_ref())
            .map(|(after, before)| after.delta(before)),
        sqlite_applied_writes: after
            .sqlite_applied_writes
            .saturating_sub(before.sqlite_applied_writes),
        sqlite_write_commits: after
            .sqlite_write_commits
            .saturating_sub(before.sqlite_write_commits),
        journal_append_syncs: after
            .journal_append_syncs
            .saturating_sub(before.journal_append_syncs),
        journal_append_calls: after
            .journal_append_calls
            .zip(before.journal_append_calls)
            .map(|(after, before)| after.saturating_sub(before)),
        journal_entries_appended: after
            .journal_entries_appended
            .zip(before.journal_entries_appended)
            .map(|(after, before)| after.saturating_sub(before)),
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    if !std::env::args().any(|argument| argument == "--bench") {
        return Ok(());
    }
    let repetitions = positive("RIPPLE_TASK_BENCH_REPETITIONS", 3)?;
    let backlogs = sizes("RIPPLE_TASK_BENCH_BACKLOGS", "64,512", usize::MAX / 32)?;
    let input_limits = sizes("RIPPLE_TASK_BENCH_INPUTS", "1,8,32,128", 256)?;
    let ingest_parallelism = positive("RIPPLE_TASK_BENCH_INGEST_PARALLELISM", 16)?;
    if ingest_parallelism > 1024 {
        return invalid("ingest parallelism exceeds 1024");
    }
    let task_bytes = positive("RIPPLE_TASK_BENCH_TASK_BYTES", 1024 * 1024)?;
    let modes = modes()?;
    let arrivals = arrivals()?;
    let profiles: Vec<_> = std::env::var("RIPPLE_TASK_BENCH_BACKENDS")
        .unwrap_or_else(|_| "memory,file".into())
        .split(',')
        .map(|part| part.trim().to_owned())
        .collect();
    if profiles
        .iter()
        .any(|profile| profile != "file" && profile != "memory")
    {
        return invalid("RIPPLE_TASK_BENCH_BACKENDS accepts memory,file");
    }
    let revision =
        std::env::var("RIPPLE_TASK_BENCH_REVISION").unwrap_or_else(|_| "multi-entity-tasks".into());
    let mut output = std::env::var_os("RIPPLE_TASK_BENCH_OUTPUT")
        .map(std::fs::File::create)
        .transpose()?;
    for repetition in 0..repetitions {
        for profile in &profiles {
            for &products in &backlogs {
                for &arrival in &arrivals {
                    for &max_inputs in &input_limits {
                        for &mode in &modes {
                            let directory = tempfile::tempdir()?;
                            let backend: Box<dyn BackendFactory> = if profile == "file" {
                                Box::new(SqliteFileBackend::new(directory.path()))
                            } else {
                                Box::new(SqliteMemoryBackend)
                            };
                            let fixture = commerce_scenario(products);
                            let changes = fixture.changes.clone();
                            let startup = Instant::now();
                            let mut runner = BatchScenarioRunner::open_checkpointed(
                                backend.as_ref(),
                                fixture,
                                mode.configuration(),
                            )
                            .await?;
                            let startup_seconds = startup.elapsed().as_secs_f64();
                            let before = if let Some(diagnostics) = &runner.diagnostics {
                                Some(diagnostics.write_metrics().await?)
                            } else {
                                None
                            };
                            let options = BatchRunOptions {
                                ready_queue: None,
                                max_inputs_per_task: max_inputs,
                                max_task_bytes: task_bytes,
                                max_steps: products.saturating_mul(64).saturating_add(4096),
                            };
                            let started = Instant::now();
                            let (report, ingest_seconds) = match arrival {
                                Arrival::Preload => {
                                    let ingest_started = Instant::now();
                                    runner.ingest(changes, ingest_parallelism).await?;
                                    let ingest_seconds = ingest_started.elapsed().as_secs_f64();
                                    (
                                        runner.run_with_options(options).await?,
                                        Some(ingest_seconds),
                                    )
                                }
                                Arrival::Offered(rate) => (
                                    runner
                                        .run_with_arrivals(
                                            changes,
                                            rate,
                                            ingest_parallelism,
                                            options,
                                        )
                                        .await?,
                                    None,
                                ),
                            };
                            let seconds_including_ingest = started.elapsed().as_secs_f64();
                            let workers = runner.workers.clone();
                            let handles = runner.close().await?;
                            // All correctness checks and diagnostic scans are outside timing.
                            verify_outputs(&workers, products).await?;
                            let journal = inspect_journal(
                                handles.journal.as_ref(),
                                max_inputs,
                                task_bytes,
                                products * 4,
                            )
                            .await?;
                            verify_report(&report, &journal, products * 4, max_inputs)?;
                            if matches!(arrival, Arrival::Preload)
                                && max_inputs > 1
                                && products > 1
                                && task_bytes >= 1024 * 1024
                                && journal.multi_entity_task_records == 0
                            {
                                return invalid(
                                    "preloaded benchmark produced no multi-entity tasks",
                                );
                            }
                            if !handles.store.scan_pending(None, 1).await?.is_empty() {
                                return invalid("task benchmark left pending coordination demand");
                            }
                            let after = if let Some(diagnostics) = &handles.diagnostics {
                                Some(diagnostics.write_metrics().await?)
                            } else {
                                None
                            };
                            let writes = before
                                .zip(after)
                                .map(|(before, after)| write_delta(&before, &after));
                            let row = json!({
                                "execution_mode":"checkpointed",
                                "revision":revision,"backend":backend.name(),"repetition":repetition,
                                "coordinator_mode":mode.name(),"coordination_operations":mode.operations(),
                                "worker_slots":WORKERS,"tokio_runtime_threads":WORKERS,"worker_delay_ms":0,
                                "callbacks_within_task":"sequential","task_input_limit":max_inputs,
                                "task_byte_limit":task_bytes,"source_changes":products,"expected_logical_inputs":products*4,
                                "outputs":products*2,"ingestion_parallelism":ingest_parallelism,
                                "workload":match arrival { Arrival::Preload=>"preload-and-drain",Arrival::Offered(_)=>"live-arrivals" },
                                "offered_changes_per_second":match arrival { Arrival::Preload=>None,Arrival::Offered(rate)=>Some(rate) },
                                "startup_seconds":startup_seconds,"ingest_seconds":ingest_seconds,
                                "seconds_including_ingest":seconds_including_ingest,
                                "changes_per_second_including_ingest":products as f64/seconds_including_ingest,
                                "completed_inputs_per_second":report.completed_inputs as f64/report.elapsed_seconds,
                                "completed_batches_per_second":report.completed_batches as f64/report.elapsed_seconds,
                                "mean_inputs_per_batch":journal.admitted_inputs as f64/journal.task_creation_records as f64,
                                "worker_callback_ms_per_input":report.worker_callback_seconds*1000.0/report.completed_inputs as f64,
                                "sqlite_applied_writes_per_commit":writes.as_ref().and_then(|metrics| ratio(metrics.sqlite_applied_writes,metrics.sqlite_write_commits)),
                                "journal_entries_per_sync":writes.as_ref().and_then(|metrics| metrics.journal_entries_appended.and_then(|entries| ratio(entries,metrics.journal_append_syncs))),
                                "write_metrics":writes,"journal":journal,"execution":report,
                                "oracle_verified":true
                            });
                            println!("{row}");
                            if let Some(file) = &mut output {
                                writeln!(file, "{row}")?;
                                file.flush()?;
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
