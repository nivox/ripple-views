//! Repeat the same workload with increasing worker capacity. Coordinator calls
//! can be sequential or concurrent; preserve the mode in saved rows.
use ripple_views::{Error, Result, scenario::*};
use serde_json::json;
use std::{
    io::Write,
    time::{Duration, Instant},
};

fn integer(name: &str, fallback: usize) -> Result<usize> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| Error::Invalid(format!("{name} must be a positive integer"))),
        Err(_) => Ok(fallback),
    }
}

fn parallelism() -> Result<Vec<usize>> {
    let value = std::env::var("RIPPLE_BENCH_PARALLELISM").unwrap_or_else(|_| "1,2,4,8,16".into());
    let mut values = value
        .split(',')
        .map(|part| {
            part.trim()
                .parse::<usize>()
                .map_err(|_| Error::Invalid("invalid RIPPLE_BENCH_PARALLELISM list".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    values.sort_unstable();
    values.dedup();
    if values.is_empty()
        || values.first() == Some(&0)
        || values.last().is_some_and(|value| *value > 1024)
    {
        return Err(Error::Invalid(
            "parallelism must stay within 1..=1024".into(),
        ));
    }
    Ok(values)
}

async fn verify(workers: &FixtureWorkers, products: usize) -> Result<()> {
    let outputs = workers.outputs().await;
    if outputs.len() != products * 2 {
        return Err(Error::Invalid("benchmark output count mismatch".into()));
    }
    for (key, document) in outputs {
        let index = key
            .entity
            .entity_id
            .rsplit('-')
            .next()
            .unwrap_or("")
            .parse::<usize>()
            .map_err(|_| Error::Invalid("unexpected benchmark output identity".into()))?;
        let expected = match key.subscription_id.as_str() {
            "s-price" => json!([{ "centAmount": index + 100 }]),
            "s-product" => json!([{ "name": format!("Product {index}") },
                { "sku": format!("sku-{index}") }, { "centAmount": index + 100 }]),
            _ => return Err(Error::Invalid("unexpected output subscription".into())),
        };
        if document.value != expected || document.covered_through != 100 || index >= products {
            return Err(Error::Invalid(
                "benchmark content/coverage oracle mismatch".into(),
            ));
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    if !std::env::args().any(|argument| argument == "--bench") {
        return Ok(());
    }
    let products = integer("RIPPLE_BENCH_ENTITIES", 128)?;
    let repetitions = integer("RIPPLE_BENCH_REPETITIONS", 3)?;
    let parallelism = parallelism()?;
    let result_batch = integer("RIPPLE_BENCH_RESULT_BATCH", 16)?;
    let revision =
        std::env::var("RIPPLE_BENCH_REVISION").unwrap_or_else(|_| "concurrent-coordinator".into());
    let coordinator_mode =
        std::env::var("RIPPLE_BENCH_COORDINATOR").unwrap_or_else(|_| "concurrent".into());
    if coordinator_mode != "concurrent" && coordinator_mode != "sequential" {
        return Err(Error::Invalid(
            "coordinator must be sequential or concurrent".into(),
        ));
    }
    let coordination_parallelism = integer("RIPPLE_BENCH_COORDINATION_PARALLELISM", 8)?;
    let delay_ms = std::env::var("RIPPLE_BENCH_WORKER_MS")
        .unwrap_or_else(|_| "10".into())
        .parse::<u64>()
        .map_err(|_| {
            Error::Invalid("RIPPLE_BENCH_WORKER_MS must be a nonnegative integer".into())
        })?;
    let profiles = std::env::var("RIPPLE_BENCH_BACKENDS")
        .unwrap_or_else(|_| "memory,file".into())
        .split(',')
        .map(|name| name.trim().to_owned())
        .collect::<Vec<_>>();
    if profiles.is_empty()
        || profiles
            .iter()
            .any(|name| name != "memory" && name != "file")
    {
        return Err(Error::Invalid(
            "RIPPLE_BENCH_BACKENDS accepts memory,file".into(),
        ));
    }
    let mut output = std::env::var_os("RIPPLE_BENCH_OUTPUT")
        .map(std::fs::File::create)
        .transpose()?;
    for repetition in 0..repetitions {
        for profile in &profiles {
            let mut baseline = None;
            for &capacity in &parallelism {
                let directory = tempfile::tempdir()?;
                let backend: Box<dyn BackendFactory> = if profile == "file" {
                    Box::new(SqliteFileBackend::new(directory.path()))
                } else {
                    Box::new(SqliteMemoryBackend)
                };
                let fixture = commerce_scenario(products);
                let configuration = fixture.configuration.clone();
                let changes = fixture.changes.clone();
                let total_started = Instant::now();
                let run_options = RunOptions {
                    parallelism: capacity,
                    result_batch,
                    max_admitted_tasks: 1024,
                    max_steps: products.saturating_mul(32).saturating_add(1024),
                    worker_delay: Duration::from_millis(delay_ms),
                    ..RunOptions::default()
                };
                let (execution, handles, workers, startup_seconds, ingest_seconds) =
                    if coordinator_mode == "concurrent" {
                        let mut runner = ConcurrentScenarioRunner::open(
                            backend.as_ref(),
                            fixture,
                            ripple_views::concurrent::ConcurrentOptions {
                                max_operations: coordination_parallelism,
                                ..Default::default()
                            },
                        )
                        .await?;
                        let startup = total_started.elapsed().as_secs_f64();
                        let ingest_started = Instant::now();
                        runner.ingest(changes).await?;
                        let ingest = ingest_started.elapsed().as_secs_f64();
                        let report = runner.run_with_options(100, run_options).await?;
                        let workers = runner.workers.clone();
                        let handles = runner.close().await?;
                        (report, handles, workers, startup, ingest)
                    } else {
                        let mut runner = ScenarioRunner::open(backend.as_ref(), fixture).await?;
                        let startup = total_started.elapsed().as_secs_f64();
                        let ingest_started = Instant::now();
                        runner.ingest(changes).await?;
                        let ingest = ingest_started.elapsed().as_secs_f64();
                        let report = runner.run_with_options(100, run_options).await?;
                        let handles = BackendHandles {
                            store: runner.store.clone(),
                            journal: runner.journal.clone(),
                            diagnostics: runner.diagnostics.clone(),
                        };
                        (report, handles, runner.workers.clone(), startup, ingest)
                    };
                let seconds_including_ingest = total_started.elapsed().as_secs_f64();
                verify(&workers, products).await?;
                if execution.tasks_completed != products * 4 {
                    return Err(Error::Invalid("benchmark task volume changed".into()));
                }
                if capacity == 1 {
                    baseline = Some(execution.elapsed_seconds);
                }
                let speedup = baseline.map(|seconds| seconds / execution.elapsed_seconds);
                let journal_entries = handles.journal.len().await?;
                if journal_entries != products as u64 * 12 + 1 {
                    return Err(Error::Invalid("benchmark journal volume changed".into()));
                }
                let write_metrics = if let Some(diagnostics) = &handles.diagnostics {
                    Some(diagnostics.write_metrics().await?)
                } else {
                    None
                };
                let mut records = 0;
                let mut cursor = None;
                loop {
                    let states = handles.store.scan(cursor.as_deref(), 256).await?;
                    if states.is_empty() {
                        break;
                    }
                    records += states.len();
                    cursor = states.last().map(|state| state.entity.key());
                }
                let BackendHandles {
                    store,
                    journal,
                    diagnostics,
                } = handles;
                drop(diagnostics);
                let replay_started = Instant::now();
                let reopened =
                    ripple_views::Engine::open(store, journal, configuration.clone()).await?;
                let engine_replay_seconds = replay_started.elapsed().as_secs_f64();
                drop(reopened);
                let file_restart_seconds = if profile == "file" {
                    let started = Instant::now();
                    let handles = backend.open().await?;
                    let mut engine =
                        ripple_views::Engine::open(handles.store, handles.journal, configuration)
                            .await?;
                    assert!(engine.is_idle().await?);
                    Some(started.elapsed().as_secs_f64())
                } else {
                    None
                };
                let row = json!({"backend": backend.name(), "repetition": repetition, "execution_mode":"ephemeral",
                    "revision": revision, "coordinator_mode":coordinator_mode,
                    "coordination_parallelism":coordination_parallelism, "result_batch_limit": result_batch,
                    "parallelism": capacity, "worker_delay_ms": delay_ms,
                    "workload": "preload-and-drain", "source_changes": products,
                    "outputs": products * 2, "startup_seconds": startup_seconds,
                    "ingest_seconds": ingest_seconds, "seconds_including_ingest": seconds_including_ingest,
                    "changes_per_second_including_ingest": products as f64 / seconds_including_ingest,
                    "speedup_vs_one_worker": speedup, "parallel_efficiency": speedup.map(|value| value / capacity as f64),
                    "coordination_records": records, "journal_entries": journal_entries,
                    "engine_replay_seconds": engine_replay_seconds, "file_restart_seconds": file_restart_seconds,
                    "write_metrics": write_metrics,
                    "execution": execution});
                println!("{row}");
                if let Some(file) = &mut output {
                    writeln!(file, "{row}")?;
                    file.flush()?;
                }
            }
        }
    }
    Ok(())
}
