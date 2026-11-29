use ripple_views_benchmarks::{
    ingestion::{
        ConfigOverrides, IngestorKind, Result, RunConfig, RunReport, StoreMode, StoreModeKind,
        Workload, resolve_runs, run_compiled,
    },
    store::Layout,
};
use serde::Serialize;
use std::{io, path::PathBuf, str::FromStr};

const USAGE: &str = "Usage: ingestion --workload PATH [OPTIONS]
  CLI flags override [config] and [matrix] in the workload file.
  --layout shared-file|split-file|memory|split-memory
  --store-mode direct|batched|batched-read|batched-write
  --ingestor default
  --callers N             Concurrent ingestion callers (default 16)
  --call-batch-size N     Changes per ingest_changes call; 1 uses ingest_change (default 1)
  --read-concurrency N    SQLite read pool size and batched-read max_in_flight (default 4)
  --batch-items N         Maximum combined items in store batcher (default 256)
  --queue-capacity N      Pending requests per store batcher queue (default 64)
  --max-cas-retries N     CAS retries per DemandWriter call (default 1024)
  --coalesce-demands      Enable domain-level demand coalescing (default)
  --no-coalesce-demands   Disable domain-level demand coalescing
  --coalescer-max-tracked-keys N  Max distinct tracked keys per coalescer (default 4096)
  --coalescer-max-wave-keys N     Max keys per coalescer wave (default 256)
  --trace-writes          Collect OpenTelemetry spans from the write batcher
  --no-trace-writes       Disable write tracing
  --db-dir PATH           Parent directory for fresh trial databases
  --repetitions N         Number of independent trials (default 1)";

#[derive(Serialize)]
struct RunEntry {
    #[serde(skip_serializing_if = "Option::is_none")]
    matrix: Option<ConfigOverrides>,
    config: RunConfig,
    trials: Vec<RunReport>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut cli = ConfigOverrides::default();
    let mut workload = None;

    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            "--trace-writes" => cli.trace_writes = Some(true),
            "--no-trace-writes" => cli.trace_writes = Some(false),
            "--coalesce-demands" => cli.coalesce_demands = Some(true),
            "--no-coalesce-demands" => cli.coalesce_demands = Some(false),
            _ => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error(format!("missing value for {flag}")))?;
                match flag.as_str() {
                    "--workload" => workload = Some(PathBuf::from(value)),
                    "--layout" => cli.layout = Some(Layout::from_str(&value).map_err(usage_error)?),
                    "--store-mode" => {
                        cli.store_mode = Some(StoreModeKind::from_str(&value).map_err(usage_error)?)
                    }
                    "--ingestor" => {
                        cli.ingestor = Some(IngestorKind::from_str(&value).map_err(usage_error)?)
                    }
                    "--callers" => cli.callers = Some(positive(&flag, &value)?),
                    "--call-batch-size" => cli.call_batch_size = Some(positive(&flag, &value)?),
                    "--read-concurrency" => cli.read_concurrency = Some(positive(&flag, &value)?),
                    "--batch-items" => cli.batch_items = Some(positive(&flag, &value)?),
                    "--queue-capacity" => cli.queue_capacity = Some(positive(&flag, &value)?),
                    "--max-cas-retries" => cli.max_cas_retries = Some(positive(&flag, &value)?),
                    "--coalescer-max-tracked-keys" => {
                        cli.coalescer_max_tracked_keys = Some(positive(&flag, &value)?)
                    }
                    "--coalescer-max-wave-keys" => {
                        cli.coalescer_max_wave_keys = Some(positive(&flag, &value)?)
                    }
                    "--repetitions" => cli.repetitions = Some(positive(&flag, &value)?),
                    "--db-dir" => cli.db_dir = Some(PathBuf::from(value)),
                    _ => return Err(usage_error(format!("unknown option {flag}")).into()),
                }
            }
        }
    }

    let path = workload.ok_or_else(|| usage_error("--workload is required"))?;
    let workload = Workload::load(&path)?;
    let compiled = workload.compile_plan()?;
    let resolved = resolve_runs(workload.config(), workload.matrix(), &cli)?;

    let total_runs = resolved.len();
    eprintln!(
        "[ingestion] starting workload {} ({total_runs} run(s))",
        path.display()
    );

    let mut runs = Vec::with_capacity(total_runs);
    for (idx, entry) in resolved.into_iter().enumerate() {
        eprintln!(
            "[ingestion] run {}/{}: {} (repetitions={})",
            idx + 1,
            total_runs,
            format_run_config(&entry.config),
            entry.repetitions
        );
        let mut trials = Vec::with_capacity(entry.repetitions);
        for trial_idx in 0..entry.repetitions {
            if entry.repetitions > 1 {
                eprintln!(
                    "[ingestion]   trial {}/{}",
                    trial_idx + 1,
                    entry.repetitions
                );
            }
            trials.push(run_compiled(&compiled, entry.config.clone()).await?);
        }
        runs.push(RunEntry {
            matrix: entry.matrix,
            config: entry.config,
            trials,
        });
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "workload": path,
            "runs": runs,
        }))?
    );
    Ok(())
}

fn format_run_config(config: &RunConfig) -> String {
    let layout = match config.layout {
        Layout::SharedFile => "shared-file",
        Layout::SplitFile => "split-file",
        Layout::Memory => "memory",
        Layout::SplitMemory => "split-memory",
    };
    let mode = match config.store_mode {
        StoreMode::Direct => "direct".to_string(),
        StoreMode::Batched {
            reads,
            writes,
            queue_capacity,
            max_items,
        } => {
            let kind = match (reads, writes) {
                (true, true) => "batched",
                (true, false) => "batched-read",
                (false, true) => "batched-write",
                (false, false) => "batched(none)",
            };
            format!("{kind}(q={queue_capacity},items={max_items})")
        }
    };
    let mut parts = vec![
        format!("layout={layout}"),
        format!("store_mode={mode}"),
        format!("callers={}", config.callers),
        format!("coalesce={}", config.coalesce_demands),
    ];
    if config.call_batch_size > 1 {
        parts.push(format!("call_batch={}", config.call_batch_size));
    }
    if config.trace_writes {
        parts.push("trace_writes=true".to_string());
    }
    parts.join(" ")
}

fn positive(flag: &str, value: &str) -> Result<usize> {
    value
        .parse()
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| usage_error(format!("{flag} requires a positive integer")).into())
}

fn usage_error(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("{message}\n\n{USAGE}"))
}
