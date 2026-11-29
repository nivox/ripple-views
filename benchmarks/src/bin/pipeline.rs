use ripple_views_benchmarks::{
    ingestion::{StoreMode, StoreModeKind},
    pipeline::{
        ConfigOverrides, Result, RunConfig, RunReport, Workload, parse_bool_flag, resolve_runs,
        run_compiled,
    },
    store::Layout,
};
use serde::Serialize;
use std::{io, path::PathBuf, str::FromStr};

const USAGE: &str = "Usage: pipeline --workload PATH [OPTIONS]
  CLI flags override [config] and [matrix] in the workload file.
  --layout shared-file|split-file|memory|split-memory
  --store-mode direct|batched|batched-read|batched-write
  --callers N                    Concurrent ingestion callers
  --call-batch-size N            Changes per ingest_changes call
  --read-concurrency N           SQLite read pool size
  --batch-items N                Maximum combined items in store batcher
  --queue-capacity N             Pending requests per store batcher queue
  --max-cas-retries N            CAS retries per DemandWriter call
  --coalesce-demands             Enable domain-level demand coalescing (default)
  --no-coalesce-demands          Disable domain-level demand coalescing
  --coalescer-max-tracked-keys N Max distinct tracked keys per coalescer (default 4096)
  --coalescer-max-wave-keys N    Max keys per coalescer wave (default 256)
  --max-ready-sources N          PendingIndex max_ready for sources
  --source-low-watermark N       Source PendingIndex refill low watermark
  --max-ready-views N            PendingIndex max_ready for views
  --view-low-watermark N         View PendingIndex refill low watermark
  --refill-page-size N           scan_pending page size
  --observer-channel-capacity N  SchedulerDemandObserver channel capacity
  --periodic-reconcile-ms N      Periodic safety-net reconcile interval (0 disables)
  --resolver-workers N           In-process pull resolver worker tasks
  --materializer-workers N       In-process pull materializer worker tasks
  --resolver-batch-size N        Max batch size per ResolutionLease
  --materializer-batch-size N    Max batch size per RefreshLease
  --resolver-latency-ms N        Simulated resolver latency (ms)
  --resolver-jitter-ms N         Simulated resolver jitter (ms)
  --materializer-latency-ms N    Simulated materializer latency (ms)
  --materializer-jitter-ms N     Simulated materializer jitter (ms)
  --resolver-page-size N         Max target IDs per ResolutionTargetPage
  --specialize-workers BOOL      Specialize workers by relationship/view
  --poisoned-projects N          First N projects fail 100% in workers (default 0)
  --retry-base-backoff-ms N      Base retry backoff on failure (default 1000)
  --circuit-breaker-threshold N  Consecutive failures before opening breaker (default 5)
  --circuit-breaker-backoff-ms N Circuit breaker base backoff (default 1000)
  --gc-interval-ms N             Background GC sweep interval in ms (0 disables)
  --gc-retention-ms N            Background GC settled retention TTL in ms (default 0)
  --gc-batch-limit N             Background GC batch limit (default 256)
  --trace-writes                 Collect OpenTelemetry spans from the write batcher
  --no-trace-writes              Disable write tracing
  --db-dir PATH                  Parent directory for fresh trial databases
  --repetitions N                Number of independent trials";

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
                    "--max-ready-sources" => cli.max_ready_sources = Some(positive(&flag, &value)?),
                    "--source-low-watermark" => {
                        cli.source_low_watermark = Some(non_neg(&flag, &value)?)
                    }
                    "--max-ready-views" => cli.max_ready_views = Some(positive(&flag, &value)?),
                    "--view-low-watermark" => {
                        cli.view_low_watermark = Some(non_neg(&flag, &value)?)
                    }
                    "--refill-page-size" => cli.refill_page_size = Some(positive(&flag, &value)?),
                    "--observer-channel-capacity" => {
                        cli.observer_channel_capacity = Some(positive(&flag, &value)?)
                    }
                    "--periodic-reconcile-ms" => {
                        cli.periodic_reconcile_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--resolver-workers" => cli.resolver_workers = Some(positive(&flag, &value)?),
                    "--materializer-workers" => {
                        cli.materializer_workers = Some(positive(&flag, &value)?)
                    }
                    "--resolver-batch-size" => {
                        cli.resolver_batch_size = Some(positive(&flag, &value)?)
                    }
                    "--materializer-batch-size" => {
                        cli.materializer_batch_size = Some(positive(&flag, &value)?)
                    }
                    "--resolver-latency-ms" => {
                        cli.resolver_latency_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--resolver-jitter-ms" => {
                        cli.resolver_jitter_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--materializer-latency-ms" => {
                        cli.materializer_latency_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--materializer-jitter-ms" => {
                        cli.materializer_jitter_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--resolver-page-size" => {
                        cli.resolver_page_size = Some(positive(&flag, &value)?)
                    }
                    "--specialize-workers" => {
                        cli.specialize_workers = Some(parse_bool_flag(&value)?)
                    }
                    "--poisoned-projects" => cli.poisoned_projects = Some(non_neg(&flag, &value)?),
                    "--retry-base-backoff-ms" => {
                        cli.retry_base_backoff_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--circuit-breaker-threshold" => {
                        cli.circuit_breaker_threshold = Some(
                            value
                                .parse::<u32>()
                                .map_err(|_| usage_error(format!("{flag} requires an integer")))?,
                        )
                    }
                    "--circuit-breaker-backoff-ms" => {
                        cli.circuit_breaker_backoff_ms = Some(non_neg_u64(&flag, &value)?)
                    }
                    "--gc-interval-ms" => cli.gc_interval_ms = Some(non_neg_u64(&flag, &value)?),
                    "--gc-retention-ms" => cli.gc_retention_ms = Some(non_neg_u64(&flag, &value)?),
                    "--gc-batch-limit" => cli.gc_batch_limit = Some(positive(&flag, &value)?),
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
        "[pipeline] starting workload {} ({total_runs} run(s))",
        path.display()
    );

    let mut runs = Vec::with_capacity(total_runs);
    for (idx, entry) in resolved.into_iter().enumerate() {
        eprintln!(
            "[pipeline] run {}/{}: {} (repetitions={})",
            idx + 1,
            total_runs,
            format_run_config(&entry.config),
            entry.repetitions
        );
        let mut trials = Vec::with_capacity(entry.repetitions);
        for trial_idx in 0..entry.repetitions {
            if entry.repetitions > 1 {
                eprintln!("[pipeline]   trial {}/{}", trial_idx + 1, entry.repetitions);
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
            queue_capacity,
            max_items,
            ..
        } => format!("batched(q={queue_capacity},items={max_items})"),
    };
    let mut extras = String::new();
    if config.specialize_workers {
        extras.push_str(" spec=true");
    }
    if config.poisoned_projects > 0 {
        extras.push_str(&format!(" poisoned={}", config.poisoned_projects));
    }
    if config.gc_interval_ms > 0 {
        extras.push_str(&format!(" gc={}ms", config.gc_interval_ms));
    }
    format!(
        "layout={layout} store_mode={mode} callers={} res_w={} mat_w={} res_b={} mat_b={}{extras}",
        config.callers,
        config.resolver_workers,
        config.materializer_workers,
        config.resolver_batch_size,
        config.materializer_batch_size,
    )
}

fn positive(flag: &str, value: &str) -> Result<usize> {
    value
        .parse()
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| usage_error(format!("{flag} requires a positive integer")).into())
}

fn non_neg(flag: &str, value: &str) -> Result<usize> {
    value
        .parse()
        .map_err(|_| usage_error(format!("{flag} requires a non-negative integer")).into())
}

fn non_neg_u64(flag: &str, value: &str) -> Result<u64> {
    value
        .parse()
        .map_err(|_| usage_error(format!("{flag} requires a non-negative integer")).into())
}

fn usage_error(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("{message}\n\n{USAGE}"))
}
