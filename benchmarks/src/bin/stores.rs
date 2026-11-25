use ripple_views_benchmarks::store::{
    ConfigOverrides, Layout, Mode, ModeKind, Result, RunConfig, RunReport, Workload, resolve_runs,
    run_compiled,
};
use serde::Serialize;
use std::{io, path::PathBuf, str::FromStr};

const USAGE: &str = "Usage: stores --workload PATH [OPTIONS]
  CLI flags override [config] and [matrix] in the workload file.
  --layout shared-file|split-file|memory|split-memory
  --mode point|bulk|batched|batched-read|batched-write
  --callers N             Concurrent operations or explicit batches (default 8)
  --read-concurrency N    SQLite read pool size and batched-read max_in_flight (default 4)
  --bulk-size N           Maximum explicit batch size (default 32)
  --write-many-size N     Submit writes in groups of up to N in any mode
  --read-many-size N      Submit reads in groups of up to N in any mode
  --batch-items N         Maximum combined items (default 256)
  --queue-capacity N      Pending requests per enabled queue (default 64)
  --max-attempts N        CAS attempts per logical update (default 1024)
  --force-conflicts       Synchronize first attempts for a single-key update phase
  --no-force-conflicts    Disable forced conflicts
  --trace-writes          Collect OpenTelemetry spans from the write batcher
  --no-trace-writes       Disable write tracing
  --db-dir PATH          Parent directory for fresh trial databases
  --repetitions N        Number of independent trials (default 1)";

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
            "--force-conflicts" => cli.force_conflicts = Some(true),
            "--no-force-conflicts" => cli.force_conflicts = Some(false),
            "--trace-writes" => cli.trace_writes = Some(true),
            "--no-trace-writes" => cli.trace_writes = Some(false),
            _ => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error(format!("missing value for {flag}")))?;
                match flag.as_str() {
                    "--workload" => workload = Some(PathBuf::from(value)),
                    "--layout" => cli.layout = Some(Layout::from_str(&value).map_err(usage_error)?),
                    "--mode" => cli.mode = Some(ModeKind::from_str(&value).map_err(usage_error)?),
                    "--callers" => cli.callers = Some(positive(&flag, &value)?),
                    "--read-concurrency" => cli.read_concurrency = Some(positive(&flag, &value)?),
                    "--bulk-size" => cli.bulk_size = Some(positive(&flag, &value)?),
                    "--write-many-size" => cli.write_many_size = Some(positive(&flag, &value)?),
                    "--read-many-size" => cli.read_many_size = Some(positive(&flag, &value)?),
                    "--queue-capacity" => cli.queue_capacity = Some(positive(&flag, &value)?),
                    "--batch-items" => cli.batch_items = Some(positive(&flag, &value)?),
                    "--max-attempts" => cli.max_attempts = Some(positive(&flag, &value)?),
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
    for entry in &resolved {
        compiled.validate_config(&entry.config)?;
    }

    let total_runs = resolved.len();
    eprintln!(
        "[stores] starting workload {} ({total_runs} run(s))",
        path.display()
    );

    let mut runs = Vec::with_capacity(total_runs);
    for (idx, entry) in resolved.into_iter().enumerate() {
        eprintln!(
            "[stores] run {}/{}: {} (repetitions={})",
            idx + 1,
            total_runs,
            format_run_config(&entry.config),
            entry.repetitions
        );
        let mut trials = Vec::with_capacity(entry.repetitions);
        for trial_idx in 0..entry.repetitions {
            if entry.repetitions > 1 {
                eprintln!("[stores]   trial {}/{}", trial_idx + 1, entry.repetitions);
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
    let mode = match config.mode {
        Mode::Point => "point".to_string(),
        Mode::Bulk { size } => format!("bulk(size={size})"),
        Mode::Batched {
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
        format!("mode={mode}"),
        format!("callers={}", config.callers),
    ];
    if let Some(n) = config.read_many_size {
        parts.push(format!("read_many={n}"));
    }
    if let Some(n) = config.write_many_size {
        parts.push(format!("write_many={n}"));
    }
    if config.force_conflicts {
        parts.push("force_conflicts=true".to_string());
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
