use ripple_views_benchmarks::store::{Layout, Mode, Result, RunConfig, Workload, run};
use std::{io, path::PathBuf};

const USAGE: &str = "Usage: stores --workload PATH [OPTIONS]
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
  --trace-writes          Collect OpenTelemetry spans from the write batcher
  --db-dir PATH          Parent directory for fresh trial databases
  --repetitions N        Number of independent trials (default 1)";

#[tokio::main]
async fn main() -> Result<()> {
    let mut config = RunConfig::default();
    let mut workload = None;
    let mut repetitions = 1usize;
    let mut mode = String::from("point");
    let mut bulk_size = 32;
    let mut queue_capacity = 64;
    let mut max_items = 256;

    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            "--force-conflicts" => config.force_conflicts = true,
            "--trace-writes" => config.trace_writes = true,
            _ => {
                let value = args
                    .next()
                    .ok_or_else(|| usage_error(format!("missing value for {flag}")))?;
                match flag.as_str() {
                    "--workload" => workload = Some(PathBuf::from(value)),
                    "--layout" => {
                        config.layout = match value.as_str() {
                            "shared-file" => Layout::SharedFile,
                            "split-file" => Layout::SplitFile,
                            "memory" => Layout::Memory,
                            "split-memory" => Layout::SplitMemory,
                            _ => return Err(usage_error(format!("unknown layout {value}")).into()),
                        }
                    }
                    "--mode" => mode = value,
                    "--callers" => config.callers = positive(&flag, &value)?,
                    "--read-concurrency" => config.read_concurrency = Some(positive(&flag, &value)?),
                    "--bulk-size" => bulk_size = positive(&flag, &value)?,
                    "--write-many-size" => config.write_many_size = Some(positive(&flag, &value)?),
                    "--read-many-size" => config.read_many_size = Some(positive(&flag, &value)?),
                    "--queue-capacity" => queue_capacity = positive(&flag, &value)?,
                    "--batch-items" => max_items = positive(&flag, &value)?,
                    "--max-attempts" => config.max_attempts = positive(&flag, &value)?,
                    "--repetitions" => repetitions = positive(&flag, &value)?,
                    "--db-dir" => config.db_dir = Some(PathBuf::from(value)),
                    _ => return Err(usage_error(format!("unknown option {flag}")).into()),
                }
            }
        }
    }

    config.mode = match mode.as_str() {
        "point" => Mode::Point,
        "bulk" => Mode::Bulk { size: bulk_size },
        "batched" | "batched-read" | "batched-write" => Mode::Batched {
            reads: mode != "batched-write",
            writes: mode != "batched-read",
            queue_capacity,
            max_items,
        },
        _ => return Err(usage_error(format!("unknown mode {mode}")).into()),
    };
    let path = workload.ok_or_else(|| usage_error("--workload is required"))?;
    let mut trials = Vec::with_capacity(repetitions);
    for _ in 0..repetitions {
        let workload = Workload::load(&path)?;
        trials.push(run(workload, config.clone()).await?);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "workload": path,
            "trials": trials,
        }))?
    );
    Ok(())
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
