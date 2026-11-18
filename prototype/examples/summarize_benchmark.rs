//! Summarize concurrency-sweep JSONL without requiring external analysis tools.
use ripple_views::{Error, Result};
use serde_json::Value;
use std::{collections::BTreeMap, io::BufRead};

fn number(row: &Value, pointer: &str) -> Result<f64> {
    row.pointer(pointer)
        .and_then(Value::as_f64)
        .ok_or_else(|| Error::Invalid(format!("missing numeric benchmark field {pointer}")))
}

fn integer(row: &Value, pointer: &str) -> Result<u64> {
    row.pointer(pointer)
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::Invalid(format!("missing integer benchmark field {pointer}")))
}

fn median(rows: &[Value], pointer: &str) -> Result<f64> {
    let mut values = rows
        .iter()
        .map(|row| number(row, pointer))
        .collect::<Result<Vec<_>>>()?;
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    Ok(if values.len().is_multiple_of(2) {
        (values[middle - 1] + values[middle]) / 2.0
    } else {
        values[middle]
    })
}

fn main() -> Result<()> {
    let paths: Vec<_> = std::env::args().skip(1).collect();
    if paths.is_empty() {
        return Err(Error::Invalid(
            "usage: summarize_benchmark <sweep.jsonl> [...]".into(),
        ));
    }
    let mut groups = BTreeMap::<(u64, u64, String, String, u64, String, u64), Vec<Value>>::new();
    for path in paths {
        for line in std::io::BufReader::new(std::fs::File::open(path)?).lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let row: Value = serde_json::from_str(&line)?;
            let backend = row["backend"]
                .as_str()
                .ok_or_else(|| Error::Invalid("missing backend name".into()))?
                .to_owned();
            let key = (
                integer(&row, "/source_changes")?,
                integer(&row, "/worker_delay_ms")?,
                row["revision"].as_str().unwrap_or("legacy").to_owned(),
                row["coordinator_mode"]
                    .as_str()
                    .unwrap_or("sequential")
                    .to_owned(),
                row["coordination_parallelism"]
                    .as_u64()
                    .filter(|_| row["coordinator_mode"] == "concurrent")
                    .unwrap_or(1),
                backend,
                integer(&row, "/parallelism")?,
            );
            groups.entry(key).or_default().push(row);
        }
    }
    println!(
        "Medians across repetitions; wait p95 is the median of per-run histogram upper bounds.\n"
    );
    println!(
        "| Products | Delay ms | Revision | Mode | Ops | Backend | Workers | Samples | Drain s | Tasks/s | Owner % | Worker mean ms | Result wait mean ms | Result wait p95 ms | Apply mean ms | Speedup |"
    );
    println!(
        "| ---: | ---: | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for ((products, delay, revision, mode, operations, backend, workers), rows) in groups {
        let speedup = if rows
            .iter()
            .all(|row| row["speedup_vs_one_worker"].is_number())
        {
            format!("{:.2}", median(&rows, "/speedup_vs_one_worker")?)
        } else {
            "—".into()
        };
        println!(
            "| {products} | {delay} | {revision} | {mode} | {operations} | {backend} | {workers} | {} | {:.3} | {:.1} | {:.1} | {:.3} | {:.3} | {:.3} | {:.3} | {speedup} |",
            rows.len(),
            median(&rows, "/execution/elapsed_seconds")?,
            median(&rows, "/execution/completed_tasks_per_second")?,
            median(&rows, "/execution/coordinator_occupancy")? * 100.0,
            median(&rows, "/execution/worker_execution/mean_ms")?,
            median(&rows, "/execution/result_wait/mean_ms")?,
            median(&rows, "/execution/result_wait/p95_ms")?,
            median(&rows, "/execution/result_apply/mean_ms")?,
        );
    }
    println!(
        "\nSequential owner occupancy includes awaited I/O; concurrent occupancy excludes it. Concurrent result application includes actor queueing, and batch durations overlap. Rows from different revisions or operation budgets are never pooled."
    );
    Ok(())
}
