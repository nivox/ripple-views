//! Compare matched preload-and-drain experiments without pooling revisions.
use ripple_views::{Error, Result};
use serde_json::Value;
use std::{collections::BTreeMap, io::BufRead};

type Key = (String, u64, u64, u64);
type Groups = BTreeMap<Key, Vec<Value>>;

fn number(value: &Value, path: &str) -> Result<f64> {
    value
        .pointer(path)
        .and_then(Value::as_f64)
        .ok_or_else(|| Error::Invalid(format!("missing benchmark metric {path}")))
}

fn integer(value: &Value, path: &str) -> Result<u64> {
    value
        .pointer(path)
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::Invalid(format!("missing benchmark integer {path}")))
}

fn read(path: &str) -> Result<Groups> {
    let mut groups = Groups::new();
    for line in std::io::BufReader::new(std::fs::File::open(path)?).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(&line)?;
        if row["workload"] != "preload-and-drain" {
            return Err(Error::Invalid(
                "comparison requires preload-and-drain workloads".into(),
            ));
        }
        let backend = row["backend"]
            .as_str()
            .ok_or_else(|| Error::Invalid("missing backend".into()))?
            .to_owned();
        let key = (
            backend,
            integer(&row, "/source_changes")?,
            integer(&row, "/worker_delay_ms")?,
            integer(&row, "/parallelism")?,
        );
        groups.entry(key).or_default().push(row);
    }
    Ok(groups)
}

fn median(rows: &[Value], path: &str) -> Result<f64> {
    let mut values = rows
        .iter()
        .map(|row| number(row, path))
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
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    if arguments.len() != 2 {
        return Err(Error::Invalid(
            "usage: compare_benchmarks <control.jsonl> <batched.jsonl>".into(),
        ));
    }
    let before = read(&arguments[0])?;
    let after = read(&arguments[1])?;
    if before.keys().ne(after.keys()) {
        return Err(Error::Invalid(
            "benchmark configurations do not match".into(),
        ));
    }
    println!(
        "Medians within each revision; latency p95 values are per-run histogram upper bounds.\n"
    );
    println!(
        "| Backend | Products | Delay ms | Workers | Control s | Batched s | Speedup | Result wait p95: control / batched ms | Batched coord % | Mean batch | Append syncs: control / batched | CAS commits: batched |"
    );
    println!(
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for ((backend, products, delay, workers), previous) in before {
        let current = &after[&(backend.clone(), products, delay, workers)];
        for metric in [
            "/outputs",
            "/execution/tasks_completed",
            "/journal_entries",
            "/coordination_records",
        ] {
            if median(&previous, metric)? != median(current, metric)? {
                return Err(Error::Invalid(format!(
                    "work volume mismatch: {backend}, {workers} workers, {metric}"
                )));
            }
        }
        let before_seconds = median(&previous, "/execution/elapsed_seconds")?;
        let after_seconds = median(current, "/execution/elapsed_seconds")?;
        let syncs = if backend == "sqlite-file+journal-file" {
            // The unbatched control synchronizes each appended record. The
            // after count is measured by the native file journal.
            format!(
                "{:.0} / {:.0}",
                median(&previous, "/journal_entries")?,
                median(current, "/write_metrics/journal_append_syncs")?
            )
        } else {
            "0 / 0".into()
        };
        println!(
            "| {backend} | {products} | {delay} | {workers} | {before_seconds:.3} | {after_seconds:.3} | {:.2} | {:.3} / {:.3} | {:.1} | {:.2} | {syncs} | {:.0} |",
            before_seconds / after_seconds,
            median(&previous, "/execution/result_wait/p95_ms")?,
            median(current, "/execution/result_wait/p95_ms")?,
            median(current, "/execution/coordinator_occupancy")? * 100.0,
            median(current, "/execution/average_result_batch_size")?,
            median(current, "/write_metrics/sqlite_write_commits")?
        );
    }
    println!(
        "\nControl append-sync counts are inferred from its one-sync-per-record implementation; batched sync and CAS commit counts are measured. CAS commits exclude configuration, migration, deletion, and uncertain outcomes. Batch collection adds no intentional delay."
    );
    Ok(())
}
