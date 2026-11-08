use ripple_views::scenario::*;

#[tokio::main]
async fn main() -> ripple_views::Result<()> {
    let mut arguments = std::env::args().skip(1);
    let directory = arguments.next().unwrap_or_else(|| "./commerce-data".into());
    let count: usize = arguments
        .next()
        .as_deref()
        .unwrap_or("10")
        .parse()
        .map_err(|_| {
            ripple_views::Error::Invalid("entity count must be a nonnegative integer".into())
        })?;
    let parallelism = arguments
        .next()
        .as_deref()
        .unwrap_or("1")
        .parse::<usize>()
        .map_err(|_| {
            ripple_views::Error::Invalid("parallelism must be a positive integer".into())
        })?;
    let worker_ms = arguments
        .next()
        .as_deref()
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| {
            ripple_views::Error::Invalid("worker delay must be nonnegative milliseconds".into())
        })?;
    let scenario = commerce_scenario(count);
    let changes = scenario.changes.clone();
    let mut runner = ScenarioRunner::open(&SqliteFileBackend::new(directory), scenario).await?;
    runner.ingest(changes).await?;
    let report = runner
        .run_with_options(
            100,
            RunOptions {
                parallelism,
                max_admitted_tasks: parallelism.max(128),
                max_steps: count.saturating_mul(32).saturating_add(1024),
                worker_delay: std::time::Duration::from_millis(worker_ms),
                ..RunOptions::default()
            },
        )
        .await?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    println!(
        "Published {} fixture documents in this run.",
        runner.workers.outputs().await.len()
    );
    Ok(())
}
