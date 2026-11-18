//! Controlled arrivals with the same fixture/oracle and independent ingress.
use ripple_views::{concurrent::ConcurrentOptions, engine::TaskResult, scenario::*, *};
use serde_json::json;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};

async fn worker(
    task: Task,
    cursor: Option<String>,
    workers: Arc<FixtureWorkers>,
    delay: Duration,
) -> Result<TaskResult> {
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    Ok(match task.kind {
        WorkKind::Resolve { .. } => TaskResult::Resolution {
            task_id: task.id.clone(),
            page: workers.resolve(&task, cursor.as_deref()).await?,
        },
        WorkKind::Refresh { .. } => TaskResult::Refresh {
            task_id: task.id.clone(),
            covered_through: workers.materialize(&task).await?,
        },
    })
}
async fn sequential(
    mut runner: ScenarioRunner,
    mut incoming: mpsc::Receiver<Change>,
    capacity: usize,
    delay: Duration,
) -> Result<(ScenarioRunner, usize, usize)> {
    let mut jobs = JoinSet::new();
    let mut active = BTreeSet::new();
    let mut results = VecDeque::new();
    let mut closed = false;
    let mut completed = 0;
    let mut peak = 0;
    loop {
        // Bounded service of ready ingress and worker results; no collection timer.
        for _ in 0..32 {
            match incoming.try_recv() {
                Ok(change) => runner.engine.ingest(change).await?,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    closed = true;
                    break;
                }
                Err(_) => break,
            }
        }
        while let Some(result) = jobs.try_join_next() {
            results.push_back(result??);
        }
        peak = peak.max(results.len());
        if !results.is_empty() {
            let batch: Vec<_> = (0..results.len().min(16))
                .map(|_| results.pop_front().unwrap())
                .collect();
            let outcomes = runner.engine.apply_results(&batch).await?;
            for (input, outcome) in batch.into_iter().zip(outcomes) {
                match outcome {
                    ripple_views::engine::ApplyResult::Applied { finished } => {
                        active.remove(input.id());
                        completed += usize::from(finished);
                    }
                    ripple_views::engine::ApplyResult::Deferred { .. } => results.push_back(input),
                }
            }
        }
        if active.len() < capacity {
            runner.engine.schedule(100, 128).await?;
            for task in runner.engine.tasks() {
                if active.len() >= capacity {
                    break;
                }
                if active.insert(task.id.clone()) {
                    let cursor = runner.engine.continuation(&task.id);
                    let workers = runner.workers.clone();
                    jobs.spawn(worker(task, cursor, workers, delay));
                }
            }
        }
        if jobs.is_empty() && results.is_empty() && closed && runner.engine.is_idle().await? {
            return Ok((runner, completed, peak));
        }
        if !results.is_empty() {
            continue;
        }
        tokio::select! {
            change=incoming.recv(),if !closed=>{match change{Some(change)=>runner.engine.ingest(change).await?,None=>closed=true}},
            result=jobs.join_next(),if !jobs.is_empty()=>{results.push_back(result.unwrap()??);},
            else=>{tokio::task::yield_now().await;}
        }
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 5 {
        return Err(Error::Invalid("usage: load_pressure sequential|concurrent products workers arrival_rate_per_second(0=burst) operation_limit".into()));
    }
    let products = args[1].parse::<usize>().unwrap();
    let capacity = args[2].parse::<usize>().unwrap();
    let rate = args[3].parse::<u64>().unwrap();
    let operations = args[4].parse::<usize>().unwrap();
    let directory = tempfile::tempdir()?;
    let backend = SqliteFileBackend::new(directory.path());
    let fixture = commerce_scenario(products);
    let changes = fixture.changes.clone();
    let expected = changes.len();
    let delay = Duration::from_millis(10);
    let started = Instant::now();
    let (workers, diagnostics, completed, peak, arrival_seconds) = if args[0] == "sequential" {
        let runner = ScenarioRunner::open(&backend, fixture).await?;
        let (tx, rx) = mpsc::channel(expected.max(1));
        let feeder = tokio::spawn(async move {
            let start = tokio::time::Instant::now();
            for (index, change) in changes.into_iter().enumerate() {
                if rate > 0 {
                    tokio::time::sleep_until(
                        start + Duration::from_secs_f64(index as f64 / rate as f64),
                    )
                    .await;
                }
                tx.send(change)
                    .await
                    .map_err(|_| Error::Backend("ingress closed".into()))?;
            }
            Ok::<_, Error>(start.elapsed().as_secs_f64())
        });
        let (runner, count, peak) = sequential(runner, rx, capacity, delay).await?;
        let arrival = feeder.await??;
        (runner.workers, runner.diagnostics, count, peak, arrival)
    } else {
        let handles = backend.open().await?;
        let store = ripple_views::batching::BatchedStore::new(handles.store, 64)?;
        let journal = ripple_views::batching::BatchedJournal::new(handles.journal, 64)?;
        let owner = ripple_views::concurrent::ConcurrentCoordinator::open(
            Arc::new(store.clone()),
            Arc::new(journal.clone()),
            fixture.configuration.clone(),
            ConcurrentOptions {
                max_operations: operations,
                ..Default::default()
            },
        )
        .await?;
        let handle = owner.handle();
        let workers = Arc::new(FixtureWorkers::new(fixture));
        let ingress_handle = handle.clone();
        let feeder = tokio::spawn(async move {
            let handle = ingress_handle;
            let start = tokio::time::Instant::now();
            let mut jobs = JoinSet::new();
            for (index, change) in changes.into_iter().enumerate() {
                if rate > 0 {
                    tokio::time::sleep_until(
                        start + Duration::from_secs_f64(index as f64 / rate as f64),
                    )
                    .await;
                }
                if jobs.len() >= 64 {
                    jobs.join_next().await.unwrap()??;
                }
                let handle = handle.clone();
                jobs.spawn(async move { handle.ingest(change).await });
            }
            while let Some(result) = jobs.join_next().await {
                result??;
            }
            Ok::<_, Error>(start.elapsed().as_secs_f64())
        });
        let mut count = 0;
        let mut peak = 0;
        let mut jobs = JoinSet::new();
        let mut active = BTreeSet::new();
        loop {
            if active.len() < capacity {
                handle.schedule(100, 128).await?;
                for invocation in handle.snapshot().await?.tasks {
                    if active.len() >= capacity {
                        break;
                    }
                    if active.insert(invocation.task.id.clone()) {
                        let h = handle.clone();
                        let w = workers.clone();
                        jobs.spawn(async move {
                            let input =
                                worker(invocation.task, invocation.continuation, w, delay).await?;
                            let id = input.id().to_owned();
                            loop {
                                match h.apply_results(vec![input.clone()]).await?.remove(0) {
                                    ripple_views::engine::ApplyResult::Applied { finished } => {
                                        return Ok::<_, Error>((id, finished));
                                    }
                                    ripple_views::engine::ApplyResult::Deferred { .. } => {
                                        tokio::task::yield_now().await
                                    }
                                }
                            }
                        });
                    }
                }
            }
            peak = peak.max(jobs.len());
            if jobs.is_empty() {
                if feeder.is_finished() && handle.is_idle().await? {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            } else {
                let (id, finished) = jobs.join_next().await.unwrap()??;
                active.remove(&id);
                count += usize::from(finished);
                while let Some(result) = jobs.try_join_next() {
                    let (id, finished) = result??;
                    active.remove(&id);
                    count += usize::from(finished);
                }
            }
        }
        let arrival = feeder.await??;
        owner.shutdown().await?;
        store.shutdown().await?;
        journal.shutdown().await?;
        (workers, handles.diagnostics, count, peak, arrival)
    };
    let elapsed = started.elapsed().as_secs_f64();
    let outputs = workers.outputs().await;
    if completed != products * 4 || outputs.len() != products * 2 {
        return Err(Error::Invalid(format!(
            "volume mismatch {completed}/{} outputs {}",
            products * 4,
            outputs.len()
        )));
    }
    for index in 0..products {
        let product = workers
            .output(
                &commerce_entity("Product", format!("product-{index:08}")),
                "s-product",
            )
            .await
            .ok_or_else(|| Error::Invalid("missing output".into()))?;
        if product.covered_through != 100
            || product.value
                != json!([{"name":format!("Product {index}")},{"sku":format!("sku-{index}")},{"centAmount":index+100}])
        {
            return Err(Error::Invalid("content mismatch".into()));
        }
    }
    let metrics = match diagnostics {
        Some(d) => Some(d.write_metrics().await?),
        None => None,
    };
    println!(
        "{}",
        json!({"mode":args[0],"products":products,"workers":capacity,"arrival_rate":rate,"operations":operations,"elapsed_seconds":elapsed,"producer_seconds":arrival_seconds,"tasks":completed,"tasks_per_second":completed as f64/elapsed,"peak_result_backlog":peak,"write_metrics":metrics})
    );
    Ok(())
}
