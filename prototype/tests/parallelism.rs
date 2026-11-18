use async_trait::async_trait;
use ripple_views::{journal::MemoryJournal, scenario::*, storage::SqliteStore, *};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Barrier;

fn assert_report(
    report: &RunReport,
    parallelism: usize,
    tasks: usize,
    pages: usize,
    refreshes: usize,
) {
    assert_eq!(report.parallelism, parallelism);
    assert_eq!(report.tasks_created, tasks);
    assert_eq!(report.tasks_completed, tasks);
    assert_eq!(report.resolver_pages, pages);
    assert_eq!(report.materializations, refreshes);
    let invocations = (pages + refreshes) as u64;
    assert_eq!(report.worker_execution.count, invocations);
    assert_eq!(report.resolver_execution.count, pages as u64);
    assert_eq!(report.materializer_execution.count, refreshes as u64);
    assert_eq!(report.dispatch_wait.count, invocations);
    assert_eq!(report.result_wait.count, invocations);
    assert_eq!(report.result_apply.count, invocations);
    assert_eq!(report.task_lifetime.count, tasks as u64);
    assert!(report.admission.count > 0);
    assert!(report.idle_check.count > 0);
    assert_eq!(report.peak_worker_concurrency, parallelism);
    assert!((1..=parallelism).contains(&report.peak_result_backlog));
    assert!((parallelism..=128).contains(&report.peak_admitted_tasks));
    assert!(report.elapsed_seconds > 0.0);
    assert!(report.coordination_busy_seconds > 0.0);
    assert!((0.0..=1.0 + 1e-9).contains(&report.coordinator_occupancy));
    assert!((0.0..=1.0 + 1e-9).contains(&report.worker_utilization));
    assert!(report.completed_tasks_per_second > 0.0);
    assert!(report.task_lifetime.total_seconds >= report.worker_execution.total_seconds);
    assert_eq!(
        report.ideal_worker_seconds,
        report.worker_execution.total_seconds / parallelism as f64
    );
    assert!(
        (report.worker_execution.total_seconds
            - report.resolver_execution.total_seconds
            - report.materializer_execution.total_seconds)
            .abs()
            < 1e-9
    );
    assert!(
        report.coordination_busy_seconds + 1e-9
            >= report.admission.total_seconds
                + report.result_batch_apply.total_seconds
                + report.idle_check.total_seconds
    );
    for summary in [
        &report.worker_execution,
        &report.resolver_execution,
        &report.materializer_execution,
        &report.admission,
        &report.idle_check,
        &report.dispatch_wait,
        &report.result_wait,
        &report.result_apply,
        &report.result_batch_apply,
        &report.task_lifetime,
    ] {
        assert!(summary.count > 0);
        assert!(summary.p50_ms <= summary.p95_ms && summary.p95_ms <= summary.p99_ms);
        // Histogram quantiles are bucket upper bounds rather than exact samples.
        assert!(summary.p99_ms <= summary.max_ms * 1.125 + 0.000001);
        assert!(summary.max_ms / 1000.0 <= summary.total_seconds + 1e-12);
        assert!(
            (summary.mean_ms * summary.count as f64 / 1000.0 - summary.total_seconds).abs() < 1e-9
        );
    }
}

async fn assert_commerce_outputs(runner: &ScenarioRunner, products: usize) {
    assert_eq!(runner.workers.outputs().await.len(), products * 2);
    for index in 0..products {
        let price = commerce_entity("Price", format!("price-{index:08}"));
        let product = commerce_entity("Product", format!("product-{index:08}"));
        let price_output = runner.workers.output(&price, "s-price").await.unwrap();
        let product_output = runner.workers.output(&product, "s-product").await.unwrap();
        assert_eq!(price_output.covered_through, 100);
        assert_eq!(product_output.covered_through, 100);
        assert_eq!(
            price_output.value,
            serde_json::json!([{ "centAmount": index + 100 }])
        );
        assert_eq!(
            product_output.value,
            serde_json::json!([
                { "name": format!("Product {index}") },
                { "sku": format!("sku-{index}") },
                { "centAmount": index + 100 },
            ])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commerce_content_and_metrics_are_identical_across_worker_caps() {
    const PRODUCTS: usize = 8;
    for parallelism in [1, 2, 8] {
        let fixture = commerce_scenario(PRODUCTS);
        let changes = fixture.changes.clone();
        let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, fixture)
            .await
            .unwrap();
        runner.ingest(changes).await.unwrap();
        let report = runner
            .run_with_options(
                100,
                RunOptions {
                    parallelism,
                    worker_delay: Duration::from_millis(2),
                    ..RunOptions::default()
                },
            )
            .await
            .unwrap();
        assert_report(
            &report,
            parallelism,
            4 * PRODUCTS,
            2 * PRODUCTS,
            2 * PRODUCTS,
        );
        assert_commerce_outputs(&runner, PRODUCTS).await;
        assert!(runner.engine.is_idle().await.unwrap());
    }
}

fn fanout_fixture() -> Scenario {
    let configuration = Configuration {
        rules: vec![Rule {
            id: "category-product".into(),
            contract: "membership/v1".into(),
            source_type: "Category".into(),
            target_type: "Product".into(),
        }],
        projects: vec![Project {
            id: "shop-a".into(),
            incarnation_id: "i1".into(),
            subscriptions: vec![
                Subscription {
                    id: "s-category".into(),
                    view: ViewDefinition {
                        id: "categories".into(),
                        version: 1,
                        contract: "category/v1".into(),
                        entity_type: "Category".into(),
                        stability_period: 0,
                        max_latency: 30,
                    },
                },
                Subscription {
                    id: "s-product".into(),
                    view: ViewDefinition {
                        id: "products".into(),
                        version: 1,
                        contract: "product/v1".into(),
                        entity_type: "Product".into(),
                        stability_period: 0,
                        max_latency: 30,
                    },
                },
            ],
        }],
    };
    let mut fixture = Scenario::new(configuration);
    fixture.page_size = 1;
    for category_index in 0..4 {
        let category = commerce_entity("Category", format!("category-{category_index}"));
        let mut targets = Vec::new();
        for product_index in 0..3 {
            let product = commerce_entity(
                "Product",
                format!("product-{category_index}-{product_index}"),
            );
            targets.push(Target {
                entity: product.clone(),
                metadata: Metadata::new(),
            });
            fixture = fixture
                .source(
                    product.clone(),
                    serde_json::json!({ "product": product.entity_id }),
                    100,
                )
                .assembly("s-product", product.clone(), vec![product]);
        }
        fixture = fixture
            .change(Change {
                entity: category.clone(),
                changed_at: 10,
                metadata: Metadata::new(),
            })
            .relationship("category-product", category.clone(), targets)
            .source(
                category.clone(),
                serde_json::json!({ "category": category.entity_id }),
                100,
            )
            .assembly("s-category", category.clone(), vec![category]);
    }
    fixture
}

#[derive(Default)]
struct Activity {
    active: AtomicUsize,
    peak: AtomicUsize,
    started: AtomicUsize,
    dropped: AtomicUsize,
    per_task: Mutex<BTreeMap<String, usize>>,
}

struct Invocation {
    activity: Arc<Activity>,
    task_id: String,
}

impl Activity {
    fn enter(self: &Arc<Self>, task: &Task) -> Invocation {
        let mut tasks = self.per_task.lock().unwrap();
        assert!(
            tasks.insert(task.id.clone(), 1).is_none(),
            "concurrent invocations for one task"
        );
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.started.fetch_add(1, Ordering::SeqCst);
        Invocation {
            activity: self.clone(),
            task_id: task.id.clone(),
        }
    }

    fn assert_drained(&self) {
        assert_eq!(self.active.load(Ordering::SeqCst), 0);
        assert!(self.per_task.lock().unwrap().is_empty());
        assert_eq!(
            self.started.load(Ordering::SeqCst),
            self.dropped.load(Ordering::SeqCst)
        );
    }
}

impl Drop for Invocation {
    fn drop(&mut self) {
        assert_eq!(
            self.activity.per_task.lock().unwrap().remove(&self.task_id),
            Some(1)
        );
        self.activity.active.fetch_sub(1, Ordering::SeqCst);
        self.activity.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct BarrierWorkers {
    inner: Arc<FixtureWorkers>,
    activity: Arc<Activity>,
    first_wave: Barrier,
    entered: AtomicUsize,
    kinds: Mutex<BTreeSet<&'static str>>,
    cursors: Mutex<BTreeMap<String, Vec<Option<String>>>>,
}

impl BarrierWorkers {
    async fn rendezvous(&self, kind: &'static str) {
        if self.entered.fetch_add(1, Ordering::SeqCst) < 4 {
            self.kinds.lock().unwrap().insert(kind);
            self.first_wave.wait().await;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[async_trait]
impl ImpactResolver for BarrierWorkers {
    async fn resolve(&self, task: &Task, continuation: Option<&str>) -> Result<ResolutionPage> {
        let _invocation = self.activity.enter(task);
        self.cursors
            .lock()
            .unwrap()
            .entry(task.entity.entity_id.clone())
            .or_default()
            .push(continuation.map(str::to_owned));
        self.rendezvous("resolver").await;
        self.inner.resolve(task, continuation).await
    }
}

#[async_trait]
impl Materializer for BarrierWorkers {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        let _invocation = self.activity.enter(task);
        self.rendezvous("materializer").await;
        self.inner.materialize(task).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callbacks_overlap_but_each_paginated_task_has_only_one_invocation() {
    let fixture = fanout_fixture();
    let changes = fixture.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, fixture)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    let workers = Arc::new(BarrierWorkers {
        inner: runner.workers.clone(),
        activity: Arc::default(),
        first_wave: Barrier::new(4),
        entered: AtomicUsize::new(0),
        kinds: Mutex::default(),
        cursors: Mutex::default(),
    });
    let report = tokio::time::timeout(
        Duration::from_secs(10),
        runner.run_with_workers(
            100,
            RunOptions {
                parallelism: 4,
                ..RunOptions::default()
            },
            workers.clone(),
            workers.clone(),
        ),
    )
    .await
    .expect("worker callbacks did not overlap enough to reach barrier")
    .unwrap();
    assert_report(&report, 4, 20, 12, 16);
    assert_eq!(workers.activity.peak.load(Ordering::SeqCst), 4);
    workers.activity.assert_drained();
    assert_eq!(
        *workers.kinds.lock().unwrap(),
        ["materializer", "resolver"].into()
    );
    {
        let cursors = workers.cursors.lock().unwrap();
        assert_eq!(cursors.len(), 4);
        for category_index in 0..4 {
            assert_eq!(
                cursors[&format!("category-{category_index}")],
                vec![None, Some("1".into()), Some("2".into())]
            );
        }
    }
    assert_eq!(runner.workers.outputs().await.len(), 16);
    for (key, output) in runner.workers.outputs().await {
        assert_eq!(output.covered_through, 100);
        let field = if key.subscription_id == "s-category" {
            "category"
        } else {
            "product"
        };
        assert_eq!(output.value[0][field], key.entity.entity_id);
    }
    assert!(runner.engine.is_idle().await.unwrap());
}

struct FailureWorkers {
    inner: Arc<FixtureWorkers>,
    activity: Arc<Activity>,
    failing: AtomicBool,
    entered: AtomicUsize,
    first_wave: Barrier,
}

impl FailureWorkers {
    async fn before(&self, task: &Task) -> Result<Invocation> {
        let invocation = self.activity.enter(task);
        if self.failing.load(Ordering::SeqCst) {
            let ticket = self.entered.fetch_add(1, Ordering::SeqCst);
            self.first_wave.wait().await;
            if ticket == 0 {
                return Err(Error::Backend("injected worker failure".into()));
            }
            std::future::pending::<()>().await;
        }
        Ok(invocation)
    }
}

#[async_trait]
impl ImpactResolver for FailureWorkers {
    async fn resolve(&self, task: &Task, continuation: Option<&str>) -> Result<ResolutionPage> {
        let _invocation = self.before(task).await?;
        self.inner.resolve(task, continuation).await
    }
}

#[async_trait]
impl Materializer for FailureWorkers {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        let _invocation = self.before(task).await?;
        self.inner.materialize(task).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_worker_cancels_and_drains_siblings_before_explicit_retry() {
    let fixture = fanout_fixture();
    let changes = fixture.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, fixture)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    let workers = Arc::new(FailureWorkers {
        inner: runner.workers.clone(),
        activity: Arc::default(),
        failing: AtomicBool::new(true),
        entered: AtomicUsize::new(0),
        first_wave: Barrier::new(4),
    });
    let options = RunOptions {
        parallelism: 4,
        ..RunOptions::default()
    };
    let failure = tokio::time::timeout(
        Duration::from_secs(10),
        runner.run_with_workers(100, options.clone(), workers.clone(), workers.clone()),
    )
    .await
    .expect("failure path did not cancel blocked siblings")
    .unwrap_err();
    assert!(failure.to_string().contains("injected worker failure"));
    assert_eq!(workers.activity.started.load(Ordering::SeqCst), 4);
    workers.activity.assert_drained();
    assert!(!runner.engine.is_idle().await.unwrap());
    assert!(!runner.engine.tasks().is_empty());
    workers.failing.store(false, Ordering::SeqCst);
    tokio::time::timeout(
        Duration::from_secs(10),
        runner.run_with_workers(100, options, workers.clone(), workers.clone()),
    )
    .await
    .expect("retry did not converge")
    .unwrap();
    workers.activity.assert_drained();
    assert!(runner.engine.is_idle().await.unwrap());
    assert_eq!(runner.workers.outputs().await.len(), 16);
}

#[tokio::test]
async fn invalid_worker_and_admission_limits_fail_before_dispatch() {
    let fixture = commerce_scenario(1);
    let changes = fixture.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, fixture)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    let journal_len = runner.journal.len().await.unwrap();
    for options in [
        RunOptions {
            parallelism: 0,
            ..RunOptions::default()
        },
        RunOptions {
            admission_batch: 0,
            ..RunOptions::default()
        },
        RunOptions {
            max_steps: 0,
            ..RunOptions::default()
        },
        RunOptions {
            max_admitted_tasks: 0,
            ..RunOptions::default()
        },
        RunOptions {
            parallelism: 2,
            max_admitted_tasks: 1,
            ..RunOptions::default()
        },
        RunOptions {
            max_admitted_tasks: 1025,
            ..RunOptions::default()
        },
        RunOptions {
            parallelism: 1025,
            max_admitted_tasks: 1025,
            ..RunOptions::default()
        },
    ] {
        assert!(runner.run_with_options(100, options).await.is_err());
        assert_eq!(runner.journal.len().await.unwrap(), journal_len);
        assert!(runner.engine.tasks().is_empty());
        assert!(runner.workers.outputs().await.is_empty());
    }
    runner
        .run_with_options(100, RunOptions::default())
        .await
        .unwrap();
    assert_commerce_outputs(&runner, 1).await;
}

struct SlowJournal {
    inner: MemoryJournal,
}

#[async_trait]
impl Journal for SlowJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        tokio::time::sleep(Duration::from_millis(3)).await;
        self.inner.append(entry).await
    }
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

struct SlowBackend;

#[async_trait]
impl BackendFactory for SlowBackend {
    fn name(&self) -> &str {
        "delayed-journal"
    }
    async fn open(&self) -> Result<BackendHandles> {
        Ok(BackendHandles {
            store: Arc::new(SqliteStore::memory().await?),
            journal: Arc::new(SlowJournal {
                inner: MemoryJournal::default(),
            }),
            diagnostics: None,
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serialized_backend_delays_are_visible_as_bounded_result_backlog() {
    let fixture = commerce_scenario(4);
    let changes = fixture.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SlowBackend, fixture)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    let report = runner
        .run_with_options(
            100,
            RunOptions {
                parallelism: 4,
                worker_delay: Duration::from_millis(1),
                ..RunOptions::default()
            },
        )
        .await
        .unwrap();
    assert_report(&report, 4, 16, 8, 8);
    assert!(report.peak_result_backlog >= 2);
    assert!(report.result_wait.total_seconds > 0.0);
    assert!(report.result_wait.max_ms > 0.0);
    assert!(report.result_apply.total_seconds > 0.0);
    assert!(report.max_result_batch >= 2);
    assert!(report.application_batches < report.worker_execution.count as usize);
    assert!(report.result_apply.total_seconds >= report.result_batch_apply.total_seconds);
    assert_commerce_outputs(&runner, 4).await;
}
