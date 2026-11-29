use super::{RunConfig, Workload, resolve_runs, run_compiled};
use crate::{ingestion::StoreMode, store::Layout};
use std::path::Path;

#[test]
fn checked_in_pipeline_workloads_compile() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("workloads")
        .join("pipeline");
    let entries: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "toml"))
        .collect();
    assert!(
        !entries.is_empty(),
        "expected checked-in pipeline workloads"
    );
    for path in entries {
        let w = Workload::load(&path).unwrap();
        w.compile_plan().unwrap();
        let runs = resolve_runs(w.config(), w.matrix(), &Default::default()).unwrap();
        assert!(!runs.is_empty());
    }
}

#[tokio::test]
async fn end_to_end_pipeline_multi_hop_coalescing_overflow_and_failures() {
    let toml = r#"
version = 1
seed = 7

[projects]
count = 2
instances_per_view = 2

[views.ProductView]
root = "Product"
stability_period_ms = 2
max_latency_ms = 5

[entities.Product]
count = 30

[entities.Variant]
count = 30
parent = "Product"
fanout = 2

[entities.Price]
count = 30
parent = "Variant"
fanout = 2

[[phases]]
name = "preseed"
timing = "setup"
drain = false

[[phases.operations]]
entities = ["Price"]
count = 20
pattern = "distinct"

[[phases]]
name = "live"
timing = "benchmark"
drain = true

[[phases.operations]]
entities = ["Price", "Variant", "Product"]
count = 40
pattern = "uniform"

[[phases.operations]]
entities = ["Price"]
count = 15
pattern = "hot_set"
hot_projects = 1
hot_entities = 2
"#;

    let workload = Workload::from_toml(toml).unwrap();
    let compiled = workload.compile_plan().unwrap();
    let cfg = RunConfig {
        layout: Layout::Memory,
        store_mode: StoreMode::Batched {
            reads: true,
            writes: true,
            queue_capacity: 16,
            max_items: 32,
        },
        callers: 4,
        max_ready_sources: 8,
        source_low_watermark: 2,
        max_ready_views: 8,
        view_low_watermark: 2,
        refill_page_size: 4,
        observer_channel_capacity: 4,
        resolver_workers: 2,
        materializer_workers: 2,
        resolver_batch_size: 4,
        materializer_batch_size: 4,
        resolver_failure_percent: 10,
        materializer_failure_percent: 10,
        ..Default::default()
    };

    let report = run_compiled(&compiled, cfg).await.unwrap();
    assert_eq!(report.phases.len(), 2);
    assert_eq!(report.phases[1].changes_completed, 55);
    assert!(report.phases[1].refreshes_completed > 0);
}

#[tokio::test]
async fn multi_role_and_dual_instance_with_specialized_workers() {
    let toml = r#"
version = 1
seed = 11

[projects]
count = 2
instances_per_view = 2

[views.ProductView]
root = "Product"

[entities.Product]
count = 20

[entities.Store]
count = 20
parent = "Product"
fanout = 2
relationships = 2

[[phases]]
name = "multi-role"
timing = "benchmark"
drain = true

[[phases.operations]]
entities = ["Store", "Product"]
count = 40
pattern = "uniform"
"#;

    let workload = Workload::from_toml(toml).unwrap();
    let compiled = workload.compile_plan().unwrap();
    let cfg = RunConfig {
        layout: Layout::Memory,
        callers: 4,
        resolver_workers: 2,
        materializer_workers: 2,
        specialize_workers: true,
        ..Default::default()
    };

    let report = run_compiled(&compiled, cfg).await.unwrap();
    assert_eq!(report.phases[0].changes_completed, 40);
    assert!(report.phases[0].refreshes_completed > 0);
}

#[tokio::test]
async fn poisoned_project_isolation_drains_healthy_projects() {
    let toml = r#"
version = 1
seed = 19

[projects]
count = 3
instances_per_view = 1

[views.ProductView]
root = "Product"

[entities.Product]
count = 20

[entities.Variant]
count = 20
parent = "Product"
fanout = 1

[[phases]]
name = "poisoned"
timing = "benchmark"
drain = true

[[phases.operations]]
entities = ["Variant", "Product"]
count = 60
pattern = "uniform"
"#;

    let workload = Workload::from_toml(toml).unwrap();
    let compiled = workload.compile_plan().unwrap();
    let cfg = RunConfig {
        layout: Layout::Memory,
        callers: 4,
        resolver_workers: 2,
        materializer_workers: 2,
        poisoned_projects: 1,
        retry_base_backoff_ms: 200,
        circuit_breaker_threshold: 2,
        circuit_breaker_backoff_ms: 200,
        ..Default::default()
    };

    let report = run_compiled(&compiled, cfg).await.unwrap();
    assert_eq!(report.phases[0].changes_completed, 60);
    assert!(report.phases[0].failures_injected > 0);
    assert!(report.phases[0].refreshes_completed > 0);
}

#[tokio::test]
async fn concurrent_background_gc_evicts_settled_and_verifies() {
    let toml = r#"
version = 1
seed = 23

[projects]
count = 2
instances_per_view = 1

[views.ProductView]
root = "Product"

[entities.Product]
count = 40

[entities.Variant]
count = 40
parent = "Product"
fanout = 1

[[phases]]
name = "preseed"
timing = "setup"
drain = true

[[phases.operations]]
entities = ["Variant"]
count = 60
pattern = "distinct"

[[phases]]
name = "live"
timing = "benchmark"
drain = true

[[phases.operations]]
entities = ["Variant", "Product"]
count = 40
pattern = "uniform"
"#;

    let workload = Workload::from_toml(toml).unwrap();
    let compiled = workload.compile_plan().unwrap();
    let cfg = RunConfig {
        layout: Layout::Memory,
        callers: 4,
        resolver_workers: 2,
        materializer_workers: 2,
        gc_interval_ms: 10,
        gc_retention_ms: 1,
        gc_batch_limit: 64,
        ..Default::default()
    };

    let report = run_compiled(&compiled, cfg).await.unwrap();
    assert_eq!(report.phases.len(), 2);
    assert!(
        report.phases[1].native_calls.source.scan_settled > 0
            || report.phases[1].native_calls.view.scan_settled > 0
    );
}
