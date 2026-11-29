use super::*;
use crate::store::Layout;

#[test]
fn workload_rejects_multi_level_parent() {
    let toml = r#"
version = 1
seed = 1

[projects]
count = 1

[entities.Product]
count = 10

[entities.Variant]
count = 10
parent = "Product"

[entities.Price]
count = 10
parent = "Variant"

[[phases]]
name = "p"
timing = "benchmark"

[[phases.operations]]
count = 5
pattern = "distinct"
"#;
    let err = Workload::from_toml(toml).unwrap().compile().unwrap_err();
    assert!(err.to_string().contains("must be a root entity"));
}

#[test]
fn workload_rejects_distinct_exceeding_pool() {
    let toml = r#"
version = 1
seed = 1

[projects]
count = 1

[entities.Product]
count = 5

[[phases]]
name = "p"
timing = "benchmark"

[[phases.operations]]
count = 6
pattern = "distinct"
"#;
    let err = Workload::from_toml(toml).unwrap().compile().unwrap_err();
    assert!(err.to_string().contains("exceeds pool size"));
}

#[tokio::test]
async fn end_to_end_single_and_multi_entity_memory() {
    let toml = r#"
version = 1
seed = 42

[projects]
count = 2

[entities.Product]
count = 20

[entities.Variant]
count = 20
parent = "Product"

[[phases]]
name = "distinct"
timing = "benchmark"

[[phases.operations]]
count = 20
pattern = "distinct"

[[phases]]
name = "hot"
timing = "benchmark"

[[phases.operations]]
count = 30
pattern = "hot_set"
hot_projects = 1
hot_entities = 1
"#;
    let workload = Workload::from_toml(toml).unwrap();
    let compiled = workload.compile_plan().unwrap();

    for store_mode in [
        StoreMode::Direct,
        StoreMode::Batched {
            reads: true,
            writes: true,
            queue_capacity: 64,
            max_items: 256,
        },
    ] {
        let trace_writes = matches!(store_mode, StoreMode::Batched { .. });
        let config = RunConfig {
            layout: Layout::Memory,
            store_mode,
            ingestor: IngestorKind::Default,
            callers: 4,
            call_batch_size: 1,
            read_concurrency: None,
            max_cas_retries: 1024,
            trace_writes,
            db_dir: None,
            ..RunConfig::default()
        };
        let report = run_compiled(&compiled, config).await.unwrap();
        assert_eq!(report.phases.len(), 2);
        assert_eq!(report.phases[0].changes_completed, 20);
        assert_eq!(report.phases[1].changes_completed, 30);
        if trace_writes {
            assert!(report.phases[0].write_trace.is_some());
        }
    }
}
