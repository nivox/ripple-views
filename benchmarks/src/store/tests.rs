use super::*;

#[test]
fn reads_require_explicit_creation_of_their_hit_keys() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "unseeded"
        timing = "benchmark"

        [[phases.operations]]
        kind = "read"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();
    assert!(
        workload
            .compile()
            .err()
            .unwrap()
            .to_string()
            .contains("no eligible keys")
    );
}

#[tokio::test]
async fn forced_first_attempts_exercise_conflict_retries() {
    let spec = include_str!("../../workloads/hot-key.toml").replace("count = 1000", "count = 8");
    let workload = toml::from_str(&spec).unwrap();
    let report = run(
        workload,
        RunConfig {
            layout: Layout::Memory,
            callers: 4,
            force_conflicts: true,
            trace_writes: true,
            mode: Mode::Batched {
                reads: true,
                writes: true,
                queue_capacity: 8,
                max_items: 8,
            },
            ..RunConfig::default()
        },
    )
    .await
    .unwrap();
    let phase = &report.phases[1];
    let operations = &phase.operations[0];
    assert_eq!(phase.forced_first_attempt_conflicts, 3);
    assert_eq!(operations.completed, 8);
    assert!(operations.conflicts >= 3);
    assert_eq!(operations.cas_attempts, 8 + operations.conflicts);
    assert_eq!(operations.rereads, operations.conflicts);
    let setup = &report.phases[0].write_trace.as_ref().unwrap().source;
    assert_eq!(setup.batch_sizes, BTreeMap::from([(1, 1)]));
    let trace = phase.write_trace.as_ref().unwrap();
    assert_eq!(trace.source.point_calls, operations.cas_attempts as u64);
    assert_eq!(trace.source.bulk_calls, 0);
    assert_eq!(trace.source.batch_sizes[&1], operations.cas_attempts);
    assert_eq!(
        trace.source.reply_handoff_ms.as_ref().unwrap().count,
        operations.cas_attempts
    );
    assert_eq!(
        trace.source.inter_call_gap_ms.as_ref().unwrap().count,
        operations.cas_attempts - 1
    );
    assert!(trace.view.backend_ms.is_none());
}

#[tokio::test]
async fn bulk_create_race_completes_even_with_one_caller() {
    let spec = include_str!("../../workloads/create-race.toml").replace("1000", "40");
    let workload = toml::from_str(&spec).unwrap();
    let report = run(
        workload,
        RunConfig {
            layout: Layout::Memory,
            mode: Mode::Bulk { size: 8 },
            callers: 1,
            ..RunConfig::default()
        },
    )
    .await
    .unwrap();
    let phase = &report.phases[0];
    assert_eq!(phase.operations[0].completed, 40);
    let reads = &phase.operations[1];
    assert_eq!(reads.completed, 80);
    assert!(reads.hits >= 40);
    assert_eq!(reads.hits + reads.misses, reads.completed);
    assert_eq!(phase.native_calls.view.write_items, 40);
    assert_eq!(phase.native_calls.view.read_items, 80);
    assert_eq!(phase.native_calls.view.read, 0);
}

#[tokio::test]
async fn caller_bulk_requests_remain_intact_below_the_batcher_cap() {
    let spec = include_str!("../../workloads/create-read.toml")
        .replace("10000", "20")
        .replace("1000", "32");
    let direct = run(
        toml::from_str(&spec).unwrap(),
        RunConfig {
            layout: Layout::Memory,
            write_many_size: Some(8),
            ..RunConfig::default()
        },
    )
    .await
    .unwrap();
    let wrapped = run(
        toml::from_str(&spec).unwrap(),
        RunConfig {
            layout: Layout::Memory,
            write_many_size: Some(8),
            mode: Mode::Batched {
                reads: false,
                writes: true,
                queue_capacity: 8,
                max_items: 4,
            },
            ..RunConfig::default()
        },
    )
    .await
    .unwrap();

    for trial in [&direct, &wrapped] {
        let creates = &trial.phases[0];
        assert_eq!(creates.planned_write_requests, 4);
        assert_eq!(creates.native_calls.source.write_many, 4);
        assert_eq!(creates.native_calls.source.write, 0);
        assert_eq!(creates.native_calls.source.write_items, 32);
        assert_eq!(trial.phases[1].native_calls.source.read, 20);
    }
}

#[tokio::test]
async fn explicit_read_size_is_independent_of_mode_and_setup_writes() {
    let spec = include_str!("../../workloads/create-read.toml")
        .replace("10000", "32")
        .replace("1000", "32");

    for mode in [
        Mode::Point,
        Mode::Batched {
            reads: true,
            writes: false,
            queue_capacity: 8,
            max_items: 4,
        },
    ] {
        let report = run(
            toml::from_str(&spec).unwrap(),
            RunConfig {
                layout: Layout::Memory,
                mode,
                read_many_size: Some(8),
                write_many_size: Some(16),
                ..RunConfig::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(report.phases[0].native_calls.source.write_many, 2);
        let reads = &report.phases[1];
        assert_eq!(reads.planned_read_requests, 4);
        assert_eq!(reads.native_calls.source.read, 0);
        assert_eq!(reads.native_calls.source.read_many, 4);
        assert_eq!(reads.native_calls.source.read_items, 32);
    }
}
