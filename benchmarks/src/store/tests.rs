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
    let spec =
        include_str!("../../workloads/stores/hot-key.toml").replace("count = 1000", "count = 8");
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
    let spec = include_str!("../../workloads/stores/create-race.toml").replace("1000", "40");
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
    let spec = include_str!("../../workloads/stores/create-read.toml")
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
    let spec = include_str!("../../workloads/stores/create-read.toml")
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

#[test]
fn config_section_supports_kebab_and_snake_case_and_defaults() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [config]
        layout = "split-file"
        mode = "batched_write"
        callers = 16
        read_concurrency = 2
        batch_items = 128
        queue_capacity = 32
        max_attempts = 512
        force_conflicts = true
        trace_writes = true
        repetitions = 3

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "create"
        timing = "benchmark"

        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();

    let runs = resolve_runs(
        workload.config(),
        workload.matrix(),
        &ConfigOverrides::default(),
    )
    .unwrap();
    assert_eq!(runs.len(), 1);
    let run = &runs[0];
    assert!(run.matrix.is_none());
    assert_eq!(run.repetitions, 3);
    assert_eq!(run.config.layout, Layout::SplitFile);
    assert_eq!(run.config.callers, 16);
    assert_eq!(run.config.read_concurrency, Some(2));
    assert_eq!(run.config.max_attempts, 512);
    assert!(run.config.force_conflicts);
    assert!(run.config.trace_writes);
    assert!(matches!(
        run.config.mode,
        Mode::Batched {
            reads: false,
            writes: true,
            queue_capacity: 32,
            max_items: 128,
        }
    ));
}

#[test]
fn cli_overrides_config_including_boolean_negation_and_partial_mode_params() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [config]
        layout = "memory"
        mode = "batched-write"
        callers = 16
        batch_items = 128
        queue_capacity = 32
        force_conflicts = true
        trace_writes = true
        repetitions = 3

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "create"
        timing = "benchmark"

        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();

    let cli = ConfigOverrides {
        callers: Some(4),
        batch_items: Some(64),
        force_conflicts: Some(false),
        trace_writes: Some(false),
        ..ConfigOverrides::default()
    };
    let runs = resolve_runs(workload.config(), workload.matrix(), &cli).unwrap();
    assert_eq!(runs.len(), 1);
    let run = &runs[0];
    assert_eq!(run.repetitions, 3);
    assert_eq!(run.config.layout, Layout::Memory);
    assert_eq!(run.config.callers, 4);
    assert!(!run.config.force_conflicts);
    assert!(!run.config.trace_writes);
    assert!(matches!(
        run.config.mode,
        Mode::Batched {
            reads: false,
            writes: true,
            queue_capacity: 32,
            max_items: 64,
        }
    ));
}

#[test]
fn matrix_expands_cartesian_product_with_exclude_and_include() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [config]
        layout = "memory"
        repetitions = 2

        [matrix]
        mode = ["point", "batched-write"]
        callers = [8, 32]

        [[matrix.exclude]]
        layout = "memory"
        mode = "point"
        callers = 32

        [[matrix.include]]
        mode = "bulk"
        bulk_size = 16
        callers = 16

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "create"
        timing = "benchmark"

        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();

    let runs = resolve_runs(
        workload.config(),
        workload.matrix(),
        &ConfigOverrides::default(),
    )
    .unwrap();
    assert_eq!(runs.len(), 4);

    assert_eq!(runs[0].matrix.as_ref().unwrap().mode, Some(ModeKind::Point));
    assert_eq!(runs[0].matrix.as_ref().unwrap().callers, Some(8));
    assert!(matches!(runs[0].config.mode, Mode::Point));
    assert_eq!(runs[0].config.callers, 8);

    assert_eq!(
        runs[1].matrix.as_ref().unwrap().mode,
        Some(ModeKind::BatchedWrite)
    );
    assert_eq!(runs[1].matrix.as_ref().unwrap().callers, Some(8));

    assert_eq!(
        runs[2].matrix.as_ref().unwrap().mode,
        Some(ModeKind::BatchedWrite)
    );
    assert_eq!(runs[2].matrix.as_ref().unwrap().callers, Some(32));

    assert_eq!(runs[3].matrix.as_ref().unwrap().mode, Some(ModeKind::Bulk));
    assert_eq!(runs[3].matrix.as_ref().unwrap().bulk_size, Some(16));
    assert!(matches!(runs[3].config.mode, Mode::Bulk { size: 16 }));
    assert_eq!(runs[3].config.callers, 16);
    assert_eq!(runs[3].repetitions, 2);
}

#[test]
fn matrix_include_only_works_without_axes() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [[matrix.include]]
        mode = "point"

        [[matrix.include]]
        mode = "bulk"
        bulk_size = 8

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "create"
        timing = "benchmark"

        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();

    let runs = resolve_runs(
        workload.config(),
        workload.matrix(),
        &ConfigOverrides::default(),
    )
    .unwrap();
    assert_eq!(runs.len(), 2);
    assert!(matches!(runs[0].config.mode, Mode::Point));
    assert!(matches!(runs[1].config.mode, Mode::Bulk { size: 8 }));
}

#[test]
fn cli_pins_matrix_axis_without_duplicates() {
    let workload: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42

        [matrix]
        mode = ["point", "batched-write"]
        callers = [8, 32]

        [key_sets.products]
        role = "source"
        size = 1

        [[phases]]
        name = "create"
        timing = "benchmark"

        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();

    let cli = ConfigOverrides {
        callers: Some(16),
        ..ConfigOverrides::default()
    };
    let runs = resolve_runs(workload.config(), workload.matrix(), &cli).unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].config.callers, 16);
    assert_eq!(runs[1].config.callers, 16);
    assert_eq!(runs[0].matrix.as_ref().unwrap().callers, None);
}

#[test]
fn matrix_and_config_validation_rejects_invalid_specs() {
    let empty_matrix: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42
        [matrix]
        [key_sets.products]
        role = "source"
        size = 1
        [[phases]]
        name = "create"
        timing = "benchmark"
        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();
    assert!(
        resolve_runs(
            empty_matrix.config(),
            empty_matrix.matrix(),
            &ConfigOverrides::default()
        )
        .is_err()
    );

    let empty_axis: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42
        [matrix]
        callers = []
        [key_sets.products]
        role = "source"
        size = 1
        [[phases]]
        name = "create"
        timing = "benchmark"
        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();
    assert!(
        resolve_runs(
            empty_axis.config(),
            empty_axis.matrix(),
            &ConfigOverrides::default()
        )
        .is_err()
    );

    let all_excluded: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42
        [matrix]
        callers = [8]
        [[matrix.exclude]]
        callers = 8
        [key_sets.products]
        role = "source"
        size = 1
        [[phases]]
        name = "create"
        timing = "benchmark"
        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();
    assert!(
        resolve_runs(
            all_excluded.config(),
            all_excluded.matrix(),
            &ConfigOverrides::default()
        )
        .is_err()
    );

    let invalid_combo: Workload = toml::from_str(
        r#"
        version = 1
        seed = 42
        [config]
        mode = "point"
        trace_writes = true
        [key_sets.products]
        role = "source"
        size = 1
        [[phases]]
        name = "create"
        timing = "benchmark"
        [[phases.operations]]
        kind = "create"
        keys = "products"
        count = 1
        "#,
    )
    .unwrap();
    assert!(
        resolve_runs(
            invalid_combo.config(),
            invalid_combo.matrix(),
            &ConfigOverrides::default()
        )
        .is_err()
    );
}

#[test]
fn checked_in_store_workloads_have_valid_configs_and_matrices() {
    let specs = [
        include_str!("../../workloads/stores/create-read.toml"),
        include_str!("../../workloads/stores/create-race.toml"),
        include_str!("../../workloads/stores/hot-key.toml"),
        include_str!("../../workloads/stores/mixed.toml"),
    ];

    for spec in specs {
        let workload: Workload = toml::from_str(spec).unwrap();
        assert!(workload.config().is_some());
        assert!(workload.matrix().is_some());
        let compiled = workload.compile_plan().unwrap();
        let runs = resolve_runs(
            workload.config(),
            workload.matrix(),
            &ConfigOverrides::default(),
        )
        .unwrap();
        assert!(runs.len() > 1);
        for entry in runs {
            compiled.validate_config(&entry.config).unwrap();
        }
    }
}
