use ripple_views::{scenario::*, *};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_sequential_workers_batch_real_inputs_and_reopen() {
    for policy in [SchedulingPolicy::RoundRobin, SchedulingPolicy::MaxLatency] {
        for file in [false, true] {
            for mode in [
                BatchCoordinatorMode::Sequential,
                BatchCoordinatorMode::Concurrent { operations: 4 },
            ] {
                let directory = tempfile::tempdir().unwrap();
                let backend: Box<dyn BackendFactory> = if file {
                    Box::new(SqliteFileBackend::new(directory.path()))
                } else {
                    Box::new(SqliteMemoryBackend)
                };
                let fixture = commerce_scenario(16);
                let configuration = fixture.configuration.clone();
                let changes = fixture.changes.clone();
                let mut runner =
                    BatchScenarioRunner::open_with_policy(backend.as_ref(), fixture, mode, policy)
                        .await
                        .unwrap();
                runner.ingest(changes, 8).await.unwrap();
                let report = runner
                    .run_with_options(BatchRunOptions {
                        max_inputs_per_task: 8,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert_eq!(report.completed_inputs, 64);
                assert_eq!(report.admitted_inputs, 64);
                assert!(report.admitted_batches < 64);
                assert_eq!(report.completed_batches, report.admitted_batches);
                assert!((2..=8).contains(&report.max_batch_inputs));
                assert!((1..=4).contains(&report.worker_peak));
                assert!((1..=4).contains(&report.entity_execution_peak));
                assert_eq!(
                    report
                        .batch_input_histogram
                        .iter()
                        .map(|(size, count)| size * count)
                        .sum::<usize>(),
                    64
                );
                for index in 0..16 {
                    let output = runner
                        .workers
                        .output(
                            &commerce_entity("Product", format!("product-{index:08}")),
                            "s-product",
                        )
                        .await
                        .unwrap();
                    assert_eq!(output.covered_through, 100);
                    assert_eq!(
                        output.value,
                        serde_json::json!([{"name":format!("Product {index}")},{"sku":format!("sku-{index}")},{"centAmount":index+100}])
                    );
                }
                let handles = runner.close().await.unwrap();
                let mut engine =
                    Engine::open_checkpointed(handles.store, handles.journal, configuration)
                        .await
                        .unwrap();
                assert!(engine.is_idle().await.unwrap());
                drop(engine);
                drop(handles.diagnostics);
                if file {
                    backend.open().await.unwrap();
                }
            }
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn arrivals_overlap_coordinator_and_task_caps_bound_worker_responsibility() {
    for mode in [
        BatchCoordinatorMode::Sequential,
        BatchCoordinatorMode::Concurrent { operations: 4 },
    ] {
        for cap in [1, 8] {
            let fixture = commerce_scenario(16);
            let changes = fixture.changes.clone();
            let mut runner = BatchScenarioRunner::open(&SqliteMemoryBackend, fixture, mode.clone())
                .await
                .unwrap();
            let report = runner
                .run_with_arrivals(
                    changes,
                    0,
                    8,
                    BatchRunOptions {
                        max_inputs_per_task: cap,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(report.ingested_changes, 16);
            assert_eq!(report.completed_inputs, 64);
            assert!(report.max_batch_inputs <= cap);
            assert!(report.worker_peak <= 4);
            assert!(report.entity_execution_peak <= 4);
            assert_eq!(runner.workers.outputs().await.len(), 32);
            runner.close().await.unwrap();
        }
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paginated_inputs_keep_their_batch_until_all_pages_settle() {
    for mode in [
        BatchCoordinatorMode::Sequential,
        BatchCoordinatorMode::Concurrent { operations: 4 },
    ] {
        let mut fixture = commerce_scenario(8);
        fixture.page_size = 1;
        fixture.changes.truncate(1);
        let price = fixture.changes[0].entity.clone();
        let targets = (0..8)
            .map(|index| Target {
                entity: commerce_entity("Variant", format!("variant-{index:08}")),
                metadata: Metadata::new(),
            })
            .collect();
        fixture
            .relationships
            .insert(("price-variant".into(), price), targets);
        let changes = fixture.changes.clone();
        let mut runner = BatchScenarioRunner::open(&SqliteMemoryBackend, fixture, mode)
            .await
            .unwrap();
        runner.ingest(changes, 4).await.unwrap();
        let report = runner
            .run_with_options(BatchRunOptions {
                max_inputs_per_task: 4,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(report.completed_inputs, 18);
        assert_eq!(runner.workers.outputs().await.len(), 9);
        assert!(report.worker_peak <= 4);
        runner.close().await.unwrap();
    }
}
