use ripple_views::{journal::MemoryJournal, scenario::*, storage::SqliteStore, *};
use std::sync::Arc;

async fn assert_commerce(backend: &dyn BackendFactory, count: usize) {
    let scenario = commerce_scenario(count);
    let mut changes = scenario.changes.clone();
    // Independent deterministic permutation, duplicates and older arrivals.
    for index in 0..count {
        let mut duplicate = changes[index].clone();
        duplicate.changed_at = 5;
        changes.push(duplicate);
    }
    let mut seed = 0xace_u64;
    for index in (1..changes.len()).rev() {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        changes.swap(index, seed as usize % (index + 1));
    }
    let mut runner = ScenarioRunner::open_checkpointed(backend, scenario)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    runner.run_until_idle(100, count * 8 + 32).await.unwrap();
    assert!(runner.engine.is_idle().await.unwrap());
    assert_eq!(runner.workers.outputs().await.len(), count * 2);
    // Oracle enumerates source facts directly, without walking impact edges.
    for index in 0..count {
        let price = commerce_entity("Price", format!("price-{index:08}"));
        let product = commerce_entity("Product", format!("product-{index:08}"));
        let price_output = runner.workers.output(&price, "s-price").await.unwrap();
        assert_eq!(price_output.covered_through, 100);
        assert_eq!(
            price_output.value,
            serde_json::json!([{ "centAmount": index + 100 }])
        );
        let product_output = runner.workers.output(&product, "s-product").await.unwrap();
        assert_eq!(product_output.covered_through, 100);
        assert_eq!(
            product_output.value,
            serde_json::json!([
                { "name": format!("Product {index}") },
                { "sku": format!("sku-{index}") },
                { "centAmount": index + 100 }
            ])
        );
    }
}

#[tokio::test]
async fn same_commerce_contract_on_both_backend_profiles() {
    assert_commerce(&SqliteMemoryBackend, 128).await;
    let directory = tempfile::tempdir().unwrap();
    assert_commerce(&SqliteFileBackend::new(directory.path()), 128).await;
}

#[tokio::test]
#[ignore = "explicit scale qualification; set RIPPLE_SCALE_ENTITIES (default 10000)"]
async fn scale_commerce() {
    let count = std::env::var("RIPPLE_SCALE_ENTITIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    let directory = tempfile::tempdir().unwrap();
    assert_commerce(&SqliteFileBackend::new(directory.path()), count).await;
}

async fn memory_engine(
    configuration: Configuration,
) -> (Engine, Arc<SqliteStore>, Arc<MemoryJournal>) {
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let engine = Engine::open(store.clone(), journal.clone(), configuration)
        .await
        .unwrap();
    (engine, store, journal)
}

fn price_change(time: u64) -> Change {
    Change {
        entity: commerce_entity("Price", "p"),
        changed_at: time,
        metadata: Metadata::new(),
    }
}

fn price_only() -> Configuration {
    let mut config = commerce_configuration();
    config.projects[0]
        .subscriptions
        .retain(|s| s.id == "s-price");
    config
}

#[tokio::test]
async fn exclusive_coverage_reconciles_current_not_captured_bounds() {
    let (mut engine, store, _) = memory_engine(price_only()).await;
    engine.ingest(price_change(10)).await.unwrap();
    assert!(engine.schedule(11, 10).await.unwrap().is_empty());
    let first = engine.schedule(12, 10).await.unwrap().remove(0);
    engine.ingest(price_change(14)).await.unwrap();
    engine.complete_refresh(&first.id, 12).await.unwrap();
    let state = store.get(&first.entity).await.unwrap().unwrap();
    assert_eq!(
        state.refreshes["s-price"].bounds,
        Some(Bounds {
            earliest: 12,
            latest: 14
        })
    );
    let next = engine.schedule(16, 10).await.unwrap().remove(0);
    engine.complete_refresh(&next.id, 14).await.unwrap();
    assert_eq!(
        store.get(&first.entity).await.unwrap().unwrap().refreshes["s-price"].bounds,
        Some(Bounds::at(14))
    );
    let last = engine.schedule(16, 10).await.unwrap().remove(0);
    engine.complete_refresh(&last.id, 18).await.unwrap();
    engine.ingest(price_change(14)).await.unwrap();
    assert!(engine.is_idle().await.unwrap());
    assert_eq!(
        store.get(&first.entity).await.unwrap().unwrap().refreshes["s-price"].covered_through,
        Some(18)
    );
}

#[tokio::test]
async fn maximum_latency_admits_continuous_burst() {
    let (mut engine, _, _) = memory_engine(price_only()).await;
    engine.ingest(price_change(10)).await.unwrap();
    engine.ingest(price_change(100)).await.unwrap();
    assert!(engine.schedule(39, 10).await.unwrap().is_empty());
    let task = engine.schedule(40, 10).await.unwrap().remove(0);
    assert_eq!(task.eligible_at, 40);
    assert_eq!(
        task.bounds,
        Bounds {
            earliest: 10,
            latest: 100
        }
    );
}

#[tokio::test]
async fn equal_time_metadata_and_new_revision_survive_old_resolver_completion() {
    let (mut engine, store, _) = memory_engine(commerce_configuration()).await;
    let mut change = price_change(10);
    change.metadata.insert("sku".into(), ["old".into()].into());
    engine.ingest(change.clone()).await.unwrap();
    let task = engine.schedule(10, 10).await.unwrap().remove(0);
    let original = store.get(&change.entity).await.unwrap().unwrap();
    engine.ingest(change.clone()).await.unwrap();
    assert_eq!(
        store.get(&change.entity).await.unwrap().unwrap().impacts["price-variant"].revision,
        original.impacts["price-variant"].revision
    );
    change.metadata.insert("sku".into(), ["new".into()].into());
    engine.ingest(change.clone()).await.unwrap();
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    let current = store.get(&change.entity).await.unwrap().unwrap();
    assert!(current.impacts["price-variant"].bounds.is_some());
    assert!(current.impacts["price-variant"].revision > original.impacts["price-variant"].revision);
    assert_eq!(current.metadata["sku"], ["old".into(), "new".into()].into());
}

#[tokio::test]
async fn completed_revision_reopens_and_record_lifetime_protects_recreation() {
    let (mut engine, store, _) = memory_engine(commerce_configuration()).await;
    let change = price_change(10);
    engine.ingest(change.clone()).await.unwrap();
    let first = engine.schedule(10, 10).await.unwrap().remove(0);
    engine
        .apply_resolution_page(
            &first.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    let completed = store.get(&change.entity).await.unwrap().unwrap();
    let revision = completed.impacts["price-variant"].revision;
    engine.ingest(change.clone()).await.unwrap();
    assert!(
        store.get(&change.entity).await.unwrap().unwrap().impacts["price-variant"].revision
            > revision
    );
    let old = engine.schedule(10, 10).await.unwrap().remove(0);
    let state = store.get(&change.entity).await.unwrap().unwrap();
    assert!(store.delete(&change.entity, &state.version).await.unwrap());
    engine.ingest(change.clone()).await.unwrap();
    engine
        .apply_resolution_page(
            &old.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
    let recreated = store.get(&change.entity).await.unwrap().unwrap();
    assert_ne!(old.record_lifetime, recreated.version.lifetime);
    assert!(recreated.impacts["price-variant"].bounds.is_some());
}

#[tokio::test]
async fn relevance_avoids_unused_branches_and_unknown_projects_are_rejected() {
    let (mut engine, store, _) = memory_engine(price_only()).await;
    engine.ingest(price_change(10)).await.unwrap();
    assert!(
        store
            .get(&price_change(10).entity)
            .await
            .unwrap()
            .unwrap()
            .impacts
            .is_empty()
    );
    let variant = Change {
        entity: commerce_entity("Variant", "v"),
        changed_at: 10,
        metadata: Metadata::new(),
    };
    engine.ingest(variant.clone()).await.unwrap();
    assert!(store.get(&variant.entity).await.unwrap().is_none());
    let mut unknown = price_change(10);
    unknown.entity.incarnation_id = "retired".into();
    assert!(engine.ingest(unknown).await.is_err());
}

#[tokio::test]
async fn paginated_fanout_keeps_original_bounds_and_rejects_cross_project_targets() {
    let (mut engine, store, _) = memory_engine(commerce_configuration()).await;
    engine.ingest(price_change(10)).await.unwrap();
    let task = engine.schedule(10, 10).await.unwrap().remove(0);
    let mut invalid = commerce_entity("Variant", "bad");
    invalid.project_id = "other".into();
    let valid = commerce_entity("Variant", "v1");
    assert!(
        engine
            .apply_resolution_page(
                &task.id,
                ResolutionPage {
                    targets: vec![
                        Target {
                            entity: valid.clone(),
                            metadata: Metadata::new()
                        },
                        Target {
                            entity: invalid.clone(),
                            metadata: Metadata::new()
                        },
                    ],
                    continuation: None
                }
            )
            .await
            .is_err()
    );
    assert!(store.get(&valid).await.unwrap().is_none());
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![Target {
                    entity: valid.clone(),
                    metadata: Metadata::new(),
                }],
                continuation: Some("page-2".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(engine.continuation(&task.id), Some("page-2".into()));
    assert_eq!(
        store.get(&valid).await.unwrap().unwrap().impacts["variant-product"].bounds,
        Some(Bounds::at(10))
    );
    assert!(
        engine
            .apply_resolution_page(
                &task.id,
                ResolutionPage {
                    targets: vec![],
                    continuation: Some("page-2".into())
                }
            )
            .await
            .is_err()
    );
    assert_eq!(engine.tasks().len(), 1);
    engine
        .apply_resolution_page(
            &task.id,
            ResolutionPage {
                targets: vec![],
                continuation: None,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn materialization_uses_oldest_read_and_orders_late_publication() {
    let mut scenario = commerce_scenario(1);
    let product = commerce_entity("Product", "product-00000000");
    let price = commerce_entity("Price", "price-00000000");
    scenario.sources.get_mut(&price).unwrap().fresh_through = 12;
    let workers = FixtureWorkers::new(scenario.clone());
    let subscription = scenario.configuration.projects[0]
        .subscriptions
        .iter()
        .find(|s| s.id == "s-product")
        .unwrap()
        .clone();
    let task = Task {
        id: "t".into(),
        entity: product.clone(),
        record_lifetime: "l".into(),
        bounds: Bounds::at(10),
        metadata: Metadata::new(),
        kind: WorkKind::Refresh { subscription },
        created_at: 12,
        eligible_at: 12,
    };
    assert_eq!(workers.materialize(&task).await.unwrap(), 12);
    workers
        .set_source(price.clone(), serde_json::json!({"centAmount": 200}), 90)
        .await;
    assert_eq!(workers.materialize(&task).await.unwrap(), 90);
    workers
        .set_source(price, serde_json::json!({"centAmount": 50}), 15)
        .await;
    assert_eq!(workers.materialize(&task).await.unwrap(), 90);
    assert_eq!(
        workers.output(&product, "s-product").await.unwrap().value[2]["centAmount"],
        200
    );
}

#[tokio::test]
async fn fixture_errors_preserve_work_and_nonconvergence_is_explicit() {
    let mut scenario = commerce_scenario(1);
    scenario.relationships.clear();
    let changes = scenario.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, scenario)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    assert!(runner.run_until_idle(100, 10).await.is_err());
    assert!(!runner.engine.is_idle().await.unwrap());
    let mut scenario = commerce_scenario(1);
    for source in scenario.sources.values_mut() {
        source.fresh_through = 10;
    }
    let changes = scenario.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, scenario)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    assert!(runner.run_until_idle(100, 10).await.is_err());
    assert!(!runner.engine.is_idle().await.unwrap());
}

#[tokio::test]
async fn seeded_interleavings_converge_to_latest_source_facts() {
    const COUNT: usize = 24;
    let mut scenario = commerce_scenario(COUNT);
    for source in scenario.sources.values_mut() {
        source.fresh_through = 10_000;
    }
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, scenario)
        .await
        .unwrap();
    let mut expected_amounts: Vec<_> = (0..COUNT).map(|index| index + 100).collect();
    let mut last_changed_at = [0_u64; COUNT];
    let mut seed = 9182_u64;
    let mut delayed = Vec::new();
    for step in 1..=600_u64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let index = seed as usize % COUNT;
        let entity = commerce_entity("Price", format!("price-{index:08}"));
        expected_amounts[index] = step as usize + 1000;
        last_changed_at[index] = step;
        runner
            .workers
            .set_source(
                entity.clone(),
                serde_json::json!({ "centAmount": expected_amounts[index] }),
                step + 1,
            )
            .await;
        let event = Change {
            entity,
            changed_at: step,
            metadata: Metadata::new(),
        };
        runner.engine.ingest(event.clone()).await.unwrap();
        if step % 7 == 0 {
            runner.engine.ingest(event).await.unwrap();
        }
        runner.engine.schedule(step, 8).await.unwrap();
        // Keep some publications unreconciled across later ingestion. Coverage
        // must be checked against those later bounds when the answer arrives.
        if step % 3 == 0 && !delayed.is_empty() {
            let (id, coverage): (String, u64) = delayed.remove(0);
            runner.engine.complete_refresh(&id, coverage).await.unwrap();
        }
        let tasks = runner.engine.tasks();
        for task in tasks.into_iter().take(3) {
            if delayed.iter().any(|(id, _)| id == &task.id) {
                continue;
            }
            match task.kind {
                WorkKind::Resolve { .. } => {
                    let page = runner
                        .workers
                        .resolve(&task, runner.engine.continuation(&task.id).as_deref())
                        .await
                        .unwrap();
                    runner
                        .engine
                        .apply_resolution_page(&task.id, page)
                        .await
                        .unwrap();
                }
                WorkKind::Refresh { .. } => {
                    let coverage = runner.workers.materialize(&task).await.unwrap();
                    delayed.push((task.id, coverage));
                }
            }
        }
    }
    for (id, coverage) in delayed {
        runner.engine.complete_refresh(&id, coverage).await.unwrap();
    }
    for (index, amount) in expected_amounts.iter().enumerate() {
        runner
            .workers
            .set_source(
                commerce_entity("Price", format!("price-{index:08}")),
                serde_json::json!({ "centAmount": amount }),
                10_000,
            )
            .await;
    }
    runner.run_until_idle(10_000, 1000).await.unwrap();
    for (index, amount) in expected_amounts.iter().enumerate() {
        let price = runner
            .workers
            .output(
                &commerce_entity("Price", format!("price-{index:08}")),
                "s-price",
            )
            .await
            .unwrap();
        let product = runner
            .workers
            .output(
                &commerce_entity("Product", format!("product-{index:08}")),
                "s-product",
            )
            .await
            .unwrap();
        assert_eq!(price.value[0]["centAmount"], *amount);
        assert_eq!(product.value[2]["centAmount"], *amount);
        assert!(price.covered_through > last_changed_at[index]);
        assert!(product.covered_through > last_changed_at[index]);
    }
}

#[tokio::test]
async fn type_cycle_relevance_terminates_for_an_acyclic_instance_hierarchy() {
    let configuration = Configuration {
        rules: vec![Rule {
            id: "children".into(),
            contract: "v1".into(),
            source_type: "Category".into(),
            target_type: "Category".into(),
        }],
        projects: vec![Project {
            id: "shop-a".into(),
            incarnation_id: "i1".into(),
            subscriptions: vec![Subscription {
                id: "categories".into(),
                view: ViewDefinition {
                    id: "categories".into(),
                    version: 1,
                    contract: "v1".into(),
                    entity_type: "Category".into(),
                    stability_period: 0,
                    max_latency: 30,
                },
            }],
        }],
    };
    let root = commerce_entity("Category", "root");
    let leaf = commerce_entity("Category", "leaf");
    let scenario = Scenario::new(configuration)
        .relationship(
            "children",
            root.clone(),
            vec![Target {
                entity: leaf.clone(),
                metadata: Metadata::new(),
            }],
        )
        .relationship("children", leaf.clone(), vec![])
        .source(root.clone(), serde_json::json!("root"), 100)
        .source(leaf.clone(), serde_json::json!("leaf"), 100)
        .assembly("categories", root.clone(), vec![root.clone()])
        .assembly("categories", leaf.clone(), vec![leaf.clone()]);
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, scenario)
        .await
        .unwrap();
    runner
        .ingest([Change {
            entity: root,
            changed_at: 10,
            metadata: Metadata::new(),
        }])
        .await
        .unwrap();
    runner.run_until_idle(100, 20).await.unwrap();
    assert_eq!(runner.workers.outputs().await.len(), 2);
}

#[tokio::test]
async fn identical_ids_in_separate_projects_keep_demand_and_outputs_isolated() {
    let mut scenario = commerce_scenario(1);
    let mut second = scenario.configuration.projects[0].clone();
    second.id = "shop-b".into();
    scenario.configuration.projects.push(second);
    let tenant_b = |mut entity: EntityRef| {
        entity.project_id = "shop-b".into();
        entity
    };
    let price_b = tenant_b(commerce_entity("Price", "price-00000000"));
    let variant_b = tenant_b(commerce_entity("Variant", "variant-00000000"));
    let product_b = tenant_b(commerce_entity("Product", "product-00000000"));
    scenario = scenario
        .relationship(
            "price-variant",
            price_b.clone(),
            vec![Target {
                entity: variant_b.clone(),
                metadata: Metadata::new(),
            }],
        )
        .relationship(
            "variant-product",
            variant_b.clone(),
            vec![Target {
                entity: product_b.clone(),
                metadata: Metadata::new(),
            }],
        )
        .source(price_b.clone(), serde_json::json!({"centAmount": 999}), 100)
        .source(variant_b.clone(), serde_json::json!({"sku": "b"}), 100)
        .source(product_b.clone(), serde_json::json!({"name": "B"}), 100)
        .assembly("s-price", price_b.clone(), vec![price_b.clone()])
        .assembly(
            "s-product",
            product_b.clone(),
            vec![product_b, variant_b, price_b.clone()],
        );
    let mut changes = scenario.changes.clone();
    changes.push(Change {
        entity: price_b.clone(),
        changed_at: 10,
        metadata: Metadata::new(),
    });
    let mut runner = ScenarioRunner::open_checkpointed(&SqliteMemoryBackend, scenario)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    runner.run_until_idle(100, 30).await.unwrap();
    assert_eq!(runner.workers.outputs().await.len(), 4);
    assert_eq!(
        runner
            .workers
            .output(&price_b, "s-price")
            .await
            .unwrap()
            .value[0]["centAmount"],
        999
    );
    assert_eq!(
        runner
            .workers
            .output(&commerce_entity("Price", "price-00000000"), "s-price")
            .await
            .unwrap()
            .value[0]["centAmount"],
        100
    );
}

#[tokio::test]
async fn category_fanout_crosses_many_pages_and_refreshes_every_product() {
    const PRODUCTS: usize = 129;
    let mut scenario = commerce_scenario(PRODUCTS);
    scenario.page_size = 17;
    scenario.configuration.rules.push(Rule {
        id: "category-products".into(),
        contract: "category/v1".into(),
        source_type: "Category".into(),
        target_type: "Product".into(),
    });
    let category = commerce_entity("Category", "sale");
    scenario.changes = vec![Change {
        entity: category.clone(),
        changed_at: 10,
        metadata: Metadata::new(),
    }];
    scenario.sources.insert(
        category.clone(),
        SourceDocument {
            value: serde_json::json!({"category": "Sale"}),
            fresh_through: 105,
        },
    );
    let mut targets = Vec::new();
    for index in 0..PRODUCTS {
        let product = commerce_entity("Product", format!("product-{index:08}"));
        scenario
            .assemblies
            .get_mut(&("s-product".into(), product.clone()))
            .unwrap()
            .push(category.clone());
        targets.push(Target {
            entity: product,
            metadata: Metadata::new(),
        });
    }
    scenario
        .relationships
        .insert(("category-products".into(), category), targets);
    let changes = scenario.changes.clone();
    let directory = tempfile::tempdir().unwrap();
    let mut runner =
        ScenarioRunner::open_checkpointed(&SqliteFileBackend::new(directory.path()), scenario)
            .await
            .unwrap();
    runner.ingest(changes).await.unwrap();
    let report = runner.run_until_idle(100, 100).await.unwrap();
    assert_eq!(report.resolver_pages, PRODUCTS.div_ceil(17));
    assert_eq!(report.materializations, PRODUCTS);
    assert_eq!(runner.workers.outputs().await.len(), PRODUCTS);
    for index in 0..PRODUCTS {
        let product = commerce_entity("Product", format!("product-{index:08}"));
        let output = runner.workers.output(&product, "s-product").await.unwrap();
        assert_eq!(
            output.value,
            serde_json::json!([
                {"name": format!("Product {index}")}, {"sku": format!("sku-{index}")},
                {"centAmount": index + 100}, {"category": "Sale"}
            ])
        );
        assert_eq!(output.covered_through, 100);
    }
    for entry in runner.journal.replay().await.unwrap() {
        if let JournalEvent::TaskCreated(task) = entry.event {
            assert_eq!(task.bounds, Bounds::at(10));
        }
    }
}
