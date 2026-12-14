use ripple_views::config::{
    CatalogChanged, CatalogManager, CatalogStores, CompiledExpansion, CompiledProgress,
    ConfigError, ConfigStoreErrorKind, FileProjectStore, FileRelationshipStore,
    FileSourceTypeStore, FileViewDefinitionStore, InMemoryProjectStore, InMemoryRelationshipStore,
    InMemorySourceTypeStore, InMemoryViewDefinitionStore, ProjectStore, ProjectViewError,
};
use ripple_views::model::{
    Project, ProjectViewConfig, SourceEntityType, SourceRelationship, ViewDefinition,
    ViewDependency, ViewInstanceState,
};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn dedicated_file_stores_compile_catalog_and_resolve_project_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    let source_types_path = dir.path().join("source_types.json");
    let relationships_path = dir.path().join("relationships.json");
    let views_path = dir.path().join("views.json");
    let projects_path = dir.path().join("projects.json");

    std::fs::write(
        &source_types_path,
        r#"{
          "source_types": {
            "Product": {},
            "Variant": {},
            "Price": {},
            "Category": {}
          }
        }"#,
    )
    .unwrap();

    std::fs::write(
        &relationships_path,
        r#"{
          "relationships": {
            "product-variants": { "owner_type": "Product", "related_type": "Variant" },
            "variant-prices": { "owner_type": "Variant", "related_type": "Price" },
            "category-children": { "owner_type": "Category", "related_type": "Category", "recursive": true },
            "category-products": { "owner_type": "Product", "related_type": "Category" }
          }
        }"#,
    )
    .unwrap();

    std::fs::write(
        &views_path,
        r#"{
          "views": {
            "products-price": {
              "root_entity_type": "Product",
              "stability_period": 2,
              "max_latency": 30,
              "dependencies": {
                "prices": {
                  "input_type": "Price",
                  "path": ["variant-prices", "product-variants"]
                },
                "descendant-products": {
                  "input_type": "Category",
                  "path": ["category-children", "category-products"]
                }
              }
            }
          }
        }"#,
    )
    .unwrap();

    std::fs::write(
        &projects_path,
        r#"{
          "projects": {
            "shop-eu": {
              "views": {
                "products-price": {
                  "instances": {
                    "main": { "status": "active", "current": { "incarnation": "cluster-a", "phase": "ready", "destination": "dest-cluster-a" } },
                    "ab-test": { "status": "migrating", "current": { "incarnation": "cluster-b", "phase": "ready", "destination": "dest-cluster-b" }, "target": { "incarnation": "cluster-c", "phase": "refreshing", "destination": "dest-cluster-c" } }
                  }
                }
              }
            }
          }
        }"#,
    )
    .unwrap();

    let stores = CatalogStores {
        source_types: Arc::new(FileSourceTypeStore::from_path(&source_types_path).unwrap()),
        relationships: Arc::new(FileRelationshipStore::from_path(&relationships_path).unwrap()),
        views: Arc::new(FileViewDefinitionStore::from_path(&views_path).unwrap()),
    };
    let project_store = FileProjectStore::from_path(&projects_path).unwrap();

    let manager = CatalogManager::new(stores).await.unwrap();
    let catalog = manager.current();
    assert_eq!(catalog.epoch(), 1);

    let project = project_store.get_project("shop-eu").await.unwrap().unwrap();
    let resolved = catalog.resolve_project(&project);
    assert_eq!(resolved.errors(), &[]);
    assert!(resolved.is_view_active("products-price"));
    assert!(!resolved.is_view_active("unknown"));

    assert!(resolved.is_incarnation_tracked("products-price", "main", "cluster-a"));
    assert!(resolved.is_incarnation_tracked("products-price", "ab-test", "cluster-b"));
    assert!(resolved.is_incarnation_tracked("products-price", "ab-test", "cluster-c"));
    assert_eq!(resolved.active_view_incarnations("products-price").len(), 3);

    let direct = resolved.direct_views("Product");
    assert_eq!(direct.len(), 3);

    let price_impacts = resolved.initial_impacts("Price");
    assert_eq!(price_impacts.len(), 1);
    assert_eq!(price_impacts[0].relationship_id.as_ref(), "variant-prices");
    assert_eq!(price_impacts[0].continuations.len(), 1);

    assert_eq!(
        catalog.expand("products-price", "prices", "variant-prices"),
        Some(&CompiledExpansion {
            repeat_relationship: None,
            next: CompiledProgress::Resolve {
                relationship_id: Arc::from("product-variants"),
            },
        })
    );
    assert_eq!(
        catalog.expand("products-price", "prices", "product-variants"),
        Some(&CompiledExpansion {
            repeat_relationship: None,
            next: CompiledProgress::Refresh,
        })
    );
    assert_eq!(
        catalog.expand("products-price", "descendant-products", "category-children"),
        Some(&CompiledExpansion {
            repeat_relationship: Some(Arc::from("category-children")),
            next: CompiledProgress::Resolve {
                relationship_id: Arc::from("category-products"),
            },
        })
    );
}

#[test]
fn file_stores_reject_unknown_fields_malformed_json_and_duplicate_keys() {
    let unknown_field = r#"{ "source_types": { "Product": { "extra": true } } }"#;
    let err = FileSourceTypeStore::from_json_str(unknown_field)
        .err()
        .unwrap();
    assert_eq!(err.kind(), ConfigStoreErrorKind::InvalidData);

    let malformed = r#"{ "relationships": { "#;
    let err = FileRelationshipStore::from_json_str(malformed)
        .err()
        .unwrap();
    assert_eq!(err.kind(), ConfigStoreErrorKind::InvalidData);

    let duplicate_key = r#"{
      "projects": {
        "shop-a": { "views": {} },
        "shop-a": { "views": {} }
      }
    }"#;
    let err = FileProjectStore::from_json_str(duplicate_key)
        .err()
        .unwrap();
    assert_eq!(err.kind(), ConfigStoreErrorKind::InvalidData);
}

fn active_project(id: &str, view_id: &str, incarnation: &str) -> Project {
    project_with_state(
        id,
        view_id,
        "main",
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: incarnation.into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: format!("dest-{incarnation}").into(),
                },
            },
        },
    )
}

fn project_with_state(
    id: &str,
    view_id: &str,
    instance_id: &str,
    state: ViewInstanceState,
) -> Project {
    Project {
        id: id.into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([(
            view_id.into(),
            ProjectViewConfig {
                instances: BTreeMap::from([(instance_id.into(), state)]),
            },
        )]),
    }
}

fn base_in_memory_stores() -> (
    Arc<InMemorySourceTypeStore>,
    Arc<InMemoryRelationshipStore>,
    Arc<InMemoryViewDefinitionStore>,
    Arc<InMemoryProjectStore>,
    CatalogStores,
) {
    let source_types = Arc::new(InMemorySourceTypeStore::new([
        SourceEntityType {
            id: "Product".into(),
        },
        SourceEntityType { id: "Price".into() },
    ]));
    let relationships = Arc::new(InMemoryRelationshipStore::new([SourceRelationship {
        id: "product-prices".into(),
        owner_type: "Product".into(),
        related_type: "Price".into(),
        recursive: false,
    }]));
    let views = Arc::new(InMemoryViewDefinitionStore::new([ViewDefinition {
        id: "products-price".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![ViewDependency {
            id: "prices".into(),
            input_type: "Price".into(),
            path: vec!["product-prices".into()],
        }],
        stability_period: 2,
        max_latency: 30,
    }]));
    let projects = Arc::new(InMemoryProjectStore::new([active_project(
        "shop-a",
        "products-price",
        "cluster-a",
    )]));
    let bundle = CatalogStores {
        source_types: source_types.clone(),
        relationships: relationships.clone(),
        views: views.clone(),
    };
    (source_types, relationships, views, projects, bundle)
}

#[tokio::test]
async fn project_store_serves_updates_on_demand_without_catalog_epoch_bump() {
    let (_, _, _, projects, stores) = base_in_memory_stores();
    let manager = CatalogManager::new(stores).await.unwrap();
    let catalog = manager.current();
    assert_eq!(catalog.epoch(), 1);

    projects.upsert(active_project("shop-b", "products-price", "cluster-a"));

    let batch = projects
        .get_projects(&["shop-a", "shop-b", "shop-a", "missing"])
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch.contains_key("shop-a"));
    assert!(batch.contains_key("shop-b"));
    assert!(!batch.contains_key("missing"));

    let resolved_b = catalog.resolve_project(&batch["shop-b"]);
    assert!(resolved_b.is_view_active("products-price"));
    assert_eq!(manager.current().epoch(), 1);

    projects.remove("shop-b");
    assert!(projects.get_project("shop-b").await.unwrap().is_none());
}

#[tokio::test]
async fn catalog_refresh_adds_new_types_relationships_and_views() {
    let (source_types, relationships, views, projects, stores) = base_in_memory_stores();
    let manager = CatalogManager::new(stores).await.unwrap();

    source_types.upsert(SourceEntityType { id: "Store".into() });
    relationships.upsert(SourceRelationship {
        id: "product-store".into(),
        owner_type: "Product".into(),
        related_type: "Store".into(),
        recursive: false,
    });
    views.upsert(ViewDefinition {
        id: "products-store".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![ViewDependency {
            id: "store".into(),
            input_type: "Store".into(),
            path: vec!["product-store".into()],
        }],
        stability_period: 1,
        max_latency: 10,
    });
    projects.upsert(Project {
        id: "shop-a".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([
            (
                "products-price".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "cluster-a".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-cluster-a".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
            (
                "products-store".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "cluster-a".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-cluster-a".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
        ]),
    });

    let epoch = manager.refresh().await.unwrap();
    assert_eq!(epoch, 2);
    let catalog = manager.current();
    let project = projects.get_project("shop-a").await.unwrap().unwrap();
    let resolved = catalog.resolve_project(&project);
    assert_eq!(resolved.errors(), &[]);
    assert!(resolved.is_view_active("products-store"));
    assert_eq!(resolved.initial_impacts("Store").len(), 1);
}

#[tokio::test]
async fn view_instance_seven_state_lifecycle_and_partial_error_isolation() {
    let (_, _, _, _, stores) = base_in_memory_stores();
    let manager = CatalogManager::new(stores).await.unwrap();
    let catalog = manager.current();

    // 1. Initializing: no live routes tracked yet.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Initializing,
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(!r.is_view_active("products-price"));
    assert!(r.direct_views("Product").is_empty());
    assert!(r.initial_impacts("Price").is_empty());

    // 2. Refreshing: c1 is tracked while out-of-band backfill runs.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Refreshing {
                    destination: "dest-c1".into(),
                },
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(r.is_incarnation_tracked("products-price", "main", "c1"));
    assert_eq!(r.direct_views("Product").len(), 1);
    assert_eq!(r.initial_impacts("Price").len(), 1);

    // 3. Active Ready: c1 is live.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c1".into(),
                },
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(r.is_incarnation_tracked("products-price", "main", "c1"));

    // 4. Migrating (Ready c1, Initializing c2): only c1 is tracked while c2 storage initializes.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Migrating {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c1".into(),
                },
            },
            target: ripple_views::model::IncarnationState {
                incarnation: "c2".into(),
                phase: ripple_views::model::IncarnationPhase::Initializing,
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(r.is_incarnation_tracked("products-price", "main", "c1"));
    assert!(!r.is_incarnation_tracked("products-price", "main", "c2"));
    assert_eq!(r.direct_views("Product").len(), 1);

    // 5. Migrating (Ready c1, Refreshing c2): both c1 and c2 are tracked.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Migrating {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c1".into(),
                },
            },
            target: ripple_views::model::IncarnationState {
                incarnation: "c2".into(),
                phase: ripple_views::model::IncarnationPhase::Refreshing {
                    destination: "dest-c2".into(),
                },
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(r.is_incarnation_tracked("products-price", "main", "c1"));
    assert!(r.is_incarnation_tracked("products-price", "main", "c2"));
    assert_eq!(r.direct_views("Product").len(), 2);

    // 6. Migrating (Ready c1, Ready c2): both c1 and c2 remain tracked awaiting cutover.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Migrating {
            current: ripple_views::model::IncarnationState {
                incarnation: "c1".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c1".into(),
                },
            },
            target: ripple_views::model::IncarnationState {
                incarnation: "c2".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c2".into(),
                },
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(r.is_incarnation_tracked("products-price", "main", "c1"));
    assert!(r.is_incarnation_tracked("products-price", "main", "c2"));

    // 7. Cutover complete -> Active(c2): c1 is no longer tracked.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Active {
            current: ripple_views::model::IncarnationState {
                incarnation: "c2".into(),
                phase: ripple_views::model::IncarnationPhase::Ready {
                    destination: "dest-c2".into(),
                },
            },
        },
    );
    let r = catalog.resolve_project(&p);
    assert!(!r.is_incarnation_tracked("products-price", "main", "c1"));
    assert!(r.is_incarnation_tracked("products-price", "main", "c2"));

    // 8. Disabled: nothing is tracked.
    let p = project_with_state(
        "shop-a",
        "products-price",
        "main",
        ViewInstanceState::Disabled,
    );
    let r = catalog.resolve_project(&p);
    assert!(!r.is_view_active("products-price"));
    assert!(r.direct_views("Product").is_empty());

    // 9. Partial failure isolation: unknown view_id and invalid migration instance
    //    report errors without failing valid views/instances on the same project.
    let p = Project {
        id: "shop-a".into(),
        status: ripple_views::model::ProjectStatus::Active,
        views: BTreeMap::from([
            (
                "products-price".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([
                        (
                            "main".into(),
                            ViewInstanceState::Active {
                                current: ripple_views::model::IncarnationState {
                                    incarnation: "c2".into(),
                                    phase: ripple_views::model::IncarnationPhase::Ready {
                                        destination: "dest-c2".into(),
                                    },
                                },
                            },
                        ),
                        (
                            "broken-mig".into(),
                            ViewInstanceState::Migrating {
                                current: ripple_views::model::IncarnationState {
                                    incarnation: "c2".into(),
                                    phase: ripple_views::model::IncarnationPhase::Ready {
                                        destination: "dest-c2".into(),
                                    },
                                },
                                target: ripple_views::model::IncarnationState {
                                    incarnation: "c2".into(),
                                    phase: ripple_views::model::IncarnationPhase::Ready {
                                        destination: "dest-c2-other".into(),
                                    },
                                },
                            },
                        ),
                    ]),
                },
            ),
            (
                "unknown-view".into(),
                ProjectViewConfig {
                    instances: BTreeMap::from([(
                        "main".into(),
                        ViewInstanceState::Active {
                            current: ripple_views::model::IncarnationState {
                                incarnation: "c1".into(),
                                phase: ripple_views::model::IncarnationPhase::Ready {
                                    destination: "dest-c1".into(),
                                },
                            },
                        },
                    )]),
                },
            ),
        ]),
    };
    let r = catalog.resolve_project(&p);
    assert!(r.has_errors());
    assert_eq!(r.errors().len(), 2);
    assert!(r.errors().iter().any(|e| matches!(
        e,
        ProjectViewError::UnknownView { view_id, .. } if view_id.as_ref() == "unknown-view"
    )));
    assert!(r.errors().iter().any(|e| matches!(
        e,
        ProjectViewError::InvalidMigrationIncarnations { instance_id, .. } if instance_id.as_ref() == "broken-mig"
    )));
    // Valid view/instance still routes normally:
    assert!(r.is_view_active("products-price"));
    assert!(r.is_incarnation_tracked("products-price", "main", "c2"));
    assert_eq!(r.direct_views("Product").len(), 1);
    assert_eq!(r.initial_impacts("Price").len(), 1);
}

#[tokio::test]
async fn evolution_guardrails_enforce_relationship_immutability_and_dependency_path_immutability() {
    let (source_types, relationships, views, _, stores) = base_in_memory_stores();
    let manager = CatalogManager::new(stores).await.unwrap();

    // 1. Mutating an existing relationship is rejected.
    relationships.upsert(SourceRelationship {
        id: "product-prices".into(),
        owner_type: "Product".into(),
        related_type: "Price".into(),
        recursive: true,
    });
    let err = manager.refresh().await.unwrap_err();
    assert!(matches!(
        err,
        ConfigError::ImmutableRelationshipChanged { .. }
    ));
    relationships.upsert(SourceRelationship {
        id: "product-prices".into(),
        owner_type: "Product".into(),
        related_type: "Price".into(),
        recursive: false,
    });

    // 2. Mutating an existing view_dependency_id path in place is rejected.
    source_types.upsert(SourceEntityType { id: "Store".into() });
    relationships.upsert(SourceRelationship {
        id: "product-store".into(),
        owner_type: "Product".into(),
        related_type: "Store".into(),
        recursive: false,
    });
    views.upsert(ViewDefinition {
        id: "products-price".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![ViewDependency {
            id: "prices".into(),
            input_type: "Store".into(),
            path: vec!["product-store".into()],
        }],
        stability_period: 2,
        max_latency: 30,
    });
    let err = manager.refresh().await.unwrap_err();
    assert!(matches!(err, ConfigError::MutatedDependencyPath { .. }));

    // 3. Retiring old dependency ID and adding a new one succeeds without any version field.
    views.upsert(ViewDefinition {
        id: "products-price".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![ViewDependency {
            id: "store".into(),
            input_type: "Store".into(),
            path: vec!["product-store".into()],
        }],
        stability_period: 2,
        max_latency: 30,
    });
    let epoch = manager.refresh().await.unwrap();
    assert_eq!(epoch, 2);
}

#[tokio::test]
async fn async_refresh_loop_coalesces_bursts_into_single_epoch_bump() {
    let (_, _, views, _, stores) = base_in_memory_stores();
    let manager = Arc::new(CatalogManager::new(stores).await.unwrap());
    let mut handle = manager.handle();
    let (tx, loop_task) = manager.clone().spawn_refresh_loop(16);

    views.upsert(ViewDefinition {
        id: "products-only".into(),
        root_entity_type: "Product".into(),
        dependencies: vec![],
        stability_period: 1,
        max_latency: 10,
    });

    for _ in 0..3 {
        tx.send(CatalogChanged).await.unwrap();
    }

    let snapshot = handle.changed().await.unwrap();
    assert_eq!(snapshot.epoch(), 2);
    assert!(snapshot.view("products-only").is_some());

    drop(tx);
    loop_task.await.unwrap();
}
