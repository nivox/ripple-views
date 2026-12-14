use ripple_views::model::*;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn relationships() -> Vec<SourceRelationship> {
    [
        ("product-variants", "Product", "Variant"),
        ("variant-prices", "Variant", "Price"),
        ("product-selling-store", "Product", "Store"),
        ("product-fulfillment-store", "Product", "Store"),
    ]
    .into_iter()
    .map(|(id, owner, related)| SourceRelationship {
        id: id.into(),
        owner_type: owner.into(),
        related_type: related.into(),
        recursive: false,
    })
    .collect()
}

fn source(kind: &str, id: &str) -> EntityRef {
    EntityRef {
        project_id: "shop".into(),
        entity_type: kind.into(),
        entity_id: id.into(),
    }
}

fn demand() -> ImpactDemand {
    ImpactDemand {
        pending: ["products-everything", "products-price"]
            .into_iter()
            .map(|view_id| {
                (
                    ImpactContinuation {
                        view_id: view_id.into(),
                        view_dependency_id: "prices".into(),
                    },
                    Bounds::at(10),
                )
            })
            .collect(),
        covered: BTreeMap::new(),
        failure: None,
    }
}

#[test]
fn consolidation_preserves_original_times_for_duplicates_and_reordering() {
    let times = [20, 0, 20, u64::MAX, 5];
    let merged = times
        .into_iter()
        .map(Bounds::at)
        .reduce(Bounds::merge)
        .unwrap();
    let reversed = times
        .into_iter()
        .rev()
        .map(Bounds::at)
        .reduce(Bounds::merge)
        .unwrap();
    assert_eq!(
        merged,
        Bounds {
            earliest: 0,
            latest: u64::MAX
        }
    );
    assert_eq!(merged, reversed);
    assert_eq!(merged.merge(merged), merged);
}

#[test]
fn source_and_view_keys_include_their_complete_identity() {
    let original = source("Product", "p1");
    let mut keys = BTreeSet::from([original.clone()]);
    let mut other = original.clone();
    other.project_id = "other-shop".into();
    keys.insert(other);
    keys.insert(source("Variant", "p1"));
    keys.insert(source("Product", "p2"));
    assert_eq!(keys.len(), 4);
    assert!(!keys.insert(original));

    let view = ViewEntityRef {
        project_id: "shop".into(),
        view_id: "products-price".into(),
        instance_id: "main".into(),
        incarnation: "cluster-a".into(),
        entity_id: "p1".into(),
    };
    let mut keys = BTreeSet::from([view.clone()]);
    let mut other = view.clone();
    other.project_id = "other-shop".into();
    keys.insert(other);
    let mut other = view.clone();
    other.view_id = "products-everything".into();
    keys.insert(other);
    let mut other = view.clone();
    other.entity_id = "p2".into();
    keys.insert(other);
    assert_eq!(keys.len(), 4);
    assert!(!keys.insert(view));
}

#[test]
fn builder_preserves_explicit_ids_and_overlapping_paths() {
    let relationships = relationships();
    let tree = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on(
            "Price",
            "prices",
            vec!["variant-prices", "product-variants"],
        )
        .unwrap()
        .depends_on("Variant", "variants", vec!["product-variants"])
        .unwrap()
        .depends_on("Store", "selling", vec!["product-selling-store"])
        .unwrap()
        .depends_on("Store", "fulfillment", vec!["product-fulfillment-store"])
        .unwrap()
        .build();
    assert_eq!(
        tree.iter()
            .map(|dependency| dependency.id.as_ref())
            .collect::<Vec<_>>(),
        ["fulfillment", "prices", "selling", "variants"]
    );
    assert_eq!(
        tree[1],
        ViewDependency {
            id: "prices".into(),
            input_type: "Price".into(),
            path: vec!["variant-prices".into(), "product-variants".into()],
        }
    );
    let reordered = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Store", "fulfillment", ["product-fulfillment-store"])
        .unwrap()
        .depends_on("Store", "selling", ["product-selling-store"])
        .unwrap()
        .depends_on("Variant", "variants", ["product-variants"])
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .build();
    assert_eq!(tree, reordered);
}

#[test]
fn builder_reports_unknown_input_intermediate_and_root_mismatches() {
    let relationships = relationships();
    let attempt = |input: &str, path: Vec<&str>| {
        ViewDependencyBuilder::new("Product", &relationships)
            .unwrap()
            .depends_on(input, "test", path)
            .map(|builder| builder.build())
    };
    assert_eq!(
        attempt("Price", vec!["unknown"]),
        Err(DependencyError::UnknownRelationship("unknown".into()))
    );
    assert_eq!(
        attempt("Store", vec!["variant-prices", "product-variants"]),
        Err(DependencyError::InputMismatch {
            relationship_id: "variant-prices".into(),
            expected: "Store".into(),
            actual: "Price".into(),
        })
    );
    assert_eq!(
        attempt("Price", vec!["variant-prices", "product-selling-store"]),
        Err(DependencyError::InputMismatch {
            relationship_id: "product-selling-store".into(),
            expected: "Variant".into(),
            actual: "Store".into(),
        })
    );
    assert_eq!(
        attempt("Price", vec!["variant-prices"]),
        Err(DependencyError::RootMismatch {
            expected: "Product".into(),
            actual: "Variant".into()
        })
    );
    assert_eq!(
        attempt("Product", vec![]),
        Err(DependencyError::EmptyPath {
            input_type: "Product".into()
        })
    );
    assert!(
        ViewDependencyBuilder::new("Product", &relationships)
            .unwrap()
            .build()
            .is_empty()
    );
}

#[test]
fn builder_rejects_ambiguous_relationship_ids() {
    let mut relationships = relationships();
    let mut conflicting = relationships[0].clone();
    conflicting.owner_type = "Category".into();
    relationships.push(conflicting);
    assert!(
        matches!(ViewDependencyBuilder::new("Product", &relationships),
        Err(DependencyError::DuplicateRelationship(id)) if id == "product-variants")
    );
}

#[test]
fn builder_rejects_duplicate_dependency_ids_and_repeated_relationships_in_a_path() {
    let relationships = relationships();
    let duplicate = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .depends_on("Variant", "prices", ["product-variants"]);
    assert!(matches!(duplicate, Err(DependencyError::DuplicateDependency(id)) if id == "prices"));

    let recursive = vec![SourceRelationship {
        id: "parent-category".into(),
        owner_type: "Category".into(),
        related_type: "Category".into(),
        recursive: true,
    }];
    let repeated = ViewDependencyBuilder::new("Category", &recursive)
        .unwrap()
        .depends_on(
            "Category",
            "ancestors",
            ["parent-category", "parent-category"],
        );
    assert!(
        matches!(repeated, Err(DependencyError::RepeatedPathRelationship { dependency_id, relationship_id })
        if dependency_id == "ancestors" && relationship_id == "parent-category")
    );
}

#[test]
fn path_lookup_and_advancement_reject_unrelated_relationships() {
    let relationships = relationships();
    let view = ViewDefinition {
        id: "products-price".into(),
        root_entity_type: "Product".into(),
        dependencies: ViewDependencyBuilder::new("Product", &relationships)
            .unwrap()
            .depends_on("Price", "prices", ["variant-prices", "product-variants"])
            .unwrap()
            .build(),
        stability_period: 2,
        max_latency: 30,
    };
    assert!(view.dependency("unknown").is_none());
    let path = view.dependency("prices").unwrap();
    assert_eq!(
        path.advance("variant-prices").unwrap(),
        ImpactProgress::Resolve {
            relationship_id: "product-variants"
        }
    );
    assert_eq!(
        path.advance("product-variants").unwrap(),
        ImpactProgress::Refresh
    );
    assert_eq!(
        path.advance("product-selling-store"),
        Err(DependencyError::RelationshipNotInPath {
            dependency_id: "prices".into(),
            relationship_id: "product-selling-store".into(),
        })
    );
}

#[test]
fn global_definitions_round_trip_with_project_selections() {
    let relationships = relationships();
    let dependencies = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .build();
    let configuration = Configuration {
        source_types: vec![],
        relationships,
        views: vec![ViewDefinition {
            id: "products-price".into(),
            root_entity_type: "Product".into(),
            dependencies,
            stability_period: 2,
            max_latency: 30,
        }],
        projects: ["shop-a", "shop-b"]
            .into_iter()
            .map(|id| Project {
                id: id.into(),
                status: ripple_views::model::ProjectStatus::Active,
                views: BTreeMap::from([(
                    "products-price".into(),
                    ProjectViewConfig {
                        instances: BTreeMap::from([(
                            "main".into(),
                            ViewInstanceState::Active {
                                current: IncarnationState {
                                    incarnation: "cluster-a".into(),
                                    phase: IncarnationPhase::Ready {
                                        destination: "dest-cluster-a".into(),
                                    },
                                },
                            },
                        )]),
                    },
                )]),
            })
            .collect(),
    };
    let decoded: Configuration =
        serde_json::from_slice(&serde_json::to_vec(&configuration).unwrap()).unwrap();
    assert_eq!(decoded, configuration);
}

#[test]
fn shared_price_variant_product_snapshots_preserve_scope_and_independent_bounds() {
    // Model snapshots, not an ingestion executor.
    let relationships = relationships();
    let configuration = Configuration {
        source_types: vec![],
        views: ["products-everything", "products-price"]
            .into_iter()
            .map(|id| ViewDefinition {
                id: id.into(),
                root_entity_type: "Product".into(),
                dependencies: ViewDependencyBuilder::new("Product", &relationships)
                    .unwrap()
                    .depends_on("Price", "prices", ["variant-prices", "product-variants"])
                    .unwrap()
                    .build(),
                stability_period: 2,
                max_latency: 30,
            })
            .collect(),
        relationships,
        projects: vec![],
    };
    let mut price_metadata = Metadata::new();
    price_metadata.insert(
        "hint".into(),
        10,
        json!({"optional": ["a", null]}),
        &MetadataLimits::default(),
    );
    let mut price = SourceEntityState {
        entity: source("Price", "price7"),
        generation: "price-generation-1".into(),
        metadata: price_metadata,
        impacts: BTreeMap::from([("variant-prices".into(), demand())]),
        settled_at: None,
    };
    let route = ImpactContinuation {
        view_id: "products-everything".into(),
        view_dependency_id: "prices".into(),
    };
    let bounds = price
        .impacts
        .get_mut("variant-prices")
        .unwrap()
        .pending
        .get_mut(&route)
        .unwrap();
    *bounds = bounds.merge(Bounds::at(12));
    assert_eq!(price.impacts.len(), 1);
    let decoded: SourceEntityState =
        serde_json::from_slice(&serde_json::to_vec(&price).unwrap()).unwrap();
    assert_eq!(decoded, price);

    let continuations = price.impacts["variant-prices"]
        .pending
        .iter()
        .map(|(route, bounds)| {
            let dependency = configuration
                .views
                .iter()
                .find(|view| view.id == route.view_id)
                .unwrap()
                .dependency(&route.view_dependency_id)
                .unwrap();
            assert_eq!(
                dependency.advance("variant-prices").unwrap(),
                ImpactProgress::Resolve {
                    relationship_id: "product-variants"
                }
            );
            (
                ImpactContinuation {
                    view_id: route.view_id.clone(),
                    view_dependency_id: route.view_dependency_id.clone(),
                },
                *bounds,
            )
        })
        .collect();
    let variant = SourceEntityState {
        entity: source("Variant", "variant3"),
        generation: "variant-generation-1".into(),
        metadata: Metadata::new(),
        impacts: BTreeMap::from([(
            "product-variants".into(),
            ImpactDemand {
                pending: continuations,
                covered: BTreeMap::new(),
                failure: None,
            },
        )]),
        settled_at: None,
    };
    assert_eq!(variant.impacts.len(), 1);
    let views: Vec<_> = variant.impacts["product-variants"]
        .pending
        .iter()
        .map(|(route, bounds)| {
            let dependency = configuration
                .views
                .iter()
                .find(|view| view.id == route.view_id)
                .unwrap()
                .dependency(&route.view_dependency_id)
                .unwrap();
            assert_eq!(
                dependency.advance("product-variants").unwrap(),
                ImpactProgress::Refresh
            );
            ViewEntityState {
                entity: ViewEntityRef {
                    project_id: "shop".into(),
                    view_id: route.view_id.clone(),
                    instance_id: "main".into(),
                    incarnation: "cluster-a".into(),
                    entity_id: "product42".into(),
                },
                generation: format!("{}-generation-1", route.view_id),
                status: ViewStatus::Pending {
                    demand: RefreshDemand::new(
                        *bounds,
                        Metadata::new(),
                        &RefreshTiming {
                            stability_period: 2,
                            max_latency: 30,
                        },
                    ),
                    coverage: None,
                },
            }
        })
        .collect();
    assert_eq!(views.len(), 2);
    assert_eq!(views[0].entity.view_id.as_ref(), "products-everything");
    assert_eq!(
        views[0].pending_demand().unwrap().bounds,
        Bounds {
            earliest: 10,
            latest: 12
        }
    );
    assert_eq!(views[1].entity.view_id.as_ref(), "products-price");
    assert_eq!(views[1].pending_demand().unwrap().bounds, Bounds::at(10));
    for view in views {
        assert_ne!(view.entity.view_id.as_ref(), "products-store");
        let decoded: ViewEntityState =
            serde_json::from_slice(&serde_json::to_vec(&view).unwrap()).unwrap();
        assert_eq!(decoded, view);
    }
    assert!(price.has_pending());
    price.impacts.clear();
    assert!(!price.has_pending());
}

#[test]
fn duplicate_serialized_continuations_are_rejected_instead_of_losing_bounds() {
    let route = ImpactContinuation {
        view_id: "products-price".into(),
        view_dependency_id: "prices".into(),
    };
    let encoded = json!({"pending": [[route, Bounds::at(10)], [route, Bounds::at(20)]]});
    let error = serde_json::from_value::<ImpactDemand>(encoded).unwrap_err();
    assert!(error.to_string().contains("duplicate impact continuation"));
}

#[test]
fn one_view_can_keep_distinct_continuation_paths_with_independent_bounds() {
    let mut relationships = relationships();
    relationships.push(SourceRelationship {
        id: "store-address".into(),
        owner_type: "Store".into(),
        related_type: "Address".into(),
        recursive: false,
    });
    let view = ViewDefinition {
        id: "products-everything".into(),
        root_entity_type: "Product".into(),
        dependencies: ViewDependencyBuilder::new("Product", &relationships)
            .unwrap()
            .depends_on(
                "Address",
                "selling-address",
                ["store-address", "product-selling-store"],
            )
            .unwrap()
            .depends_on(
                "Address",
                "fulfillment-address",
                ["store-address", "product-fulfillment-store"],
            )
            .unwrap()
            .build(),
        stability_period: 2,
        max_latency: 30,
    };
    let mut demand = ImpactDemand::default();
    for (dependency_id, time) in [("selling-address", 10), ("fulfillment-address", 20)] {
        demand.pending.insert(
            ImpactContinuation {
                view_id: "products-everything".into(),
                view_dependency_id: dependency_id.into(),
            },
            Bounds::at(time),
        );
    }
    assert_eq!(demand.pending.len(), 2);
    let state = SourceEntityState {
        entity: source("Address", "address1"),
        generation: "address-g1".into(),
        metadata: Metadata::new(),
        impacts: BTreeMap::from([("store-address".into(), demand.clone())]),
        settled_at: None,
    };
    assert_eq!(state.impacts.len(), 1);
    for route in state.impacts["store-address"].pending.keys() {
        let dependency = view.dependency(&route.view_dependency_id).unwrap();
        let expected = match route.view_dependency_id.as_ref() {
            "selling-address" => "product-selling-store",
            "fulfillment-address" => "product-fulfillment-store",
            _ => unreachable!(),
        };
        assert_eq!(
            dependency.advance("store-address").unwrap(),
            ImpactProgress::Resolve {
                relationship_id: expected
            }
        );
    }
    let decoded: ImpactDemand =
        serde_json::from_slice(&serde_json::to_vec(&demand).unwrap()).unwrap();
    assert_eq!(decoded, demand);
}

fn category_relationships() -> Vec<SourceRelationship> {
    vec![
        SourceRelationship {
            id: "category-children".into(),
            owner_type: "Category".into(),
            related_type: "Category".into(),
            recursive: true,
        },
        SourceRelationship {
            id: "category-products".into(),
            owner_type: "Product".into(),
            related_type: "Category".into(),
            recursive: false,
        },
    ]
}

#[test]
fn recursive_relationship_repeats_and_advances_shared_continuations() {
    let relationships = category_relationships();
    let products = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on(
            "Category",
            "descendant-products",
            ["category-children", "category-products"],
        )
        .unwrap()
        .build();
    let categories = ViewDependencyBuilder::new("Category", &relationships)
        .unwrap()
        .depends_on("Category", "descendant-categories", ["category-children"])
        .unwrap()
        .build();

    // One Category A -> children lookup captures both views with distinct bounds.
    let demand = ImpactDemand {
        pending: BTreeMap::from([
            (
                ImpactContinuation {
                    view_id: "products".into(),
                    view_dependency_id: products[0].id.clone(),
                },
                Bounds::at(10),
            ),
            (
                ImpactContinuation {
                    view_id: "categories".into(),
                    view_dependency_id: categories[0].id.clone(),
                },
                Bounds::at(12),
            ),
        ]),
        covered: BTreeMap::new(),
        failure: None,
    };
    let mut child = SourceEntityState {
        entity: source("Category", "B"),
        generation: "category-B-g1".into(),
        metadata: Metadata::new(),
        impacts: BTreeMap::new(),
        settled_at: None,
    };
    let mut refreshes = Vec::new();
    // Model snapshot after the shared lookup returns child B; no runtime executor.
    for (continuation, bounds) in &demand.pending {
        let path = if continuation.view_id.as_ref() == "products" {
            &products[0]
        } else {
            &categories[0]
        };
        let expansion = path.expand(&relationships[0]).unwrap();
        assert_eq!(expansion.repeat_relationship, Some("category-children"));
        child
            .impacts
            .entry(expansion.repeat_relationship.unwrap().into())
            .or_default()
            .pending
            .insert(continuation.clone(), *bounds);
        match expansion.next {
            ImpactProgress::Resolve { relationship_id } => {
                child
                    .impacts
                    .entry(relationship_id.into())
                    .or_default()
                    .pending
                    .insert(continuation.clone(), *bounds);
            }
            ImpactProgress::Refresh => refreshes.push(ViewEntityState {
                entity: ViewEntityRef {
                    project_id: "shop".into(),
                    view_id: continuation.view_id.clone(),
                    instance_id: "main".into(),
                    incarnation: "cluster-a".into(),
                    entity_id: "B".into(),
                },
                generation: "category-view-B-g1".into(),
                status: ViewStatus::Pending {
                    demand: RefreshDemand::new(
                        *bounds,
                        Metadata::new(),
                        &RefreshTiming {
                            stability_period: 2,
                            max_latency: 30,
                        },
                    ),
                    coverage: None,
                },
            }),
        }
    }
    assert_eq!(child.impacts.len(), 2);
    assert_eq!(child.impacts["category-children"], demand);
    assert_eq!(child.impacts["category-products"].pending.len(), 1);
    assert_eq!(
        child.impacts["category-products"].pending.values().next(),
        Some(&Bounds::at(10))
    );
    assert_eq!(refreshes.len(), 1);
    assert_eq!(refreshes[0].entity.view_id.as_ref(), "categories");
    assert_eq!(refreshes[0].entity.entity_id, "B");
    assert_eq!(
        refreshes[0].pending_demand().unwrap().bounds,
        Bounds::at(12)
    );

    let finish = products[0].expand(&relationships[1]).unwrap();
    assert_eq!(
        finish,
        ImpactExpansion {
            repeat_relationship: None,
            next: ImpactProgress::Refresh
        }
    );
    let decoded: SourceEntityState =
        serde_json::from_slice(&serde_json::to_vec(&child).unwrap()).unwrap();
    assert_eq!(decoded, child);
    let decoded: Vec<SourceRelationship> =
        serde_json::from_slice(&serde_json::to_vec(&relationships).unwrap()).unwrap();
    assert_eq!(decoded, relationships);
}

#[test]
fn recursion_is_opt_in_even_for_self_relationships() {
    let mut relationships = category_relationships();
    relationships[0].recursive = false;
    let paths = ViewDependencyBuilder::new("Category", &relationships)
        .unwrap()
        .depends_on("Category", "children-only", ["category-children"])
        .unwrap()
        .build();
    assert_eq!(
        paths[0].expand(&relationships[0]).unwrap(),
        ImpactExpansion {
            repeat_relationship: None,
            next: ImpactProgress::Refresh
        }
    );

    let decoded: SourceRelationship = serde_json::from_value(json!({
        "id": "legacy", "owner_type": "Category", "related_type": "Category",
    }))
    .unwrap();
    assert!(!decoded.recursive);
}

#[test]
fn recursive_relationship_requires_matching_types_in_builder_and_expansion() {
    let relationships = vec![SourceRelationship {
        id: "invalid-recursion".into(),
        owner_type: "Product".into(),
        related_type: "Category".into(),
        recursive: true,
    }];
    let expected = DependencyError::RecursiveTypeMismatch {
        relationship_id: "invalid-recursion".into(),
        owner_type: "Product".into(),
        related_type: "Category".into(),
    };
    assert!(
        matches!(ViewDependencyBuilder::new("Product", &relationships), Err(error) if error == expected)
    );
    let path = ViewDependency {
        id: "invalid".into(),
        input_type: "Category".into(),
        path: vec!["invalid-recursion".into()],
    };
    assert_eq!(path.expand(&relationships[0]), Err(expected));
}

#[test]
fn expansion_handles_nonrecursive_next_steps_and_rejects_unrelated_relationships() {
    let relationships = relationships();
    let paths = ViewDependencyBuilder::new("Product", &relationships)
        .unwrap()
        .depends_on("Price", "prices", ["variant-prices", "product-variants"])
        .unwrap()
        .build();
    assert_eq!(
        paths[0].expand(&relationships[1]).unwrap(),
        ImpactExpansion {
            repeat_relationship: None,
            next: ImpactProgress::Resolve {
                relationship_id: "product-variants"
            },
        }
    );
    assert!(matches!(
        paths[0].expand(&relationships[2]),
        Err(DependencyError::RelationshipNotInPath { .. })
    ));
}

#[test]
fn metadata_semilattice_laws_hold_under_out_of_order_duplicates_and_caps() {
    let limits = MetadataLimits {
        max_entries_per_key: 2,
        max_total_entries: 3,
    };

    let mut a = Metadata::from_change(
        10,
        ChangeMetadata::from([("k1".into(), json!("v10")), ("k2".into(), json!({"a": 1}))]),
    );
    a.insert("k1".into(), 10, json!("v10_b"), &limits);

    let mut b = Metadata::new();
    b.insert("k1".into(), 12, json!("v12"), &limits);
    b.insert("k1".into(), 10, json!("v10"), &limits); // duplicate
    b.insert("k3".into(), 15, json!(true), &limits);

    let mut c = Metadata::new();
    c.insert("k2".into(), 20, json!([1, 2]), &limits);
    c.insert("k1".into(), 8, json!("old"), &limits);

    // Commutativity: a ∪ b == b ∪ a
    let mut ab = a.clone();
    ab.merge(b.clone(), &limits);
    let mut ba = b.clone();
    ba.merge(a.clone(), &limits);
    assert_eq!(ab, ba);

    // Associativity: (a ∪ b) ∪ c == a ∪ (b ∪ c)
    let mut ab_c = ab.clone();
    ab_c.merge(c.clone(), &limits);

    let mut bc = b.clone();
    bc.merge(c.clone(), &limits);
    let mut a_bc = a.clone();
    a_bc.merge(bc, &limits);
    assert_eq!(ab_c, a_bc);

    // Idempotency: x ∪ x == x
    let mut idem = ab_c.clone();
    idem.merge(ab_c.clone(), &limits);
    assert_eq!(idem, ab_c);

    // Cap enforcement: at most max_total_entries (3) and max_entries_per_key (2)
    assert!(ab_c.len() <= limits.max_total_entries);
    for (_, entries) in ab_c.iter() {
        assert!(entries.len() <= limits.max_entries_per_key);
    }

    // Prune boundary: ts < min_earliest dropped, ts == min_earliest kept
    ab_c.prune_before(15);
    for (_, entries) in ab_c.iter() {
        assert!(entries.iter().all(|e| e.timestamp >= 15));
    }

    // JSON round-trip
    let decoded: Metadata = serde_json::from_slice(&serde_json::to_vec(&ab_c).unwrap()).unwrap();
    assert_eq!(decoded, ab_c);
}

#[test]
fn view_entity_state_exclusive_coverage_diamond_suppression_and_version_fencing() {
    let limits = MetadataLimits::default();
    let timing = RefreshTiming {
        stability_period: 2,
        max_latency: 10,
    };
    let mut meta = Metadata::new();
    meta.insert("hint".into(), 10, json!("a"), &limits);

    let mut view = ViewEntityState {
        entity: ViewEntityRef {
            project_id: "shop".into(),
            view_id: "products".into(),
            instance_id: "main".into(),
            incarnation: "cluster-a".into(),
            entity_id: "p1".into(),
        },
        generation: "g1".into(),
        status: ViewStatus::Pending {
            demand: RefreshDemand::new(Bounds::at(10), meta, &timing),
            coverage: None,
        },
    };
    assert_eq!(view.eligible_at(), Some(12));

    // Exclusive boundary: covered_through == 10 does NOT clear [10, 10]
    assert!(view.apply_refresh_coverage(10, &timing, WallTime(100)));
    assert!(view.has_pending());
    assert_eq!(view.pending_since(), Some(10));
    assert_eq!(view.eligible_at(), Some(12));

    // covered_through == 11 clears [10, 10] and transitions to Settled
    assert!(view.apply_refresh_coverage(11, &timing, WallTime(101)));
    assert!(!view.has_pending());
    assert_eq!(view.pending_since(), None);
    assert_eq!(view.eligible_at(), None);
    assert_eq!(view.settled_at(), Some(WallTime(101)));
    assert_eq!(
        view.coverage(),
        Some(ViewCoverage {
            covered_through: 11
        })
    );

    // Diamond / late pre-deletion event at T = 10 is suppressed
    assert!(!view.apply_demand(Bounds::at(10), Metadata::new(), &timing, &limits));
    assert!(!view.has_pending());

    // Newer / recreated entity event at T = 15 re-activates Pending
    assert!(view.apply_demand(Bounds::at(15), Metadata::new(), &timing, &limits));
    assert!(view.has_pending());
    assert_eq!(view.pending_since(), Some(15));
    assert_eq!(view.eligible_at(), Some(17));

    // Burst to T = 26 hits max_latency cap: min(26 + 2, 15 + 10) = 25
    assert!(view.apply_demand(Bounds::at(26), Metadata::new(), &timing, &limits));
    assert_eq!(view.eligible_at(), Some(25));

    // Partial coverage: [15, 26] with covered_through = 17 narrows earliest to 17,
    // advancing eligible_at to min(26 + 2, 17 + 10) = 27
    assert!(view.apply_refresh_coverage(17, &timing, WallTime(102)));
    assert_eq!(
        view.pending_demand().unwrap().bounds,
        Bounds {
            earliest: 17,
            latest: 26
        }
    );
    assert_eq!(view.eligible_at(), Some(27));

    // Saturating arithmetic near u64::MAX
    assert_eq!(timing.eligible_at(Bounds::at(u64::MAX - 1)), u64::MAX);
}

#[test]
fn source_entity_state_recursive_cycle_termination_and_continuation_pruning() {
    let limits = MetadataLimits::default();
    let cont = ImpactContinuation {
        view_id: "categories".into(),
        view_dependency_id: "descendant-categories".into(),
    };

    let mut cat_a = SourceEntityState {
        entity: source("Category", "A"),
        generation: "g-a".into(),
        metadata: Metadata::new(),
        impacts: BTreeMap::new(),
        settled_at: None,
    };

    // Change at T = 10 arrives on A
    assert!(cat_a.apply_demand(
        "category-children",
        cont.clone(),
        Bounds::at(10),
        Metadata::from_change(10, ChangeMetadata::from([("k".into(), json!(1))])),
        &limits,
    ));
    assert!(cat_a.has_pending());
    assert_eq!(cat_a.settled_at, None);

    // A resolves and settles with covered_through = 11
    assert!(cat_a.apply_resolution_coverage(
        "category-children",
        std::slice::from_ref(&cont),
        11,
        WallTime(200),
    ));
    assert!(!cat_a.has_pending());
    assert!(cat_a.metadata.is_empty());
    assert_eq!(cat_a.settled_at, Some(WallTime(200)));

    // Cyclic return hop A -> B -> A (or A -> B -> C -> A) with [10, 10] is suppressed
    assert!(!cat_a.apply_demand(
        "category-children",
        cont.clone(),
        Bounds::at(10),
        Metadata::new(),
        &limits,
    ));
    assert!(!cat_a.has_pending());

    // Newer change at T = 15 propagates once
    assert!(cat_a.apply_demand(
        "category-children",
        cont.clone(),
        Bounds::at(15),
        Metadata::new(),
        &limits,
    ));
    assert!(cat_a.has_pending());
    assert_eq!(cat_a.pending_since(), Some(15));
    assert_eq!(cat_a.settled_at, None);

    // Pruning retired continuations clears demand and sets settled_at
    cat_a.retain_continuations(|_, _| false, WallTime(201));
    assert!(!cat_a.has_pending());
    assert!(cat_a.impacts.is_empty());
    assert!(cat_a.metadata.is_empty());
    assert_eq!(cat_a.settled_at, Some(WallTime(201)));
}
