//! Check both admission policies against the historical two-record starvation
//! probe. Ideal workers confirm empty relationships and coverage through 10_000;
//! this is a deterministic selection regression, not a latency qualification.
use ripple_views::{
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const REPLENISHMENTS: u64 = 64;
const VERIFIED_COVERAGE: u64 = 10_000;

async fn settle(engine: &mut Engine, batch: &TaskBatch) -> Result<()> {
    let answers: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| match input.kind {
            WorkKind::Resolve { .. } => TaskResult::Resolution {
                task_id: input.id.clone(),
                page: ResolutionPage {
                    targets: vec![],
                    continuation: None,
                },
            },
            WorkKind::Refresh { .. } => TaskResult::Refresh {
                task_id: input.id.clone(),
                covered_through: VERIFIED_COVERAGE,
            },
        })
        .collect();
    assert!(
        engine
            .apply_results(&answers)
            .await?
            .iter()
            .all(|result| matches!(result, ApplyResult::Applied { finished: true }))
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    for policy in [SchedulingPolicy::RoundRobin, SchedulingPolicy::MaxLatency] {
        let store = Arc::new(SqliteStore::memory().await?);
        let journal = Arc::new(MemoryJournal::default());
        let mut config = commerce_configuration();
        for project in &mut config.projects {
            for subscription in &mut project.subscriptions {
                subscription.view.stability_period = 0;
            }
        }
        let mut engine = Engine::open_with_policy(store.clone(), journal, config, policy).await?;
        let product = commerce_entity("Product", "0");
        let price = commerce_entity("Price", "0");
        engine
            .ingest(Change {
                entity: product.clone(),
                changed_at: 1,
                metadata: Metadata::new(),
            })
            .await?;
        let mut first_product = None;
        let mut counts = BTreeMap::<String, usize>::new();
        for ordinal in 0..REPLENISHMENTS {
            engine
                .ingest(Change {
                    entity: price.clone(),
                    changed_at: ordinal + 2,
                    metadata: Metadata::new(),
                })
                .await?;
            let batches = engine
                .schedule_batches(u64::MAX, 1, 32, 1024 * 1024)
                .await?;
            assert_eq!(
                batches.len(),
                1,
                "eligible Price demand replenishes every turn"
            );
            for batch in batches {
                for input in &batch.inputs {
                    *counts.entry(input.entity.entity_type.clone()).or_default() += 1;
                    if input.entity == product {
                        first_product.get_or_insert(ordinal + 1);
                    }
                }
                settle(&mut engine, &batch).await?;
            }
        }
        assert!(
            first_product.is_some_and(|turn| turn <= 3),
            "Product must be served while Price is replenished"
        );
        for _ in 0..4 {
            for batch in engine
                .schedule_batches(u64::MAX, 1, 32, 1024 * 1024)
                .await?
            {
                settle(&mut engine, &batch).await?;
            }
            if engine.is_idle().await? {
                break;
            }
        }
        assert!(engine.is_idle().await?);
        let state = store.get(&product).await?.unwrap();
        assert!(state.refreshes["s-product"].bounds.is_none());
        assert_eq!(
            state.refreshes["s-product"].covered_through,
            Some(VERIFIED_COVERAGE)
        );
        println!(
            "{}",
            json!({
                "diagnostic":"configured admission policy regression", "policy":format!("{policy:?}"),
                "replenishment_selection_count":REPLENISHMENTS,
                "admitted_entity_types_during_replenishment":counts,
                "product_admitted_during_replenishment":true,
                "product_first_admitted_call":first_product,"final_idle":true,
            })
        );
    }
    Ok(())
}
