//! Reproduce known first-fit admission starvation in a two-record keyspace.
//!
//! This intentionally asserts the current unfair behavior; it is a diagnostic
//! probe, not a fairness qualification. Source notifications are delayed events
//! for an ideal fixture already fresh through logical boundary 10_000. Resolver
//! lookups confirm an empty relationship set, and refreshes report that trusted
//! boundary. No source or destination latency is simulated.
use ripple_views::{
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

const REPLENISHMENTS: u64 = 64;
const VERIFIED_COVERAGE: u64 = 10_000;
const DRAIN_CALL_LIMIT: usize = 4;

fn answers(batch: &TaskBatch) -> Vec<TaskResult> {
    batch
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
        .collect()
}

fn record(
    batch: &TaskBatch,
    phase: &str,
    call: usize,
    counts: &mut BTreeMap<String, usize>,
) -> Value {
    let inputs: Vec<_> = batch
        .inputs
        .iter()
        .map(|input| {
            *counts.entry(input.entity.entity_type.clone()).or_default() += 1;
            let work = match &input.kind {
                WorkKind::Resolve { rule, .. } => format!("resolve:{}", rule.id),
                WorkKind::Refresh { subscription } => format!("refresh:{}", subscription.id),
            };
            json!({"entity_type":input.entity.entity_type,"entity_id":input.entity.entity_id,
            "work":work,"bounds":input.bounds,"eligible_at":input.eligible_at})
        })
        .collect();
    json!({"phase":phase,"call":call,"batch_id":batch.id,"inputs":inputs})
}

async fn apply(engine: &mut Engine, batch: &TaskBatch) -> Result<()> {
    let results = engine.apply_results(&answers(batch)).await?;
    assert!(
        results
            .iter()
            .all(|result| matches!(result, ApplyResult::Applied { finished: true })),
        "the diagnostic's ideal workers should settle every admitted input"
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let store = Arc::new(SqliteStore::memory().await?);
    let journal = Arc::new(MemoryJournal::default());
    let mut config = commerce_configuration();
    for project in &mut config.projects {
        for subscription in &mut project.subscriptions {
            subscription.view.stability_period = 0;
        }
    }
    let mut engine = Engine::open(store.clone(), journal, config).await?;
    let product = commerce_entity("Product", "0");
    let price = commerce_entity("Price", "0");
    engine
        .ingest(Change {
            entity: product.clone(),
            changed_at: 1,
            metadata: Metadata::new(),
        })
        .await?;

    let mut trace = Vec::new();
    let mut replenished_counts = BTreeMap::<String, usize>::new();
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
            "there is eligible demand on every iteration"
        );
        for batch in batches {
            assert!(
                batch.inputs.iter().all(|input| input.entity != product),
                "first-fit starvation was not reproduced; admission policy may have changed"
            );
            trace.push(record(
                &batch,
                "price_replenished",
                ordinal as usize + 1,
                &mut replenished_counts,
            ));
            apply(&mut engine, &batch).await?;
        }
    }
    let product_before_drain = store
        .get(&product)
        .await?
        .expect("initial Product demand remains durable");
    let price_before_drain = store
        .get(&price)
        .await?
        .expect("Price coordination state exists");
    assert_eq!(
        product_before_drain.refreshes["s-product"].bounds,
        Some(Bounds::at(1))
    );
    assert!(
        product_before_drain.refreshes["s-product"]
            .covered_through
            .is_none()
    );
    assert!(!engine.is_idle().await?);

    let mut tail_counts = BTreeMap::<String, usize>::new();
    let mut product_admitted_at = None;
    let mut drain_calls = 0;
    for call in 1..=DRAIN_CALL_LIMIT {
        drain_calls = call;
        let batches = engine
            .schedule_batches(u64::MAX, 1, 32, 1024 * 1024)
            .await?;
        for batch in batches {
            if batch.inputs.iter().any(|input| input.entity == product) {
                product_admitted_at = Some(call);
            }
            trace.push(record(&batch, "arrivals_stopped", call, &mut tail_counts));
            apply(&mut engine, &batch).await?;
        }
        if engine.is_idle().await? {
            break;
        }
    }
    assert!(
        product_admitted_at.is_some(),
        "Product should become discoverable once Price stops being replenished"
    );
    assert!(
        engine.is_idle().await?,
        "the finite tail should converge within a few admission calls"
    );
    let product_after_drain = store.get(&product).await?.unwrap();
    assert_eq!(
        product_after_drain.refreshes["s-product"].covered_through,
        Some(VERIFIED_COVERAGE)
    );
    assert!(product_after_drain.refreshes["s-product"].bounds.is_none());

    println!(
        "{}",
        json!({
            "diagnostic":"known first-fit admission starvation",
            "replenishment_events":REPLENISHMENTS,
            "pending_entity_keyspace":2,
            "available_worker_slots":1,
            "task_input_cap":32,
            "replenishment_selection_count":REPLENISHMENTS,
            "admitted_entity_types_during_replenishment":replenished_counts,
            "product_admitted_during_replenishment":false,
            "product_first_admitted_after_stop_call":product_admitted_at,
            "tail_admission_calls":drain_calls,
            "tail_admitted_entity_types":tail_counts,
            "before_drain":{"product":product_before_drain,"price":price_before_drain},
            "after_drain":{"product":product_after_drain,"price":store.get(&price).await?},
            "final_idle":true,
            "admission_trace":trace,
        })
    );
    Ok(())
}
