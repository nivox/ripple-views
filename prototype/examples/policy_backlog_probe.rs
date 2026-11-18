//! Deterministic policy experiment through the real Engine. Logical unit-cost
//! workers isolate ordering from storage latency; this is not a capacity benchmark.
use ripple_views::{engine::ApplyResult, engine::TaskResult, storage::SqliteStore, *};
use serde::Serialize;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    burst: usize,
    interval: usize,
    per_arrival: usize,
    pause: usize,
    horizon: usize,
    alternating: bool,
}

#[derive(Serialize)]
struct Completion {
    entity: String,
    group: String,
    offered_slot: usize,
    completion_slot: usize,
    latency_slots: usize,
}
#[derive(Serialize)]
struct Sample {
    slot: usize,
    outstanding: usize,
    oldest_age_slots: usize,
}
#[derive(Serialize)]
struct Run {
    case: String,
    policy: String,
    service: &'static str,
    burst: usize,
    interval: usize,
    per_arrival: usize,
    pause: usize,
    horizon: usize,
    offered: usize,
    completed_during_arrivals: usize,
    debt_at_arrival_stop: usize,
    peak_outstanding: usize,
    maximum_latency_slots: usize,
    old_burst_last_completion_slot: Option<usize>,
    all_verified: bool,
    completions: Vec<Completion>,
    samples: Vec<Sample>,
}
fn configuration() -> Configuration {
    Configuration {
        rules: vec![],
        projects: vec![Project {
            id: "p".into(),
            incarnation_id: "i".into(),
            subscriptions: ["A", "Z"]
                .map(|kind| Subscription {
                    id: kind.into(),
                    view: ViewDefinition {
                        id: kind.into(),
                        version: 1,
                        contract: "independent".into(),
                        entity_type: kind.into(),
                        stability_period: 0,
                        max_latency: 0,
                    },
                })
                .into(),
        }],
    }
}
fn entity(kind: &str, id: usize) -> EntityRef {
    EntityRef {
        project_id: "p".into(),
        incarnation_id: "i".into(),
        source_system: "fixture".into(),
        entity_type: kind.into(),
        entity_id: format!("{id:04}"),
    }
}
async fn offer(
    engine: &mut Engine,
    pending: &mut BTreeMap<EntityRef, usize>,
    kind: &str,
    id: usize,
    slot: usize,
) -> Result<()> {
    let entity = entity(kind, id);
    assert!(pending.insert(entity.clone(), slot).is_none());
    engine
        .ingest(Change {
            entity,
            changed_at: slot as u64 + 1,
            metadata: Metadata::new(),
        })
        .await
}
async fn run(case: Case, policy: SchedulingPolicy) -> Result<Run> {
    let store = Arc::new(SqliteStore::memory().await?);
    let mut engine =
        Engine::open_ephemeral_with_policy(store.clone(), configuration(), policy).await?;
    let mut pending = BTreeMap::new();
    let mut completions = Vec::new();
    let mut samples = Vec::new();
    let mut offered = 0;
    let mut peak = 0;
    let mut during = 0;
    let mut stop_debt = 0;
    let mut next_id = 0;
    for slot in 0..4096 {
        if slot == 0 {
            for id in 0..case.burst {
                offer(&mut engine, &mut pending, "Z", id, slot).await?;
                offered += 1;
            }
        }
        if slot < case.horizon
            && slot >= case.pause
            && (slot - case.pause).is_multiple_of(case.interval)
        {
            for _ in 0..case.per_arrival {
                let kind = if case.alternating && next_id % 2 == 1 {
                    "Z"
                } else {
                    "A"
                };
                offer(&mut engine, &mut pending, kind, case.burst + next_id, slot).await?;
                next_id += 1;
                offered += 1;
            }
        }
        peak = peak.max(pending.len());
        if slot >= case.pause {
            let batches = engine
                .schedule_batches(slot as u64 + 1, 1, 1, 1024 * 1024)
                .await?;
            assert_eq!(batches.len(), usize::from(!pending.is_empty()));
            for batch in batches {
                assert_eq!(batch.inputs.len(), 1);
                let input = &batch.inputs[0];
                let release = pending
                    .remove(&input.entity)
                    .expect("one completion per offer");
                let result = engine
                    .apply_results(&[TaskResult::Refresh {
                        task_id: input.id.clone(),
                        covered_through: u64::MAX,
                    }])
                    .await?;
                assert!(matches!(
                    result.as_slice(),
                    [ApplyResult::Applied { finished: true }]
                ));
                let record = store
                    .get(&input.entity)
                    .await?
                    .expect("durable input state");
                assert!(!record.has_pending());
                assert_eq!(
                    record.refreshes[&input.entity.entity_type].covered_through,
                    Some(u64::MAX)
                );
                completions.push(Completion {
                    entity: input.entity.entity_id.clone(),
                    group: input.entity.entity_type.clone(),
                    offered_slot: release,
                    completion_slot: slot + 1,
                    latency_slots: slot + 1 - release,
                });
            }
        }
        samples.push(Sample {
            slot: slot + 1,
            outstanding: pending.len(),
            oldest_age_slots: pending
                .values()
                .map(|release| slot + 1 - release)
                .max()
                .unwrap_or(0),
        });
        if slot + 1 == case.horizon {
            during = completions.len();
            stop_debt = pending.len();
        }
        if slot + 1 >= case.horizon && pending.is_empty() {
            assert!(engine.is_idle().await?);
            assert_eq!(offered, completions.len());
            return Ok(Run {
                case: case.name.into(),
                policy: format!("{policy:?}"),
                service: "one input per slot; no batching/prefill, unit-cost final-page refresh; logical time, not wall time",
                burst: case.burst,
                interval: case.interval,
                per_arrival: case.per_arrival,
                pause: case.pause,
                horizon: case.horizon,
                offered,
                completed_during_arrivals: during,
                debt_at_arrival_stop: stop_debt,
                peak_outstanding: peak,
                maximum_latency_slots: completions.iter().map(|c| c.latency_slots).max().unwrap(),
                old_burst_last_completion_slot: completions
                    .iter()
                    .filter(|c| c.group == "Z" && c.offered_slot == 0)
                    .map(|c| c.completion_slot)
                    .max(),
                all_verified: true,
                completions,
                samples,
            });
        }
    }
    Err(Error::Invalid("probe failed to converge".into()))
}
async fn bounded_window() -> Result<serde_json::Value> {
    let store = Arc::new(SqliteStore::memory().await?);
    let mut engine =
        Engine::open_ephemeral_with_policy(store, configuration(), SchedulingPolicy::MaxLatency)
            .await?;
    let mut pending = BTreeMap::new();
    offer(&mut engine, &mut pending, "Z", 0, 0).await?;
    for id in 0..300 {
        offer(&mut engine, &mut pending, "A", id, 100).await?;
    }
    let first = engine.schedule_batches(1000, 1, 1, 1024 * 1024).await?;
    let input = &first[0].inputs[0];
    assert_eq!(
        input.entity.entity_type, "A",
        "old Z lies beyond first 256 discovery records"
    );
    Ok(
        serde_json::json!({"case":"bounded-discovery counterexample", "policy":"MaxLatency",
        "pending_records":301,"globally_oldest_type":"Z","first_admitted_type":input.entity.entity_type,
        "first_admitted_earliest":input.bounds.earliest,"globally_oldest_earliest":1,
        "global_oldest_guarantee":false}),
    )
}
fn cases() -> Vec<Case> {
    let mut cases = vec![Case {
        name: "low-load-alternating",
        burst: 0,
        interval: 4,
        per_arrival: 1,
        pause: 0,
        horizon: 64,
        alternating: true,
    }];
    for burst in [2, 8, 32] {
        for interval in [1, 2, 4] {
            cases.push(Case {
                name: "skewed-recovery",
                burst,
                interval,
                per_arrival: 1,
                pause: 4,
                horizon: 64,
                alternating: false,
            });
        }
    }
    cases.push(Case {
        name: "overload",
        burst: 8,
        interval: 1,
        per_arrival: 2,
        pause: 4,
        horizon: 64,
        alternating: false,
    });
    cases
}

// Full-visibility reference on exactly the same offers and unit service slots.
// This is an offline FIFO oracle, not another production policy implementation.
fn fifo_reference(run: &Run) -> usize {
    let mut releases: Vec<_> = run.completions.iter().map(|c| c.offered_slot).collect();
    releases.sort_unstable();
    let mut free_slot = run.pause;
    let mut maximum = 0;
    for release in releases {
        free_slot = free_slot.max(release) + 1;
        maximum = maximum.max(free_slot - release);
    }
    maximum
}
#[tokio::main]
async fn main() -> Result<()> {
    let directory = PathBuf::from(
        std::env::args()
            .nth(1)
            .ok_or_else(|| Error::Invalid("fresh output directory required".into()))?,
    );
    if directory.exists() {
        return Err(Error::Invalid("fresh output directory required".into()));
    }
    std::fs::create_dir_all(&directory)?;
    let mut summaries = Vec::new();
    for (index, case) in cases().into_iter().enumerate() {
        let rr = run(case, SchedulingPolicy::RoundRobin).await?;
        let ml = run(case, SchedulingPolicy::MaxLatency).await?;
        if case.name == "low-load-alternating" {
            assert_eq!(rr.maximum_latency_slots, 1);
            assert_eq!(ml.maximum_latency_slots, 1);
        }
        if case.name == "skewed-recovery" && case.interval == 2 && case.burst >= 8 {
            assert!(ml.maximum_latency_slots < rr.maximum_latency_slots);
        }
        if case.name == "overload" {
            assert!(rr.debt_at_arrival_stop > 0 && ml.debt_at_arrival_stop > 0);
        }
        summaries.push(serde_json::json!({"case":case.name,"burst":case.burst,"interval":case.interval,
            "per_arrival":case.per_arrival,"offered":rr.offered,"all_verified":rr.all_verified && ml.all_verified,
            "globally_visible_fifo_max_latency_slots":fifo_reference(&rr),
            "round_robin_max_latency_slots":rr.maximum_latency_slots,"max_latency_max_latency_slots":ml.maximum_latency_slots,
            "round_robin_old_burst_last_completion_slot":rr.old_burst_last_completion_slot,
            "max_latency_old_burst_last_completion_slot":ml.old_burst_last_completion_slot,
            "round_robin_debt_at_arrival_stop":rr.debt_at_arrival_stop,"max_latency_debt_at_arrival_stop":ml.debt_at_arrival_stop}));
        std::fs::write(
            directory.join(format!("case-{index:02}.json")),
            serde_json::to_vec_pretty(&[rr, ml])?,
        )?;
    }
    let summary = serde_json::json!({"definition":"deterministic logical slots, not measured milliseconds",
        "cases":summaries,"discovery_limit":bounded_window().await?});
    std::fs::write(
        directory.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    println!("{summary}");
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn spare_capacity_does_not_remove_sequence_dependent_waiting() {
        let case = Case {
            name: "test",
            burst: 8,
            interval: 2,
            per_arrival: 1,
            pause: 4,
            horizon: 64,
            alternating: false,
        };
        let rr = run(case, SchedulingPolicy::RoundRobin).await.unwrap();
        let ml = run(case, SchedulingPolicy::MaxLatency).await.unwrap();
        assert_eq!((rr.offered, ml.offered), (38, 38));
        assert_eq!((rr.debt_at_arrival_stop, ml.debt_at_arrival_stop), (0, 0));
        assert!(ml.maximum_latency_slots < rr.maximum_latency_slots);
    }
    #[tokio::test]
    async fn oldest_visible_is_not_a_global_age_guarantee() {
        bounded_window().await.unwrap();
    }

    #[tokio::test]
    async fn forward_discovery_can_hide_old_work_at_constant_backlog() {
        let case = Case {
            name: "cursor",
            burst: 2,
            interval: 1,
            per_arrival: 1,
            pause: 4,
            horizon: 64,
            alternating: false,
        };
        let ml = run(case, SchedulingPolicy::MaxLatency).await.unwrap();
        assert!(ml.samples[8..63].iter().all(|s| s.outstanding == 2));
        assert_eq!(fifo_reference(&ml), 6);
        assert_eq!(ml.maximum_latency_slots, 60);
    }
}
