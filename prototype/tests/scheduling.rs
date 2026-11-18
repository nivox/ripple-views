use ripple_views::{
    concurrent::{ConcurrentCoordinator, ConcurrentOptions},
    engine::{ApplyResult, TaskResult},
    journal::MemoryJournal,
    scenario::{commerce_configuration, commerce_entity},
    storage::SqliteStore,
    *,
};
use std::sync::Arc;

fn configuration() -> Configuration {
    let mut c = commerce_configuration();
    for s in &mut c.projects[0].subscriptions {
        s.view.stability_period = 0;
    }
    c.projects[0].id = "A".into();
    let mut b = c.projects[0].clone();
    b.id = "B".into();
    c.projects.push(b);
    c
}
fn change(project: &str, kind: &str, id: &str, time: u64) -> Change {
    let mut entity = commerce_entity(kind, id);
    entity.project_id = project.into();
    Change {
        entity,
        changed_at: time,
        metadata: Metadata::new(),
    }
}
fn label(t: &Task) -> String {
    format!(
        "{}/{}/{}",
        t.entity.project_id,
        t.entity.entity_type,
        match t.kind {
            WorkKind::Resolve { .. } => "resolve",
            WorkKind::Refresh { .. } => "refresh",
        }
    )
}
fn answers(batch: &TaskBatch) -> Vec<TaskResult> {
    batch
        .inputs
        .iter()
        .map(|t| match t.kind {
            WorkKind::Resolve { .. } => TaskResult::Resolution {
                task_id: t.id.clone(),
                page: ResolutionPage {
                    targets: vec![],
                    continuation: None,
                },
            },
            WorkKind::Refresh { .. } => TaskResult::Refresh {
                task_id: t.id.clone(),
                covered_through: 10_000,
            },
        })
        .collect()
}
enum Owner {
    Sequential(Box<Engine>),
    Concurrent(ConcurrentCoordinator),
}
impl Owner {
    async fn new(concurrent: bool, policy: SchedulingPolicy, c: Configuration) -> Self {
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let journal = Arc::new(MemoryJournal::default());
        if concurrent {
            Self::Concurrent(
                ConcurrentCoordinator::open_checkpointed_with_policy(
                    store,
                    journal,
                    c,
                    ConcurrentOptions::default(),
                    policy,
                )
                .await
                .unwrap(),
            )
        } else {
            Self::Sequential(Box::new(
                Engine::open_checkpointed_with_policy(store, journal, c, policy)
                    .await
                    .unwrap(),
            ))
        }
    }
    async fn ingest(&mut self, c: Change) {
        match self {
            Self::Sequential(e) => e.ingest(c).await.unwrap(),
            Self::Concurrent(e) => e.handle().ingest(c).await.unwrap(),
        }
    }
    async fn schedule(&mut self, now: u64, batches: usize, inputs: usize) -> Vec<TaskBatch> {
        match self {
            Self::Sequential(e) => e
                .schedule_batches(now, batches, inputs, 1024 * 1024)
                .await
                .unwrap(),
            Self::Concurrent(e) => e
                .handle()
                .schedule_batches(now, batches, inputs, 1024 * 1024)
                .await
                .unwrap(),
        }
    }
    async fn settle(&mut self, b: &TaskBatch) {
        let r = match self {
            Self::Sequential(e) => e.apply_results(&answers(b)).await.unwrap(),
            Self::Concurrent(e) => e.handle().apply_results(answers(b)).await.unwrap(),
        };
        assert!(
            r.iter()
                .all(|r| matches!(r, ApplyResult::Applied { finished: true }))
        );
    }
    async fn close(self) {
        if let Self::Concurrent(e) = self {
            e.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn round_robin_finishes_types_before_next_project_and_resumes_across_calls() {
    for concurrent in [false, true] {
        let mut o = Owner::new(concurrent, SchedulingPolicy::RoundRobin, configuration()).await;
        for project in ["B", "A"] {
            for kind in ["Product", "Price"] {
                o.ingest(change(project, kind, "0", 1)).await;
            }
        }
        let expected = [
            "A/Price/resolve",
            "A/Price/refresh",
            "A/Product/refresh",
            "B/Price/resolve",
            "B/Price/refresh",
            "B/Product/refresh",
        ];
        assert!(o.schedule(100, 0, 32).await.is_empty());
        for (index, expected) in expected.iter().enumerate() {
            let batches = o.schedule(100, 1, 32).await;
            assert_eq!(batches.len(), 1);
            assert_eq!(&label(&batches[0].inputs[0]), expected);
            o.settle(&batches[0]).await;
            // Fresh work behind the type cursor cannot extend this project visit.
            if index == 1 {
                o.ingest(change("A", "Price", "new", 2)).await;
            }
        }
        let next = o.schedule(100, 1, 32).await;
        assert_eq!(label(&next[0].inputs[0]), "A/Price/resolve");
        o.close().await;
    }
}

#[tokio::test]
async fn round_robin_packs_one_batch_per_type_each_visit_including_single_project_wrap() {
    for concurrent in [false, true] {
        let mut c = configuration();
        c.projects.truncate(1);
        let mut o = Owner::new(concurrent, SchedulingPolicy::RoundRobin, c).await;
        for id in ["0", "1", "2"] {
            o.ingest(change("A", "Price", id, 1)).await;
        }
        let batches = o.schedule(100, 4, 2).await;
        assert_eq!(
            batches
                .iter()
                .map(|b| (label(&b.inputs[0]), b.inputs.len()))
                .collect::<Vec<_>>(),
            vec![
                ("A/Price/resolve".into(), 2),
                ("A/Price/refresh".into(), 2),
                ("A/Price/resolve".into(), 1),
                ("A/Price/refresh".into(), 1)
            ]
        );
        assert!(
            o.schedule(100, 1, 32).await.is_empty(),
            "all slots already owned"
        );
        o.close().await;
    }
}

#[tokio::test]
async fn max_latency_selects_oldest_project_then_type_and_orders_inputs_by_age() {
    for concurrent in [false, true] {
        let mut o = Owner::new(concurrent, SchedulingPolicy::MaxLatency, configuration()).await;
        o.ingest(change("A", "Price", "0", 20)).await;
        o.ingest(change("B", "Price", "0", 10)).await;
        o.ingest(change("B", "Product", "z", 1)).await;
        o.ingest(change("B", "Product", "a", 5)).await;
        let batches = o.schedule(100, 3, 32).await;
        assert_eq!(
            batches
                .iter()
                .map(|b| label(&b.inputs[0]))
                .collect::<Vec<_>>(),
            vec!["B/Product/refresh", "B/Price/resolve", "B/Price/refresh"]
        );
        assert_eq!(
            batches[0]
                .inputs
                .iter()
                .map(|t| t.entity.entity_id.as_str())
                .collect::<Vec<_>>(),
            vec!["z", "a"]
        );
        o.close().await;
    }
}

#[tokio::test]
async fn max_latency_saturates_future_timestamps_and_breaks_ties_by_stable_keys() {
    for concurrent in [false, true] {
        let mut o = Owner::new(concurrent, SchedulingPolicy::MaxLatency, configuration()).await;
        // Resolver demand is immediately eligible even when source time is ahead
        // of logical now; every age saturates to zero rather than underflowing.
        o.ingest(change("B", "Price", "0", 900)).await;
        o.ingest(change("A", "Price", "0", 999)).await;
        let batches = o.schedule(10, 2, 32).await;
        assert_eq!(
            batches
                .iter()
                .map(|b| label(&b.inputs[0]))
                .collect::<Vec<_>>(),
            vec!["A/Price/resolve", "B/Price/resolve"]
        );
        o.close().await;
    }
}

#[tokio::test]
async fn round_robin_skips_unready_types_then_admits_them_when_eligible() {
    let mut c = configuration();
    for p in &mut c.projects {
        for s in &mut p.subscriptions {
            s.view.stability_period = 100;
            s.view.max_latency = 1000;
        }
    }
    let mut o = Owner::new(false, SchedulingPolicy::RoundRobin, c).await;
    o.ingest(change("A", "Price", "0", 1)).await;
    o.ingest(change("B", "Product", "0", 1)).await;
    let first = o.schedule(50, 4, 32).await;
    assert_eq!(first.len(), 1);
    assert_eq!(label(&first[0].inputs[0]), "A/Price/resolve");
    o.settle(&first[0]).await;
    assert!(o.schedule(50, 4, 32).await.is_empty());
    let later = o.schedule(200, 4, 32).await;
    assert_eq!(
        later
            .iter()
            .map(|b| label(&b.inputs[0]))
            .collect::<Vec<_>>(),
        vec!["A/Price/refresh", "B/Product/refresh"]
    );
    o.close().await;
}

#[tokio::test]
async fn singleton_api_uses_policy_and_reopen_can_change_policy_without_changing_tasks() {
    let c = configuration();
    let store = Arc::new(SqliteStore::memory().await.unwrap());
    let journal = Arc::new(MemoryJournal::default());
    let mut e = Engine::open_checkpointed(store.clone(), journal.clone(), c.clone())
        .await
        .unwrap();
    e.ingest(change("A", "Price", "0", 10)).await.unwrap();
    e.ingest(change("B", "Product", "0", 1)).await.unwrap();
    let first = e.schedule(100, 1).await.unwrap();
    assert_eq!(label(&first[0]), "A/Price/resolve");
    drop(e);
    let mut reopened =
        Engine::open_checkpointed_with_policy(store, journal, c, SchedulingPolicy::MaxLatency)
            .await
            .unwrap();
    assert_eq!(
        reopened.tasks()[0].id,
        first[0].id,
        "existing responsibilities survive policy changes"
    );
    let second = reopened.schedule(100, 1).await.unwrap();
    assert_eq!(label(&second[0]), "B/Product/refresh");
}

#[tokio::test]
async fn round_robin_crosses_project_boundary_with_multiple_slots_in_one_call() {
    for concurrent in [false, true] {
        let mut o = Owner::new(concurrent, SchedulingPolicy::RoundRobin, configuration()).await;
        for project in ["B", "A"] {
            for id in ["0", "1"] {
                o.ingest(change(project, "Price", id, 1)).await;
            }
        }
        let batches = o.schedule(100, 8, 1).await;
        assert_eq!(
            batches
                .iter()
                .map(|b| label(&b.inputs[0]))
                .collect::<Vec<_>>(),
            vec![
                "A/Price/resolve",
                "A/Price/refresh",
                "B/Price/resolve",
                "B/Price/refresh",
                "A/Price/resolve",
                "A/Price/refresh",
                "B/Price/resolve",
                "B/Price/refresh",
            ]
        );
        o.close().await;
    }
}
