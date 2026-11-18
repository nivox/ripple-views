use async_trait::async_trait;
use ripple_views::{journal::MemoryJournal, scenario::*, storage::SqliteStore, *};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Clone, Copy)]
enum RacePhase {
    Target,
    Reconciliation,
    BlockedRefresh,
}

struct RacingStore {
    inner: Arc<SqliteStore>,
    remaining: AtomicUsize,
    phase: RacePhase,
    first_race_gate: Option<Arc<tokio::sync::Barrier>>,
}

#[async_trait]
impl CoordinationStore for RacingStore {
    async fn initialize(&self, config: &Configuration) -> Result<String> {
        self.inner.initialize(config).await
    }
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(entity).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        let races = match self.phase {
            RacePhase::Target => state.entity.entity_type == "Variant",
            RacePhase::Reconciliation => {
                state.entity.entity_type == "Price"
                    && state
                        .impacts
                        .get("price-variant")
                        .is_some_and(|demand| demand.bounds.is_none())
            }
            RacePhase::BlockedRefresh => {
                state.entity.entity_id == "price-00000000"
                    && state
                        .refreshes
                        .get("s-price")
                        .is_some_and(|demand| demand.bounds.is_none())
            }
        };
        let budget = if races {
            self.remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .ok()
        } else {
            None
        };
        if let Some(budget) = budget {
            if budget == 10_000
                && let Some(gate) = &self.first_race_gate
            {
                gate.wait().await;
            }
            // An actual committed intervening write invalidates the proposed CAS.
            // The target starts as an empty record so demand still needs merging.
            let previous = self.inner.get(&state.entity).await?;
            let mut raced = previous.clone().unwrap_or_else(|| EntityState {
                entity: state.entity.clone(),
                version: Version {
                    lifetime: uuid::Uuid::new_v4().to_string(),
                    sequence: 0,
                },
                metadata: Metadata::new(),
                impacts: Default::default(),
                refreshes: Default::default(),
            });
            raced.version.sequence += 1;
            assert!(
                self.inner
                    .compare_and_set(previous.as_ref().map(|record| &record.version), &raced)
                    .await?
            );
            return Ok(false);
        }
        self.inner.compare_and_set(expected, state).await
    }
    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        self.inner.delete(entity, expected).await
    }
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(after, limit).await
    }
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(after, limit).await
    }
    // Intentionally use the portable default batch implementation, proving that
    // the coordinator does not require cross-record transactions.
}

struct RacingBackend(RacePhase);

#[async_trait]
impl BackendFactory for RacingBackend {
    fn name(&self) -> &str {
        "independent-cas-with-races"
    }
    async fn open(&self) -> Result<BackendHandles> {
        Ok(BackendHandles {
            store: Arc::new(RacingStore {
                inner: Arc::new(SqliteStore::memory().await?),
                remaining: AtomicUsize::new(3),
                phase: self.0,
                first_race_gate: None,
            }),
            journal: Arc::new(MemoryJournal::default()),
            diagnostics: None,
        })
    }
}

struct CountWorkers {
    inner: Arc<FixtureWorkers>,
    resolves: AtomicUsize,
    refreshes: AtomicUsize,
}

#[async_trait]
impl ImpactResolver for CountWorkers {
    async fn resolve(&self, task: &Task, continuation: Option<&str>) -> Result<ResolutionPage> {
        self.resolves.fetch_add(1, Ordering::SeqCst);
        self.inner.resolve(task, continuation).await
    }
}

#[async_trait]
impl Materializer for CountWorkers {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        self.inner.materialize(task).await
    }
}

async fn deferred_results_do_not_repeat_workers(phase: RacePhase) {
    let scenario = commerce_scenario(1);
    let changes = scenario.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(&RacingBackend(phase), scenario)
        .await
        .unwrap();
    runner.ingest(changes).await.unwrap();
    let workers = Arc::new(CountWorkers {
        inner: runner.workers.clone(),
        resolves: AtomicUsize::new(0),
        refreshes: AtomicUsize::new(0),
    });
    let report = runner
        .run_with_workers(
            100,
            RunOptions {
                parallelism: 4,
                ..RunOptions::default()
            },
            workers.clone(),
            workers.clone(),
        )
        .await
        .unwrap();
    assert!(report.deferred_result_attempts > 0);
    assert_eq!(report.tasks_completed, 4);
    assert_eq!(report.worker_execution.count, 4);
    assert_eq!(workers.resolves.load(Ordering::SeqCst), 2);
    assert_eq!(workers.refreshes.load(Ordering::SeqCst), 2);
    assert_eq!(runner.workers.outputs().await.len(), 2);
    assert!(runner.engine.is_idle().await.unwrap());
}

#[tokio::test]
async fn target_cas_deferral_reuses_original_worker_answer() {
    deferred_results_do_not_repeat_workers(RacePhase::Target).await;
}

#[tokio::test]
async fn journaled_deferral_can_settle_during_next_admission_pass() {
    deferred_results_do_not_repeat_workers(RacePhase::Reconciliation).await;
}

struct CountLiveJournal {
    inner: MemoryJournal,
    active: AtomicUsize,
    peak: Arc<AtomicUsize>,
}

#[async_trait]
impl Journal for CountLiveJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let offset = self.inner.append(entry).await?;
        match &entry.event {
            JournalEvent::TaskCreated(_) => {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(active, Ordering::SeqCst);
            }
            JournalEvent::Reconciled { .. } => {
                self.active.fetch_sub(1, Ordering::SeqCst);
            }
            _ => {}
        }
        Ok(offset)
    }
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

struct CappedBackend {
    peak: Arc<AtomicUsize>,
}

#[async_trait]
impl BackendFactory for CappedBackend {
    fn name(&self) -> &str {
        "blocked-source-reconciliation"
    }
    async fn open(&self) -> Result<BackendHandles> {
        Ok(BackendHandles {
            store: Arc::new(RacingStore {
                inner: Arc::new(SqliteStore::memory().await?),
                remaining: AtomicUsize::new(10_000),
                phase: RacePhase::Reconciliation,
                first_race_gate: None,
            }),
            journal: Arc::new(CountLiveJournal {
                inner: MemoryJournal::default(),
                active: AtomicUsize::new(0),
                peak: self.peak.clone(),
            }),
            diagnostics: None,
        })
    }
}

#[tokio::test]
async fn unreconciled_outcomes_still_count_toward_admission_capacity() {
    let peak = Arc::new(AtomicUsize::new(0));
    let scenario = commerce_scenario(4);
    let changes = scenario.changes.clone();
    let mut runner =
        ScenarioRunner::open_checkpointed(&CappedBackend { peak: peak.clone() }, scenario)
            .await
            .unwrap();
    runner.ingest(changes).await.unwrap();
    let result = runner
        .run_with_options(
            100,
            RunOptions {
                parallelism: 4,
                admission_batch: 4,
                result_batch: 4,
                max_admitted_tasks: 4,
                max_steps: 12,
                ..RunOptions::default()
            },
        )
        .await;
    assert!(
        result.is_err(),
        "blocked reconciliation must not claim convergence"
    );
    assert!(peak.load(Ordering::SeqCst) <= 4);
    assert!(runner.engine.active_task_count() <= 4);
    assert!(!runner.engine.is_idle().await.unwrap());
}

struct FairBackend {
    gate: Arc<tokio::sync::Barrier>,
    journal: Arc<MemoryJournal>,
}

#[async_trait]
impl BackendFactory for FairBackend {
    fn name(&self) -> &str {
        "one-blocked-refresh"
    }
    async fn open(&self) -> Result<BackendHandles> {
        Ok(BackendHandles {
            store: Arc::new(RacingStore {
                inner: Arc::new(SqliteStore::memory().await?),
                remaining: AtomicUsize::new(10_000),
                phase: RacePhase::BlockedRefresh,
                first_race_gate: Some(self.gate.clone()),
            }),
            journal: self.journal.clone(),
            diagnostics: None,
        })
    }
}

struct OrderedRefresh {
    inner: Arc<FixtureWorkers>,
    gate: Arc<tokio::sync::Barrier>,
}

#[async_trait]
impl Materializer for OrderedRefresh {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        let coverage = self.inner.materialize(task).await?;
        if task.entity.entity_id == "price-00000001" {
            self.gate.wait().await;
        }
        Ok(coverage)
    }
}

#[tokio::test]
async fn a_deferred_single_result_batch_does_not_starve_a_ready_peer() {
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let journal = Arc::new(MemoryJournal::default());
    let mut scenario = commerce_scenario(2);
    scenario.configuration.rules.clear();
    scenario.configuration.projects[0]
        .subscriptions
        .retain(|subscription| subscription.id == "s-price");
    let changes = scenario.changes.clone();
    let mut runner = ScenarioRunner::open_checkpointed(
        &FairBackend {
            gate: gate.clone(),
            journal: journal.clone(),
        },
        scenario,
    )
    .await
    .unwrap();
    runner.ingest(changes).await.unwrap();
    let materializer = Arc::new(OrderedRefresh {
        inner: runner.workers.clone(),
        gate,
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        runner.run_with_workers(
            100,
            RunOptions {
                parallelism: 2,
                result_batch: 1,
                max_admitted_tasks: 2,
                max_steps: 30,
                ..RunOptions::default()
            },
            runner.workers.clone(),
            materializer,
        ),
    )
    .await
    .unwrap();
    assert!(result.is_err(), "one source remains blocked");
    let healthy = commerce_entity("Price", "price-00000001");
    let state = runner.store.get(&healthy).await.unwrap().unwrap();
    assert_eq!(state.refreshes["s-price"].covered_through, Some(100));
    assert!(state.refreshes["s-price"].bounds.is_none());
    let entries = journal.replay().await.unwrap();
    let healthy_id = entries
        .iter()
        .find_map(|entry| match &entry.event {
            JournalEvent::TaskCreated(task) if task.entity == healthy => Some(task.id.as_str()),
            _ => None,
        })
        .unwrap();
    assert!(entries.iter().any(|entry| matches!(&entry.event, JournalEvent::Reconciled { task_id } if task_id == healthy_id)));
}
