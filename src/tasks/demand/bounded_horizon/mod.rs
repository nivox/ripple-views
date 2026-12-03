//! Event-driven bounded-horizon `DemandTaskCoordinator` implementation backed by `PendingIndex`.

pub mod pending_index;

use super::{
    DemandTaskCoordinator, DemandTaskCoordinatorDeps, DemandTaskCoordinatorError,
    DemandTaskCoordinatorStats,
    hydrator::{HydratedResolutionItem, RejectedRefreshItem, RejectedResolutionItem, WorkHydrator},
    lease::{
        EntityLeaseDriver, RefreshCapabilities, RefreshLease, RefreshLeaseBackend, RefreshWorkItem,
        ResolutionCapabilities, ResolutionLease, ResolutionLeaseBackend, ResolutionWorkItem,
    },
    observer::{CoordinatorObserverReceiver, DemandEvent, coordinator_observer_channel},
};
use crate::{
    entities::{
        DemandObserverGuard, RecordFailureOutcome, RefreshError, ResolutionSettleOutcome,
        ResolutionTargetPage, ResolveError, ViewRefreshSettleOutcome,
    },
    model::{EntityRef, Timestamp, ViewEntityRef},
    store::{PendingEntry, SourceEntityStore, StoreError, ViewEntityStore},
    tasks::{
        circuit_breaker::{CircuitBreakerConfig, GroupCircuitBreaker},
        retry::{LeaseFailure, RetryPolicy},
    },
};
use async_trait::async_trait;
use pending_index::{PendingIndex, RequeueEntry, SortKey};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, atomic::Ordering as AtomicOrdering},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct SourceGroupKey {
    project_id: Arc<str>,
    entity_type: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ViewGroupKey {
    project_id: Arc<str>,
    view_id: Arc<str>,
    instance_id: Arc<str>,
    incarnation: Arc<str>,
}

/// Configuration for `BoundedHorizonCoordinator`.
#[derive(Clone, Copy, Debug)]
pub struct BoundedHorizonConfig {
    pub max_ready_sources: usize,
    pub source_low_watermark: usize,
    pub max_ready_views: usize,
    pub view_low_watermark: usize,
    pub refill_page_size: usize,
    pub observer_channel_capacity: usize,
    pub periodic_reconcile_interval: Option<Duration>,
    pub retry_policy: RetryPolicy,
    pub circuit_breaker: CircuitBreakerConfig,
}

impl Default for BoundedHorizonConfig {
    fn default() -> Self {
        Self {
            max_ready_sources: 4_096,
            source_low_watermark: 1_024,
            max_ready_views: 4_096,
            view_low_watermark: 1_024,
            refill_page_size: 512,
            observer_channel_capacity: 1_024,
            periodic_reconcile_interval: Some(Duration::from_secs(30)),
            retry_policy: RetryPolicy::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
        }
    }
}

/// Snapshot of in-memory `PendingIndex` counters for observability and tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoundedHorizonIndexStats {
    pub ready_sources: usize,
    pub in_flight_sources: usize,
    pub source_has_overflow: bool,
    pub ready_views: usize,
    pub in_flight_views: usize,
    pub view_has_overflow: bool,
}

#[derive(Clone, Default)]
struct BoundedHorizonMetrics {
    #[cfg(feature = "opentelemetry")]
    inner: Option<OtelInstruments>,
}

#[cfg(feature = "opentelemetry")]
#[derive(Clone)]
struct OtelInstruments {
    leases_finished: opentelemetry::metrics::Counter<u64>,
    refills_started: opentelemetry::metrics::Counter<u64>,
    circuit_breaker_trips: opentelemetry::metrics::Counter<u64>,
}

impl BoundedHorizonMetrics {
    #[cfg(feature = "opentelemetry")]
    fn new(meter: Option<&opentelemetry::metrics::Meter>) -> Self {
        Self {
            inner: meter.map(|m| OtelInstruments {
                leases_finished: m
                    .u64_counter("ripple_views.tasks.leases_finished")
                    .with_description("Demand leases completed, failed, or abandoned")
                    .build(),
                refills_started: m
                    .u64_counter("ripple_views.tasks.refills_started")
                    .with_description("Bounded-horizon refill scans started")
                    .build(),
                circuit_breaker_trips: m
                    .u64_counter("ripple_views.tasks.circuit_breaker_trips")
                    .with_description("Group circuit breaker trips")
                    .build(),
            }),
        }
    }

    #[cfg(not(feature = "opentelemetry"))]
    fn disabled() -> Self {
        Self {}
    }

    fn record_lease(&self, kind: &'static str, outcome: &'static str) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = (kind, outcome);
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.leases_finished.add(
                1,
                &[
                    opentelemetry::KeyValue::new("task.kind", kind),
                    opentelemetry::KeyValue::new("task.outcome", outcome),
                ],
            );
        }
    }

    fn record_refill(&self, kind: &'static str) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = kind;
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.refills_started
                .add(1, &[opentelemetry::KeyValue::new("task.kind", kind)]);
        }
    }

    fn record_breaker_trip(&self, kind: &'static str) {
        #[cfg(not(feature = "opentelemetry"))]
        let _ = kind;
        #[cfg(feature = "opentelemetry")]
        if let Some(inst) = &self.inner {
            inst.circuit_breaker_trips
                .add(1, &[opentelemetry::KeyValue::new("task.kind", kind)]);
        }
    }
}

struct SourceReleaseItem {
    key: EntityRef,
    requeue: Option<RequeueEntry<SourceGroupKey>>,
}

struct RefreshReleaseItem {
    key: ViewEntityRef,
    requeue: Option<(ViewGroupKey, SortKey)>,
}

enum CoordinatorCommand {
    AcquireResolution {
        caps: ResolutionCapabilities,
        reply: oneshot::Sender<(SourceGroupKey, Vec<EntityRef>)>,
    },
    AcquireRefresh {
        caps: RefreshCapabilities,
        reply: oneshot::Sender<(ViewGroupKey, Vec<ViewEntityRef>)>,
    },
    ReleaseResolutionNeutral {
        items: Vec<SourceReleaseItem>,
    },
    ReleaseRefreshNeutral {
        items: Vec<RefreshReleaseItem>,
    },
    CompleteResolution {
        group: SourceGroupKey,
        items: Vec<SourceReleaseItem>,
    },
    FailResolution {
        group: SourceGroupKey,
        items: Vec<SourceReleaseItem>,
    },
    StoreErrorResolution {
        group: SourceGroupKey,
        items: Vec<SourceReleaseItem>,
    },
    CompleteRefresh {
        group: ViewGroupKey,
        items: Vec<RefreshReleaseItem>,
    },
    FailRefresh {
        group: ViewGroupKey,
        items: Vec<RefreshReleaseItem>,
    },
    StoreErrorRefresh {
        group: ViewGroupKey,
        items: Vec<RefreshReleaseItem>,
    },
    AbandonResolutionClaim {
        keys: Vec<EntityRef>,
    },
    AbandonRefreshClaim {
        keys: Vec<ViewEntityRef>,
    },
    AbandonResolutionLease {
        keys: Vec<EntityRef>,
    },
    AbandonRefreshLease {
        keys: Vec<ViewEntityRef>,
    },
    ClockAdvanced,
    Stats {
        reply: oneshot::Sender<DemandTaskCoordinatorStats>,
    },
    IndexStats {
        reply: oneshot::Sender<BoundedHorizonIndexStats>,
    },
    Shutdown,
}

enum RefillPageResult<K, G> {
    Page {
        rows: Vec<(K, G, SortKey)>,
        last: Option<PendingEntry<K>>,
    },
    Error,
}

struct ResolutionWaiter {
    caps: ResolutionCapabilities,
    reply: oneshot::Sender<(SourceGroupKey, Vec<EntityRef>)>,
}

struct RefreshWaiter {
    caps: RefreshCapabilities,
    reply: oneshot::Sender<(ViewGroupKey, Vec<ViewEntityRef>)>,
}

/// Event-driven `DemandTaskCoordinator` owning bounded-horizon source and view `PendingIndex`es.
pub struct BoundedHorizonCoordinator {
    hydrator: WorkHydrator,
    lease_driver: EntityLeaseDriver,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    join: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    observer_guard: std::sync::Mutex<Option<DemandObserverGuard>>,
}

impl BoundedHorizonCoordinator {
    /// Attach a `DemandObserver` to `deps.entities`, populate both `PendingIndex`es from
    /// durable storage, and start the coordinator actor loop.
    pub async fn start(
        deps: DemandTaskCoordinatorDeps,
        config: BoundedHorizonConfig,
    ) -> Result<Self, DemandTaskCoordinatorError> {
        let (observer, observer_rx) =
            coordinator_observer_channel(config.observer_channel_capacity);
        let observer_guard = deps.entities.attach_demand_observer(Arc::new(observer));

        let mut source_index =
            PendingIndex::new(config.max_ready_sources, config.source_low_watermark);
        let mut view_index = PendingIndex::new(config.max_ready_views, config.view_low_watermark);

        populate_sources_startup(
            deps.sources.as_ref(),
            &mut source_index,
            config.refill_page_size,
        )
        .await?;
        populate_views_startup(
            deps.views.as_ref(),
            &mut view_index,
            config.refill_page_size,
        )
        .await?;

        #[cfg(feature = "opentelemetry")]
        let metrics = BoundedHorizonMetrics::new(deps.meter.as_ref());
        #[cfg(not(feature = "opentelemetry"))]
        let metrics = BoundedHorizonMetrics::disabled();

        let hydrator = WorkHydrator::from_deps(&deps);
        let lease_driver = EntityLeaseDriver::new(
            deps.entities.clone(),
            deps.source_clock.clone(),
            config.retry_policy,
        );

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let actor = CoordinatorActor {
            deps,
            config,
            metrics,
            source_index,
            view_index,
            source_breakers: GroupCircuitBreaker::new(config.circuit_breaker),
            view_breakers: GroupCircuitBreaker::new(config.circuit_breaker),
            observer_rx,
            cmd_rx,
            resolution_waiters: Vec::new(),
            refresh_waiters: Vec::new(),
            counters: CoordinatorCounters::default(),
        };
        let join = tokio::spawn(actor.run());

        Ok(Self {
            hydrator,
            lease_driver,
            cmd_tx,
            join: tokio::sync::Mutex::new(Some(join)),
            observer_guard: std::sync::Mutex::new(Some(observer_guard)),
        })
    }

    /// Inspect internal `PendingIndex` counters for observability and tests.
    pub async fn index_stats(
        &self,
    ) -> Result<BoundedHorizonIndexStats, DemandTaskCoordinatorError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(CoordinatorCommand::IndexStats { reply: tx })
            .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
        rx.await.map_err(|_| DemandTaskCoordinatorError::Shutdown)
    }
}

#[async_trait]
impl DemandTaskCoordinator for BoundedHorizonCoordinator {
    async fn acquire_resolution(
        &self,
        caps: ResolutionCapabilities,
    ) -> Result<ResolutionLease, DemandTaskCoordinatorError> {
        loop {
            let (tx, rx) = oneshot::channel();
            self.cmd_tx
                .send(CoordinatorCommand::AcquireResolution {
                    caps: caps.clone(),
                    reply: tx,
                })
                .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
            let (group, keys) = rx.await.map_err(|_| DemandTaskCoordinatorError::Shutdown)?;

            let guard = ResolutionClaimGuard {
                keys: keys.clone(),
                cmd_tx: self.cmd_tx.clone(),
                armed: true,
            };

            let hydrated = self
                .hydrator
                .hydrate_resolution_batch(&group.project_id, &keys, &caps)
                .await?;

            let mut release_items: Vec<SourceReleaseItem> = hydrated
                .rejected
                .into_iter()
                .map(|rej| match rej {
                    RejectedResolutionItem::NotPending { entity } => SourceReleaseItem {
                        key: entity,
                        requeue: None,
                    },
                    RejectedResolutionItem::Deferred {
                        entity,
                        schedule,
                        known_relationships,
                    } => SourceReleaseItem {
                        key: entity,
                        requeue: Some((
                            group.clone(),
                            SortKey::from(schedule),
                            Some(known_relationships),
                        )),
                    },
                })
                .collect();

            if let Some(target_rel) = hydrated.relationship_id {
                if !release_items.is_empty() {
                    let _ = self
                        .cmd_tx
                        .send(CoordinatorCommand::ReleaseResolutionNeutral {
                            items: std::mem::take(&mut release_items),
                        });
                }

                guard.disarm();
                let mut item_meta = HashMap::with_capacity(hydrated.chosen.len());
                let mut work_items = Vec::with_capacity(hydrated.chosen.len());
                for HydratedResolutionItem {
                    work_item,
                    schedule,
                    next_other_schedule,
                    known_relationships,
                } in hydrated.chosen
                {
                    item_meta.insert(
                        work_item.entity.clone(),
                        SourceItemMeta {
                            original_sk: SortKey::from(schedule),
                            next_other_sk: next_other_schedule.map(SortKey::from),
                            known_relationships,
                        },
                    );
                    work_items.push(work_item);
                }

                let backend = Box::new(BoundedHorizonResolutionBackend {
                    driver: self.lease_driver.clone(),
                    relationship_id: target_rel.clone(),
                    group: group.clone(),
                    item_meta,
                    cmd_tx: self.cmd_tx.clone(),
                });
                return Ok(ResolutionLease::new(
                    group.project_id,
                    target_rel,
                    work_items,
                    backend,
                ));
            }

            guard.disarm();
            let _ = self
                .cmd_tx
                .send(CoordinatorCommand::ReleaseResolutionNeutral {
                    items: release_items,
                });
        }
    }

    async fn acquire_refresh(
        &self,
        caps: RefreshCapabilities,
    ) -> Result<RefreshLease, DemandTaskCoordinatorError> {
        loop {
            let (tx, rx) = oneshot::channel();
            self.cmd_tx
                .send(CoordinatorCommand::AcquireRefresh {
                    caps: caps.clone(),
                    reply: tx,
                })
                .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
            let (group, keys) = rx.await.map_err(|_| DemandTaskCoordinatorError::Shutdown)?;

            let guard = RefreshClaimGuard {
                keys: keys.clone(),
                cmd_tx: self.cmd_tx.clone(),
                armed: true,
            };

            let hydrated = self
                .hydrator
                .hydrate_refresh_batch(
                    &group.project_id,
                    &group.view_id,
                    &group.instance_id,
                    &group.incarnation,
                    &keys,
                )
                .await?;

            let release_items: Vec<RefreshReleaseItem> = hydrated
                .rejected
                .into_iter()
                .map(|rej| match rej {
                    RejectedRefreshItem::NotPending { entity } => RefreshReleaseItem {
                        key: entity,
                        requeue: None,
                    },
                    RejectedRefreshItem::Deferred { entity, schedule } => RefreshReleaseItem {
                        key: entity,
                        requeue: Some((group.clone(), SortKey::from(schedule))),
                    },
                })
                .collect();

            if !hydrated.chosen.is_empty() {
                let destination = hydrated
                    .destination
                    .expect("hydrated refresh batch with chosen items has destination");
                if !release_items.is_empty() {
                    let _ = self.cmd_tx.send(CoordinatorCommand::ReleaseRefreshNeutral {
                        items: release_items,
                    });
                }

                guard.disarm();
                let mut original_schedules = HashMap::with_capacity(hydrated.chosen.len());
                for item in &hydrated.chosen {
                    original_schedules.insert(
                        item.entity.clone(),
                        SortKey {
                            eligible_at: item.demand.effective_eligible_at(),
                            pending_since: item.demand.bounds.earliest,
                        },
                    );
                }

                let backend = Box::new(BoundedHorizonRefreshBackend {
                    driver: self.lease_driver.clone(),
                    group: group.clone(),
                    original_schedules,
                    cmd_tx: self.cmd_tx.clone(),
                });
                return Ok(RefreshLease::new(
                    group.project_id,
                    group.view_id,
                    group.instance_id,
                    group.incarnation,
                    destination,
                    hydrated.chosen,
                    backend,
                ));
            }

            guard.disarm();
            let _ = self.cmd_tx.send(CoordinatorCommand::ReleaseRefreshNeutral {
                items: release_items,
            });
        }
    }

    fn notify_clock_advanced(&self) {
        let _ = self.cmd_tx.send(CoordinatorCommand::ClockAdvanced);
    }

    async fn stats(&self) -> Result<DemandTaskCoordinatorStats, DemandTaskCoordinatorError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(CoordinatorCommand::Stats { reply: tx })
            .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
        rx.await.map_err(|_| DemandTaskCoordinatorError::Shutdown)
    }

    async fn shutdown(&self) -> Result<(), DemandTaskCoordinatorError> {
        let _ = self.cmd_tx.send(CoordinatorCommand::Shutdown);
        if let Ok(mut guard) = self.observer_guard.lock() {
            guard.take();
        }
        let handle = self.join.lock().await.take();
        if let Some(join) = handle {
            let _ = join.await;
        }
        Ok(())
    }
}

impl Drop for BoundedHorizonCoordinator {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(CoordinatorCommand::Shutdown);
        if let Ok(mut guard) = self.observer_guard.lock() {
            guard.take();
        }
    }
}

struct SourceItemMeta {
    original_sk: SortKey,
    next_other_sk: Option<SortKey>,
    known_relationships: Vec<Arc<str>>,
}

struct BoundedHorizonResolutionBackend {
    driver: EntityLeaseDriver,
    relationship_id: Arc<str>,
    group: SourceGroupKey,
    item_meta: HashMap<EntityRef, SourceItemMeta>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
}

impl BoundedHorizonResolutionBackend {
    fn fallback_requeue_items(&self, items: &[ResolutionWorkItem]) -> Vec<SourceReleaseItem> {
        items
            .iter()
            .map(|item| {
                let meta = &self.item_meta[&item.entity];
                let effective = match meta.next_other_sk {
                    Some(other) if other < meta.original_sk => other,
                    _ => meta.original_sk,
                };
                SourceReleaseItem {
                    key: item.entity.clone(),
                    requeue: Some((
                        self.group.clone(),
                        effective,
                        Some(meta.known_relationships.clone()),
                    )),
                }
            })
            .collect()
    }
}

#[async_trait]
impl ResolutionLeaseBackend for BoundedHorizonResolutionBackend {
    async fn apply_targets(&self, pages: &[ResolutionTargetPage]) -> Result<(), ResolveError> {
        self.driver.apply_resolution_targets(pages).await
    }

    async fn complete(
        self: Box<Self>,
        items: &[ResolutionWorkItem],
        covered_through_by_entity: &[(EntityRef, Timestamp)],
    ) -> Result<Vec<ResolutionSettleOutcome>, ResolveError> {
        match self
            .driver
            .complete_resolutions(&self.relationship_id, items, covered_through_by_entity)
            .await
        {
            Ok(settled) => {
                let mut release_items = Vec::with_capacity(items.len());
                for item in items {
                    let meta = &self.item_meta[&item.entity];
                    let requeue = match settled.by_entity.get(&item.entity) {
                        Some(ResolutionSettleOutcome::PartiallyCovered {
                            remaining_pending_since,
                        }) => {
                            let sk = SortKey {
                                eligible_at: *remaining_pending_since,
                                pending_since: *remaining_pending_since,
                            };
                            let effective = match meta.next_other_sk {
                                Some(other) if other < sk => other,
                                _ => sk,
                            };
                            Some((
                                self.group.clone(),
                                effective,
                                Some(meta.known_relationships.clone()),
                            ))
                        }
                        Some(_) => meta.next_other_sk.map(|sk| {
                            let remaining: Vec<Arc<str>> = meta
                                .known_relationships
                                .iter()
                                .filter(|r| *r != &self.relationship_id)
                                .cloned()
                                .collect();
                            (self.group.clone(), sk, Some(remaining))
                        }),
                        None => Some((
                            self.group.clone(),
                            match meta.next_other_sk {
                                Some(other) if other < meta.original_sk => other,
                                _ => meta.original_sk,
                            },
                            Some(meta.known_relationships.clone()),
                        )),
                    };
                    release_items.push(SourceReleaseItem {
                        key: item.entity.clone(),
                        requeue,
                    });
                }
                let _ = self.cmd_tx.send(CoordinatorCommand::CompleteResolution {
                    group: self.group,
                    items: release_items,
                });
                Ok(settled.outcomes)
            }
            Err(err) => {
                let release_items = self.fallback_requeue_items(items);
                let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorResolution {
                    group: self.group,
                    items: release_items,
                });
                Err(err)
            }
        }
    }

    async fn fail(
        self: Box<Self>,
        items: &[ResolutionWorkItem],
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<Vec<RecordFailureOutcome>, ResolveError> {
        match self
            .driver
            .fail_resolutions(&self.relationship_id, items, failures)
            .await
        {
            Ok(failed) => {
                let mut release_items = Vec::with_capacity(items.len());
                for item in items {
                    let meta = &self.item_meta[&item.entity];
                    let requeue = match failed.by_entity.get(&item.entity) {
                        Some(RecordFailureOutcome::Recorded { retry_after, .. }) => {
                            let sk = SortKey {
                                eligible_at: meta.original_sk.pending_since.max(*retry_after),
                                pending_since: meta.original_sk.pending_since,
                            };
                            let effective = match meta.next_other_sk {
                                Some(other) if other < sk => other,
                                _ => sk,
                            };
                            Some((
                                self.group.clone(),
                                effective,
                                Some(meta.known_relationships.clone()),
                            ))
                        }
                        Some(_) => None,
                        None => Some((
                            self.group.clone(),
                            match meta.next_other_sk {
                                Some(other) if other < meta.original_sk => other,
                                _ => meta.original_sk,
                            },
                            Some(meta.known_relationships.clone()),
                        )),
                    };
                    release_items.push(SourceReleaseItem {
                        key: item.entity.clone(),
                        requeue,
                    });
                }
                let _ = self.cmd_tx.send(CoordinatorCommand::FailResolution {
                    group: self.group,
                    items: release_items,
                });
                Ok(failed.outcomes)
            }
            Err(err) => {
                let release_items = self.fallback_requeue_items(items);
                let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorResolution {
                    group: self.group,
                    items: release_items,
                });
                Err(err)
            }
        }
    }

    fn abandon(self: Box<Self>) {
        let keys = self.item_meta.into_keys().collect();
        let _ = self
            .cmd_tx
            .send(CoordinatorCommand::AbandonResolutionLease { keys });
    }
}

struct BoundedHorizonRefreshBackend {
    driver: EntityLeaseDriver,
    group: ViewGroupKey,
    original_schedules: HashMap<ViewEntityRef, SortKey>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
}

impl BoundedHorizonRefreshBackend {
    fn fallback_requeue_items(&self, items: &[RefreshWorkItem]) -> Vec<RefreshReleaseItem> {
        items
            .iter()
            .map(|item| RefreshReleaseItem {
                key: item.entity.clone(),
                requeue: Some((self.group.clone(), self.original_schedules[&item.entity])),
            })
            .collect()
    }
}

#[async_trait]
impl RefreshLeaseBackend for BoundedHorizonRefreshBackend {
    async fn complete(
        self: Box<Self>,
        items: &[RefreshWorkItem],
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
    ) -> Result<Vec<ViewRefreshSettleOutcome>, RefreshError> {
        match self
            .driver
            .complete_refreshes(items, covered_through_by_entity)
            .await
        {
            Ok(settled) => {
                let mut release_items = Vec::with_capacity(items.len());
                for item in items {
                    let requeue = match settled.by_entity.get(&item.entity) {
                        Some(ViewRefreshSettleOutcome::PartiallyCovered {
                            eligible_at,
                            remaining_pending_since,
                        }) => Some((
                            self.group.clone(),
                            SortKey {
                                eligible_at: *eligible_at,
                                pending_since: *remaining_pending_since,
                            },
                        )),
                        Some(_) => None,
                        None => Some((self.group.clone(), self.original_schedules[&item.entity])),
                    };
                    release_items.push(RefreshReleaseItem {
                        key: item.entity.clone(),
                        requeue,
                    });
                }
                let _ = self.cmd_tx.send(CoordinatorCommand::CompleteRefresh {
                    group: self.group,
                    items: release_items,
                });
                Ok(settled.outcomes)
            }
            Err(err) => {
                let release_items = self.fallback_requeue_items(items);
                let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorRefresh {
                    group: self.group,
                    items: release_items,
                });
                Err(err)
            }
        }
    }

    async fn fail(
        self: Box<Self>,
        items: &[RefreshWorkItem],
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<Vec<RecordFailureOutcome>, RefreshError> {
        match self.driver.fail_refreshes(items, failures).await {
            Ok(failed) => {
                let mut release_items = Vec::with_capacity(items.len());
                for item in items {
                    let requeue = match failed.by_entity.get(&item.entity) {
                        Some(RecordFailureOutcome::Recorded { retry_after, .. }) => Some((
                            self.group.clone(),
                            SortKey {
                                eligible_at: item.demand.eligible_at.max(*retry_after),
                                pending_since: item.demand.bounds.earliest,
                            },
                        )),
                        Some(_) => None,
                        None => Some((self.group.clone(), self.original_schedules[&item.entity])),
                    };
                    release_items.push(RefreshReleaseItem {
                        key: item.entity.clone(),
                        requeue,
                    });
                }
                let _ = self.cmd_tx.send(CoordinatorCommand::FailRefresh {
                    group: self.group,
                    items: release_items,
                });
                Ok(failed.outcomes)
            }
            Err(err) => {
                let release_items = self.fallback_requeue_items(items);
                let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorRefresh {
                    group: self.group,
                    items: release_items,
                });
                Err(err)
            }
        }
    }

    fn abandon(self: Box<Self>) {
        let keys = self.original_schedules.into_keys().collect();
        let _ = self
            .cmd_tx
            .send(CoordinatorCommand::AbandonRefreshLease { keys });
    }
}

struct ResolutionClaimGuard {
    keys: Vec<EntityRef>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    armed: bool,
}

impl ResolutionClaimGuard {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for ResolutionClaimGuard {
    fn drop(&mut self) {
        if self.armed {
            let keys = std::mem::take(&mut self.keys);
            let _ = self
                .cmd_tx
                .send(CoordinatorCommand::AbandonResolutionClaim { keys });
        }
    }
}

struct RefreshClaimGuard {
    keys: Vec<ViewEntityRef>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    armed: bool,
}

impl RefreshClaimGuard {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for RefreshClaimGuard {
    fn drop(&mut self) {
        if self.armed {
            let keys = std::mem::take(&mut self.keys);
            let _ = self
                .cmd_tx
                .send(CoordinatorCommand::AbandonRefreshClaim { keys });
        }
    }
}

async fn populate_sources_startup(
    store: &dyn SourceEntityStore,
    index: &mut PendingIndex<EntityRef, SourceGroupKey>,
    page_size: usize,
) -> Result<(), StoreError> {
    if !index.begin_refill() {
        return Ok(());
    }
    let mut cursor: Option<PendingEntry<EntityRef>> = None;
    loop {
        let page = store.scan_pending(cursor.as_ref(), page_size).await?;
        let last = page.last().cloned();
        let rows = page
            .into_iter()
            .map(|entry| {
                let group = SourceGroupKey {
                    project_id: entry.key.project_id.clone(),
                    entity_type: entry.key.entity_type.clone(),
                };
                let sk = SortKey {
                    eligible_at: entry.eligible_at,
                    pending_since: entry.pending_since,
                };
                (entry.key, group, sk)
            })
            .collect();
        let cont = index.merge_refill_page(rows, page_size);
        if !cont {
            break;
        }
        cursor = last;
    }
    let _ = index.finish_refill();
    Ok(())
}

async fn populate_views_startup(
    store: &dyn ViewEntityStore,
    index: &mut PendingIndex<ViewEntityRef, ViewGroupKey>,
    page_size: usize,
) -> Result<(), StoreError> {
    if !index.begin_refill() {
        return Ok(());
    }
    let mut cursor: Option<PendingEntry<ViewEntityRef>> = None;
    loop {
        let page = store.scan_pending(cursor.as_ref(), page_size).await?;
        let last = page.last().cloned();
        let rows = page
            .into_iter()
            .map(|entry| {
                let group = ViewGroupKey {
                    project_id: entry.key.project_id.clone(),
                    view_id: entry.key.view_id.clone(),
                    instance_id: entry.key.instance_id.clone(),
                    incarnation: entry.key.incarnation.clone(),
                };
                let sk = SortKey {
                    eligible_at: entry.eligible_at,
                    pending_since: entry.pending_since,
                };
                (entry.key, group, sk)
            })
            .collect();
        let cont = index.merge_refill_page(rows, page_size);
        if !cont {
            break;
        }
        cursor = last;
    }
    let _ = index.finish_refill();
    Ok(())
}

#[derive(Default)]
struct CoordinatorCounters {
    completed_resolutions: u64,
    failed_resolutions: u64,
    abandoned_resolutions: u64,
    completed_refreshes: u64,
    failed_refreshes: u64,
    abandoned_refreshes: u64,
}

struct CoordinatorActor {
    deps: DemandTaskCoordinatorDeps,
    config: BoundedHorizonConfig,
    metrics: BoundedHorizonMetrics,
    source_index: PendingIndex<EntityRef, SourceGroupKey>,
    view_index: PendingIndex<ViewEntityRef, ViewGroupKey>,
    source_breakers: GroupCircuitBreaker<SourceGroupKey>,
    view_breakers: GroupCircuitBreaker<ViewGroupKey>,
    observer_rx: CoordinatorObserverReceiver,
    cmd_rx: mpsc::UnboundedReceiver<CoordinatorCommand>,
    resolution_waiters: Vec<ResolutionWaiter>,
    refresh_waiters: Vec<RefreshWaiter>,
    counters: CoordinatorCounters,
}

impl CoordinatorActor {
    async fn run(mut self) {
        let (src_refill_tx, mut src_refill_rx) =
            mpsc::unbounded_channel::<RefillPageResult<EntityRef, SourceGroupKey>>();
        let (view_refill_tx, mut view_refill_rx) =
            mpsc::unbounded_channel::<RefillPageResult<ViewEntityRef, ViewGroupKey>>();

        let mut reconcile_interval = self.config.periodic_reconcile_interval.map(|d| {
            let mut ticker = tokio::time::interval(d);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker
        });
        if let Some(ticker) = &mut reconcile_interval {
            ticker.tick().await;
        }

        loop {
            while let Ok(ev) = self.observer_rx.rx.try_recv() {
                self.apply_demand_event(ev);
            }
            if self
                .observer_rx
                .needs_source_rescan
                .swap(false, AtomicOrdering::AcqRel)
            {
                self.source_index.mark_overflow();
                self.start_source_refill_force(&src_refill_tx);
            }
            if self
                .observer_rx
                .needs_view_rescan
                .swap(false, AtomicOrdering::AcqRel)
            {
                self.view_index.mark_overflow();
                self.start_view_refill_force(&view_refill_tx);
            }
            self.dispatch_waiters();
            self.maybe_start_source_refill(&src_refill_tx);
            self.maybe_start_view_refill(&view_refill_tx);

            let wake_deadline = self.next_wake_deadline();

            tokio::select! {
                biased;

                cmd = self.cmd_rx.recv() => {
                    while let Ok(ev) = self.observer_rx.rx.try_recv() {
                        self.apply_demand_event(ev);
                    }
                    match cmd {
                        Some(CoordinatorCommand::Shutdown) | None => break,
                        Some(first) => {
                            if !self.handle_command(first) {
                                break;
                            }
                            while let Ok(next) = self.cmd_rx.try_recv() {
                                if !self.handle_command(next) {
                                    return;
                                }
                            }
                        }
                    }
                }

                ev = self.observer_rx.rx.recv() => {
                    if let Some(first) = ev {
                        self.apply_demand_event(first);
                        while let Ok(next) = self.observer_rx.rx.try_recv() {
                            self.apply_demand_event(next);
                        }
                    }
                }

                _ = self.observer_rx.rescan_notify.notified() => {
                    if self.observer_rx.needs_source_rescan.swap(false, AtomicOrdering::AcqRel) {
                        self.source_index.mark_overflow();
                        self.start_source_refill_force(&src_refill_tx);
                    }
                    if self.observer_rx.needs_view_rescan.swap(false, AtomicOrdering::AcqRel) {
                        self.view_index.mark_overflow();
                        self.start_view_refill_force(&view_refill_tx);
                    }
                }

                Some(page) = src_refill_rx.recv() => {
                    self.handle_source_refill_page(page, &src_refill_tx);
                }

                Some(page) = view_refill_rx.recv() => {
                    self.handle_view_refill_page(page, &view_refill_tx);
                }

                _ = async {
                    match &mut reconcile_interval {
                        Some(ticker) => ticker.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.source_index.mark_overflow();
                    self.view_index.mark_overflow();
                    self.start_source_refill_force(&src_refill_tx);
                    self.start_view_refill_force(&view_refill_tx);
                }

                _ = async {
                    match wake_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    fn handle_command(&mut self, cmd: CoordinatorCommand) -> bool {
        match cmd {
            CoordinatorCommand::AcquireResolution { caps, reply } => {
                self.resolution_waiters
                    .push(ResolutionWaiter { caps, reply });
            }
            CoordinatorCommand::AcquireRefresh { caps, reply } => {
                self.refresh_waiters.push(RefreshWaiter { caps, reply });
            }
            CoordinatorCommand::ReleaseResolutionNeutral { items } => {
                for item in items {
                    self.source_index.release_in_flight(&item.key, item.requeue);
                }
            }
            CoordinatorCommand::ReleaseRefreshNeutral { items } => {
                for item in items {
                    self.view_index
                        .release_in_flight(&item.key, item.requeue.map(|(g, sk)| (g, sk, None)));
                }
            }
            CoordinatorCommand::CompleteResolution { group, items } => {
                self.source_breakers.record_success(&group);
                self.counters.completed_resolutions += 1;
                self.metrics.record_lease("resolution", "completed");
                for item in items {
                    self.source_index.release_in_flight(&item.key, item.requeue);
                }
            }
            CoordinatorCommand::FailResolution { group, items } => {
                if self.source_breakers.record_failure(group, Instant::now()) {
                    self.metrics.record_breaker_trip("resolution");
                }
                self.counters.failed_resolutions += 1;
                self.metrics.record_lease("resolution", "failed");
                for item in items {
                    self.source_index.release_in_flight(&item.key, item.requeue);
                }
            }
            CoordinatorCommand::StoreErrorResolution { group, items } => {
                self.source_breakers
                    .trip_store_fallback(group, Instant::now());
                self.metrics.record_breaker_trip("resolution");
                self.counters.failed_resolutions += 1;
                self.metrics.record_lease("resolution", "store_error");
                for item in items {
                    self.source_index.release_in_flight(&item.key, item.requeue);
                }
            }
            CoordinatorCommand::CompleteRefresh { group, items } => {
                self.view_breakers.record_success(&group);
                self.counters.completed_refreshes += 1;
                self.metrics.record_lease("refresh", "completed");
                for item in items {
                    self.view_index
                        .release_in_flight(&item.key, item.requeue.map(|(g, sk)| (g, sk, None)));
                }
            }
            CoordinatorCommand::FailRefresh { group, items } => {
                if self.view_breakers.record_failure(group, Instant::now()) {
                    self.metrics.record_breaker_trip("refresh");
                }
                self.counters.failed_refreshes += 1;
                self.metrics.record_lease("refresh", "failed");
                for item in items {
                    self.view_index
                        .release_in_flight(&item.key, item.requeue.map(|(g, sk)| (g, sk, None)));
                }
            }
            CoordinatorCommand::StoreErrorRefresh { group, items } => {
                self.view_breakers
                    .trip_store_fallback(group, Instant::now());
                self.metrics.record_breaker_trip("refresh");
                self.counters.failed_refreshes += 1;
                self.metrics.record_lease("refresh", "store_error");
                for item in items {
                    self.view_index
                        .release_in_flight(&item.key, item.requeue.map(|(g, sk)| (g, sk, None)));
                }
            }
            CoordinatorCommand::AbandonResolutionClaim { keys } => {
                for key in keys {
                    self.source_index.abandon_in_flight(&key);
                }
            }
            CoordinatorCommand::AbandonRefreshClaim { keys } => {
                for key in keys {
                    self.view_index.abandon_in_flight(&key);
                }
            }
            CoordinatorCommand::AbandonResolutionLease { keys } => {
                self.counters.abandoned_resolutions += 1;
                self.metrics.record_lease("resolution", "abandoned");
                for key in keys {
                    self.source_index.abandon_in_flight(&key);
                }
            }
            CoordinatorCommand::AbandonRefreshLease { keys } => {
                self.counters.abandoned_refreshes += 1;
                self.metrics.record_lease("refresh", "abandoned");
                for key in keys {
                    self.view_index.abandon_in_flight(&key);
                }
            }
            CoordinatorCommand::ClockAdvanced => {}
            CoordinatorCommand::Stats { reply } => {
                let _ = reply.send(DemandTaskCoordinatorStats {
                    in_flight_resolutions: self.source_index.in_flight_len(),
                    in_flight_refreshes: self.view_index.in_flight_len(),
                    completed_resolutions: self.counters.completed_resolutions,
                    failed_resolutions: self.counters.failed_resolutions,
                    abandoned_resolutions: self.counters.abandoned_resolutions,
                    completed_refreshes: self.counters.completed_refreshes,
                    failed_refreshes: self.counters.failed_refreshes,
                    abandoned_refreshes: self.counters.abandoned_refreshes,
                });
            }
            CoordinatorCommand::IndexStats { reply } => {
                let _ = reply.send(BoundedHorizonIndexStats {
                    ready_sources: self.source_index.ready_len(),
                    in_flight_sources: self.source_index.in_flight_len(),
                    source_has_overflow: self.source_index.has_overflow(),
                    ready_views: self.view_index.ready_len(),
                    in_flight_views: self.view_index.in_flight_len(),
                    view_has_overflow: self.view_index.has_overflow(),
                });
            }
            CoordinatorCommand::Shutdown => return false,
        }
        true
    }

    fn apply_demand_event(&mut self, ev: DemandEvent) {
        match ev {
            DemandEvent::Sources(updates) => {
                for u in updates {
                    let group = SourceGroupKey {
                        project_id: u.entity.project_id.clone(),
                        entity_type: u.entity.entity_type.clone(),
                    };
                    let rel_deltas: Vec<(Arc<str>, bool)> = u
                        .relationships
                        .into_iter()
                        .map(|r| (r.relationship_id, r.pending.is_some()))
                        .collect();
                    self.source_index.apply_update(
                        u.entity,
                        group,
                        u.revision,
                        u.pending,
                        &rel_deltas,
                    );
                }
            }
            DemandEvent::Views(updates) => {
                for u in updates {
                    let group = ViewGroupKey {
                        project_id: u.entity.project_id.clone(),
                        view_id: u.entity.view_id.clone(),
                        instance_id: u.entity.instance_id.clone(),
                        incarnation: u.entity.incarnation.clone(),
                    };
                    self.view_index
                        .apply_update(u.entity, group, u.revision, u.pending, &[]);
                }
            }
        }
    }

    fn dispatch_waiters(&mut self) {
        let now_src = self.deps.source_clock.now();
        let now_inst = Instant::now();
        let catalog = self.deps.catalog.current();

        let mut remaining_res = Vec::with_capacity(self.resolution_waiters.len());
        for waiter in self.resolution_waiters.drain(..) {
            if waiter.reply.is_closed() {
                continue;
            }
            let allowed_types: Option<HashSet<Arc<str>>> =
                waiter.caps.relationship_ids.as_ref().map(|rel_ids| {
                    rel_ids
                        .iter()
                        .filter_map(|id| catalog.relationship(id).map(|r| r.related_type.clone()))
                        .collect()
                });
            let popped = self.source_index.pop_compatible_batch(
                now_src,
                waiter.caps.max_batch_size,
                |group| {
                    !self.source_breakers.is_open(group, now_inst)
                        && waiter
                            .caps
                            .project_ids
                            .as_ref()
                            .is_none_or(|p| p.contains(&group.project_id))
                        && allowed_types
                            .as_ref()
                            .is_none_or(|t| t.contains(&group.entity_type))
                },
                |tags| match (&waiter.caps.relationship_ids, tags) {
                    (Some(allowed), Some(known)) => known.iter().any(|r| allowed.contains(r)),
                    _ => true,
                },
            );
            if let Some(batch) = popped {
                let _ = waiter.reply.send(batch);
            } else {
                remaining_res.push(waiter);
            }
        }
        self.resolution_waiters = remaining_res;

        let mut remaining_views = Vec::with_capacity(self.refresh_waiters.len());
        for waiter in self.refresh_waiters.drain(..) {
            if waiter.reply.is_closed() {
                continue;
            }
            let popped = self.view_index.pop_compatible_batch(
                now_src,
                waiter.caps.max_batch_size,
                |group| {
                    !self.view_breakers.is_open(group, now_inst)
                        && waiter
                            .caps
                            .project_ids
                            .as_ref()
                            .is_none_or(|p| p.contains(&group.project_id))
                        && waiter
                            .caps
                            .view_ids
                            .as_ref()
                            .is_none_or(|v| v.contains(&group.view_id))
                },
                |_| true,
            );
            if let Some(batch) = popped {
                let _ = waiter.reply.send(batch);
            } else {
                remaining_views.push(waiter);
            }
        }
        self.refresh_waiters = remaining_views;
    }

    fn next_wake_deadline(&self) -> Option<Instant> {
        let now_inst = Instant::now();
        let mut earliest: Option<Instant> = None;

        if !self.resolution_waiters.is_empty() {
            if let Some(ts) = self
                .source_index
                .next_eligible_at(|g| !self.source_breakers.is_open(g, now_inst))
                && let Some(dur) = self.deps.source_clock.duration_until(ts)
            {
                let d = now_inst + dur;
                earliest = Some(earliest.map_or(d, |prev| prev.min(d)));
            }
            if let Some(rec) = self.source_breakers.next_recovery(now_inst) {
                earliest = Some(earliest.map_or(rec, |prev| prev.min(rec)));
            }
        }

        if !self.refresh_waiters.is_empty() {
            if let Some(ts) = self
                .view_index
                .next_eligible_at(|g| !self.view_breakers.is_open(g, now_inst))
                && let Some(dur) = self.deps.source_clock.duration_until(ts)
            {
                let d = now_inst + dur;
                earliest = Some(earliest.map_or(d, |prev| prev.min(d)));
            }
            if let Some(rec) = self.view_breakers.next_recovery(now_inst) {
                earliest = Some(earliest.map_or(rec, |prev| prev.min(rec)));
            }
        }

        earliest
    }

    fn maybe_start_source_refill(
        &mut self,
        tx: &mpsc::UnboundedSender<RefillPageResult<EntityRef, SourceGroupKey>>,
    ) {
        if self.source_index.needs_refill() {
            self.start_source_refill_force(tx);
        }
    }

    fn start_source_refill_force(
        &mut self,
        tx: &mpsc::UnboundedSender<RefillPageResult<EntityRef, SourceGroupKey>>,
    ) {
        if self.source_index.begin_refill() {
            self.metrics.record_refill("source");
            spawn_source_refill_page(
                self.deps.sources.clone(),
                None,
                self.config.refill_page_size,
                tx.clone(),
            );
        }
    }

    fn maybe_start_view_refill(
        &mut self,
        tx: &mpsc::UnboundedSender<RefillPageResult<ViewEntityRef, ViewGroupKey>>,
    ) {
        if self.view_index.needs_refill() {
            self.start_view_refill_force(tx);
        }
    }

    fn start_view_refill_force(
        &mut self,
        tx: &mpsc::UnboundedSender<RefillPageResult<ViewEntityRef, ViewGroupKey>>,
    ) {
        if self.view_index.begin_refill() {
            self.metrics.record_refill("view");
            spawn_view_refill_page(
                self.deps.views.clone(),
                None,
                self.config.refill_page_size,
                tx.clone(),
            );
        }
    }

    fn handle_source_refill_page(
        &mut self,
        result: RefillPageResult<EntityRef, SourceGroupKey>,
        tx: &mpsc::UnboundedSender<RefillPageResult<EntityRef, SourceGroupKey>>,
    ) {
        match result {
            RefillPageResult::Page { rows, last } => {
                let cont = self
                    .source_index
                    .merge_refill_page(rows, self.config.refill_page_size);
                if cont && last.is_some() {
                    spawn_source_refill_page(
                        self.deps.sources.clone(),
                        last,
                        self.config.refill_page_size,
                        tx.clone(),
                    );
                } else {
                    let overflowed = self.source_index.finish_refill();
                    if overflowed {
                        self.observer_rx
                            .needs_source_rescan
                            .store(true, AtomicOrdering::Release);
                        self.observer_rx.rescan_notify.notify_one();
                    }
                }
            }
            RefillPageResult::Error => {
                let _ = self.source_index.finish_refill();
            }
        }
    }

    fn handle_view_refill_page(
        &mut self,
        result: RefillPageResult<ViewEntityRef, ViewGroupKey>,
        tx: &mpsc::UnboundedSender<RefillPageResult<ViewEntityRef, ViewGroupKey>>,
    ) {
        match result {
            RefillPageResult::Page { rows, last } => {
                let cont = self
                    .view_index
                    .merge_refill_page(rows, self.config.refill_page_size);
                if cont && last.is_some() {
                    spawn_view_refill_page(
                        self.deps.views.clone(),
                        last,
                        self.config.refill_page_size,
                        tx.clone(),
                    );
                } else {
                    let overflowed = self.view_index.finish_refill();
                    if overflowed {
                        self.observer_rx
                            .needs_view_rescan
                            .store(true, AtomicOrdering::Release);
                        self.observer_rx.rescan_notify.notify_one();
                    }
                }
            }
            RefillPageResult::Error => {
                let _ = self.view_index.finish_refill();
            }
        }
    }
}

fn spawn_source_refill_page(
    store: Arc<dyn SourceEntityStore>,
    after: Option<PendingEntry<EntityRef>>,
    page_size: usize,
    tx: mpsc::UnboundedSender<RefillPageResult<EntityRef, SourceGroupKey>>,
) {
    tokio::spawn(async move {
        let msg = match store.scan_pending(after.as_ref(), page_size).await {
            Ok(page) => {
                let last = page.last().cloned();
                let rows = page
                    .into_iter()
                    .map(|entry| {
                        let group = SourceGroupKey {
                            project_id: entry.key.project_id.clone(),
                            entity_type: entry.key.entity_type.clone(),
                        };
                        let sk = SortKey {
                            eligible_at: entry.eligible_at,
                            pending_since: entry.pending_since,
                        };
                        (entry.key, group, sk)
                    })
                    .collect();
                RefillPageResult::Page { rows, last }
            }
            Err(_) => RefillPageResult::Error,
        };
        let _ = tx.send(msg);
    });
}

fn spawn_view_refill_page(
    store: Arc<dyn ViewEntityStore>,
    after: Option<PendingEntry<ViewEntityRef>>,
    page_size: usize,
    tx: mpsc::UnboundedSender<RefillPageResult<ViewEntityRef, ViewGroupKey>>,
) {
    tokio::spawn(async move {
        let msg = match store.scan_pending(after.as_ref(), page_size).await {
            Ok(page) => {
                let last = page.last().cloned();
                let rows = page
                    .into_iter()
                    .map(|entry| {
                        let group = ViewGroupKey {
                            project_id: entry.key.project_id.clone(),
                            view_id: entry.key.view_id.clone(),
                            instance_id: entry.key.instance_id.clone(),
                            incarnation: entry.key.incarnation.clone(),
                        };
                        let sk = SortKey {
                            eligible_at: entry.eligible_at,
                            pending_since: entry.pending_since,
                        };
                        (entry.key, group, sk)
                    })
                    .collect();
                RefillPageResult::Page { rows, last }
            }
            Err(_) => RefillPageResult::Error,
        };
        let _ = tx.send(msg);
    });
}
