//! Event-driven bounded-horizon `DemandTaskCoordinator` implementation backed by `PendingIndex`.

mod actor;
mod lease_backend;
mod metrics;
pub mod pending_index;
mod refill;

use super::{
    DemandTaskCoordinator, DemandTaskCoordinatorDeps, DemandTaskCoordinatorError,
    DemandTaskCoordinatorStats,
    hydrator::{HydratedResolutionItem, RejectedRefreshItem, RejectedResolutionItem, WorkHydrator},
    lease::{
        EntityLeaseDriver, RefreshCapabilities, RefreshLease, RefreshLeaseTarget,
        ResolutionCapabilities, ResolutionLease,
    },
    observer::coordinator_observer_channel,
};
use crate::{
    entities::DemandObserverGuard,
    model::{EntityRef, ViewEntityRef},
    tasks::{circuit_breaker::CircuitBreakerConfig, retry::RetryPolicy},
};
use actor::{CoordinatorActor, CoordinatorCommand, ReleaseItem};
use async_trait::async_trait;
use lease_backend::{
    BoundedHorizonRefreshBackend, BoundedHorizonResolutionBackend, ClaimGuard, SourceItemMeta,
};
use metrics::BoundedHorizonMetrics;
use pending_index::{PendingIndex, SortKey};
use refill::populate_startup;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct SourceGroupKey {
    pub(super) project_id: Arc<str>,
    pub(super) entity_type: Arc<str>,
}

impl From<&EntityRef> for SourceGroupKey {
    fn from(entity: &EntityRef) -> Self {
        Self {
            project_id: entity.project_id.clone(),
            entity_type: entity.entity_type.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct ViewGroupKey {
    pub(super) project_id: Arc<str>,
    pub(super) view_id: Arc<str>,
    pub(super) instance_id: Arc<str>,
    pub(super) incarnation: Arc<str>,
}

impl From<&ViewEntityRef> for ViewGroupKey {
    fn from(entity: &ViewEntityRef) -> Self {
        Self {
            project_id: entity.project_id.clone(),
            view_id: entity.view_id.clone(),
            instance_id: entity.instance_id.clone(),
            incarnation: entity.incarnation.clone(),
        }
    }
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

        populate_startup(
            deps.sources.as_ref(),
            &mut source_index,
            config.refill_page_size,
        )
        .await?;
        populate_startup(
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
        let actor = CoordinatorActor::new(
            deps,
            config,
            metrics,
            source_index,
            view_index,
            observer_rx,
            cmd_rx,
        );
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

/// RAII guard for a parked `oneshot::Receiver` that abandons any delivered claim
/// if the caller is dropped/cancelled before constructing `ClaimGuard`.
struct ClaimReceiver<K, G> {
    rx: Option<oneshot::Receiver<(G, Vec<K>)>>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    make_abandon: fn(Vec<K>) -> CoordinatorCommand,
}

impl<K, G> ClaimReceiver<K, G> {
    fn new(
        rx: oneshot::Receiver<(G, Vec<K>)>,
        cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
        make_abandon: fn(Vec<K>) -> CoordinatorCommand,
    ) -> Self {
        Self {
            rx: Some(rx),
            cmd_tx,
            make_abandon,
        }
    }

    async fn recv(mut self) -> Result<(G, Vec<K>), DemandTaskCoordinatorError> {
        let rx = self.rx.as_mut().expect("claim receiver present");
        let res = rx.await.map_err(|_| DemandTaskCoordinatorError::Shutdown);
        self.rx = None;
        res
    }
}

impl<K, G> Drop for ClaimReceiver<K, G> {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            rx.close();
            if let Ok((_, keys)) = rx.try_recv() {
                let _ = self.cmd_tx.send((self.make_abandon)(keys));
            }
        }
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
            let receiver = ClaimReceiver::new(rx, self.cmd_tx.clone(), |keys| {
                CoordinatorCommand::AbandonResolutionClaim { keys }
            });
            self.cmd_tx
                .send(CoordinatorCommand::AcquireResolution {
                    caps: caps.clone(),
                    reply: tx,
                })
                .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
            let (group, keys) = receiver.recv().await?;

            let guard = ClaimGuard::new(keys.clone(), self.cmd_tx.clone(), |keys| {
                CoordinatorCommand::AbandonResolutionClaim { keys }
            });

            let hydrated = self
                .hydrator
                .hydrate_resolution_batch(&group.project_id, &keys, &caps)
                .await?;

            let mut release_items: Vec<ReleaseItem<EntityRef, SourceGroupKey>> = hydrated
                .rejected
                .into_iter()
                .map(|rej| match rej {
                    RejectedResolutionItem::NotPending { entity } => ReleaseItem {
                        key: entity,
                        requeue: None,
                    },
                    RejectedResolutionItem::Deferred {
                        entity,
                        schedule,
                        known_relationships,
                    } => ReleaseItem {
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
            let receiver = ClaimReceiver::new(rx, self.cmd_tx.clone(), |keys| {
                CoordinatorCommand::AbandonRefreshClaim { keys }
            });
            self.cmd_tx
                .send(CoordinatorCommand::AcquireRefresh {
                    caps: caps.clone(),
                    reply: tx,
                })
                .map_err(|_| DemandTaskCoordinatorError::Shutdown)?;
            let (group, keys) = receiver.recv().await?;

            let guard = ClaimGuard::new(keys.clone(), self.cmd_tx.clone(), |keys| {
                CoordinatorCommand::AbandonRefreshClaim { keys }
            });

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

            let release_items: Vec<ReleaseItem<ViewEntityRef, ViewGroupKey>> = hydrated
                .rejected
                .into_iter()
                .map(|rej| match rej {
                    RejectedRefreshItem::NotPending { entity } => ReleaseItem {
                        key: entity,
                        requeue: None,
                    },
                    RejectedRefreshItem::Deferred { entity, schedule } => ReleaseItem {
                        key: entity,
                        requeue: Some((group.clone(), SortKey::from(schedule), None)),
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
                    RefreshLeaseTarget {
                        project_id: group.project_id,
                        view_id: group.view_id,
                        instance_id: group.instance_id,
                        incarnation: group.incarnation,
                        destination,
                    },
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
