//! Actor event loop and generic `SchedulerLane` for `BoundedHorizonCoordinator`.

use super::{
    BoundedHorizonConfig, BoundedHorizonIndexStats, SourceGroupKey, ViewGroupKey,
    metrics::{BoundedHorizonMetrics, LaneKind, LeaseOutcome},
    pending_index::{PendingIndex, RequeueEntry},
    refill::{RefillPageResult, spawn_refill_page},
};
use crate::{
    model::{EntityRef, SourceClock, Timestamp, ViewEntityRef},
    store::EntityStateStore,
    tasks::{
        circuit_breaker::{CircuitBreakerConfig, GroupCircuitBreaker},
        demand::{
            DemandTaskCoordinatorDeps, DemandTaskCoordinatorStats,
            lease::{RefreshCapabilities, ResolutionCapabilities},
            observer::{CoordinatorObserverReceiver, DemandEvent},
        },
    },
};
use std::{
    collections::HashSet,
    hash::Hash,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
    },
};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::Instant,
};

/// Key and optional requeue schedule returned to `PendingIndex` when releasing an `InFlight` item.
///
/// - `K`: Entity key type (`EntityRef` or `ViewEntityRef`).
/// - `G`: Scheduling group key (`SourceGroupKey` or `ViewGroupKey`).
pub(super) struct ReleaseItem<K, G> {
    pub(super) key: K,
    pub(super) requeue: Option<RequeueEntry<G>>,
}

/// Pending `acquire_*` caller waiting for a compatible batch.
///
/// - `C`: Worker capability filter (`ResolutionCapabilities` or `RefreshCapabilities`).
/// - `G`: Scheduling group key (`SourceGroupKey` or `ViewGroupKey`).
/// - `K`: Entity key type (`EntityRef` or `ViewEntityRef`).
struct Waiter<C, G, K> {
    caps: C,
    reply: oneshot::Sender<(G, Vec<K>)>,
}

/// Commands sent from `BoundedHorizonCoordinator` and lease backends to `CoordinatorActor`.
pub(super) enum CoordinatorCommand {
    AcquireResolution {
        caps: ResolutionCapabilities,
        reply: oneshot::Sender<(SourceGroupKey, Vec<EntityRef>)>,
    },
    AcquireRefresh {
        caps: RefreshCapabilities,
        reply: oneshot::Sender<(ViewGroupKey, Vec<ViewEntityRef>)>,
    },
    ReleaseResolutionNeutral {
        items: Vec<ReleaseItem<EntityRef, SourceGroupKey>>,
    },
    ReleaseRefreshNeutral {
        items: Vec<ReleaseItem<ViewEntityRef, ViewGroupKey>>,
    },
    SettleResolution {
        group: SourceGroupKey,
        items: Vec<ReleaseItem<EntityRef, SourceGroupKey>>,
        has_completions: bool,
        has_failures: bool,
    },
    StoreErrorResolution {
        group: SourceGroupKey,
        items: Vec<ReleaseItem<EntityRef, SourceGroupKey>>,
    },
    SettleRefresh {
        group: ViewGroupKey,
        items: Vec<ReleaseItem<ViewEntityRef, ViewGroupKey>>,
        has_completions: bool,
        has_failures: bool,
    },
    StoreErrorRefresh {
        group: ViewGroupKey,
        items: Vec<ReleaseItem<ViewEntityRef, ViewGroupKey>>,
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

/// Per-lane scheduling state (index, circuit breakers, waiters, and counters) shared
/// between source resolution and view refresh.
///
/// - `K`: Entity key type (`EntityRef` or `ViewEntityRef`).
/// - `G`: Scheduling group key (`SourceGroupKey` or `ViewGroupKey`).
/// - `C`: Worker capability filter (`ResolutionCapabilities` or `RefreshCapabilities`).
struct SchedulerLane<K, G, C> {
    kind: LaneKind,
    index: PendingIndex<K, G>,
    breakers: GroupCircuitBreaker<G>,
    waiters: Vec<Waiter<C, G, K>>,
    completed: u64,
    failed: u64,
    abandoned: u64,
}

impl<K: Clone + Ord + Hash + std::fmt::Debug, G: Clone + Ord + Hash + std::fmt::Debug, C>
    SchedulerLane<K, G, C>
{
    fn new(kind: LaneKind, index: PendingIndex<K, G>, breaker: CircuitBreakerConfig) -> Self {
        Self {
            kind,
            index,
            breakers: GroupCircuitBreaker::new(breaker),
            waiters: Vec::new(),
            completed: 0,
            failed: 0,
            abandoned: 0,
        }
    }

    fn push_waiter(&mut self, caps: C, reply: oneshot::Sender<(G, Vec<K>)>) {
        self.waiters.push(Waiter { caps, reply });
    }

    fn release_neutral(&mut self, items: Vec<ReleaseItem<K, G>>) {
        for item in items {
            self.index.release_in_flight(&item.key, item.requeue);
        }
    }

    fn settle(
        &mut self,
        group: G,
        items: Vec<ReleaseItem<K, G>>,
        has_completions: bool,
        has_failures: bool,
        now: Instant,
        metrics: &BoundedHorizonMetrics,
    ) {
        if has_failures {
            if self.breakers.record_failure(group, now) {
                metrics.record_breaker_trip(self.kind);
            }
            self.failed += 1;
            metrics.record_lease(self.kind, LeaseOutcome::Failed);
        } else if has_completions {
            self.breakers.record_success(&group);
            self.completed += 1;
            metrics.record_lease(self.kind, LeaseOutcome::Completed);
        } else {
            self.abandoned += 1;
            metrics.record_lease(self.kind, LeaseOutcome::Abandoned);
        }
        self.release_neutral(items);
    }

    fn store_error(
        &mut self,
        group: G,
        items: Vec<ReleaseItem<K, G>>,
        now: Instant,
        metrics: &BoundedHorizonMetrics,
    ) {
        self.breakers.trip_store_fallback(group, now);
        metrics.record_breaker_trip(self.kind);
        self.failed += 1;
        metrics.record_lease(self.kind, LeaseOutcome::StoreError);
        self.release_neutral(items);
    }

    fn abandon_claim(&mut self, keys: Vec<K>) {
        for key in keys {
            self.index.abandon_in_flight(&key);
        }
    }

    fn abandon_lease(&mut self, keys: Vec<K>, metrics: &BoundedHorizonMetrics) {
        self.abandoned += 1;
        metrics.record_lease(self.kind, LeaseOutcome::Abandoned);
        self.abandon_claim(keys);
    }

    fn next_wake_deadline(
        &self,
        now_inst: Instant,
        source_clock: &dyn SourceClock,
    ) -> Option<Instant> {
        if self.waiters.is_empty() {
            return None;
        }
        let mut earliest: Option<Instant> = None;
        if let Some(ts) = self
            .index
            .next_eligible_at(|g| !self.breakers.is_open(g, now_inst))
            && let Some(dur) = source_clock.duration_until(ts)
        {
            let d = now_inst + dur;
            earliest = Some(earliest.map_or(d, |prev| prev.min(d)));
        }
        if let Some(rec) = self.breakers.next_recovery(now_inst) {
            earliest = Some(earliest.map_or(rec, |prev| prev.min(rec)));
        }
        earliest
    }

    fn maybe_start_refill<E, S>(
        &mut self,
        store: &Arc<S>,
        page_size: usize,
        tx: &mpsc::UnboundedSender<RefillPageResult<K, G>>,
        metrics: &BoundedHorizonMetrics,
    ) where
        K: Send + Sync + 'static,
        E: Send + Sync + 'static,
        G: Send + 'static + for<'a> From<&'a K>,
        S: EntityStateStore<K, E> + ?Sized + 'static,
    {
        if self.index.needs_refill() {
            self.start_refill_force(store, page_size, tx, metrics);
        }
    }

    fn start_refill_force<E, S>(
        &mut self,
        store: &Arc<S>,
        page_size: usize,
        tx: &mpsc::UnboundedSender<RefillPageResult<K, G>>,
        metrics: &BoundedHorizonMetrics,
    ) where
        K: Send + Sync + 'static,
        E: Send + Sync + 'static,
        G: Send + 'static + for<'a> From<&'a K>,
        S: EntityStateStore<K, E> + ?Sized + 'static,
    {
        if self.index.begin_refill() {
            metrics.record_refill(self.kind);
            spawn_refill_page(store.clone(), None, page_size, tx.clone());
        }
    }

    fn handle_refill_page<E, S>(
        &mut self,
        result: RefillPageResult<K, G>,
        store: &Arc<S>,
        page_size: usize,
        tx: &mpsc::UnboundedSender<RefillPageResult<K, G>>,
        needs_rescan: &AtomicBool,
        rescan_notify: &Notify,
    ) where
        K: Send + Sync + 'static,
        E: Send + Sync + 'static,
        G: Send + 'static + for<'a> From<&'a K>,
        S: EntityStateStore<K, E> + ?Sized + 'static,
    {
        match result {
            RefillPageResult::Page { rows, last } => {
                let cont = self.index.merge_refill_page(rows, page_size);
                if cont && last.is_some() {
                    spawn_refill_page(store.clone(), last, page_size, tx.clone());
                } else if self.index.finish_refill() {
                    needs_rescan.store(true, AtomicOrdering::Release);
                    rescan_notify.notify_one();
                }
            }
            RefillPageResult::Error => {
                let _ = self.index.finish_refill();
            }
        }
    }

    fn dispatch_waiters(
        &mut self,
        now_src: Timestamp,
        now_inst: Instant,
        mut pop: impl FnMut(
            &mut PendingIndex<K, G>,
            &GroupCircuitBreaker<G>,
            &C,
            Timestamp,
            Instant,
        ) -> Option<(G, Vec<K>)>,
    ) {
        let mut remaining = Vec::with_capacity(self.waiters.len());
        for waiter in self.waiters.drain(..) {
            if waiter.reply.is_closed() {
                continue;
            }
            if let Some(batch) = pop(
                &mut self.index,
                &self.breakers,
                &waiter.caps,
                now_src,
                now_inst,
            ) {
                if let Err((_, keys)) = waiter.reply.send(batch) {
                    for key in keys {
                        self.index.abandon_in_flight(&key);
                    }
                }
            } else {
                remaining.push(waiter);
            }
        }
        self.waiters = remaining;
    }
}

pub(super) struct CoordinatorActor {
    deps: DemandTaskCoordinatorDeps,
    config: BoundedHorizonConfig,
    metrics: BoundedHorizonMetrics,
    sources: SchedulerLane<EntityRef, SourceGroupKey, ResolutionCapabilities>,
    views: SchedulerLane<ViewEntityRef, ViewGroupKey, RefreshCapabilities>,
    observer_rx: CoordinatorObserverReceiver,
    cmd_rx: mpsc::UnboundedReceiver<CoordinatorCommand>,
}

impl CoordinatorActor {
    pub(super) fn new(
        deps: DemandTaskCoordinatorDeps,
        config: BoundedHorizonConfig,
        metrics: BoundedHorizonMetrics,
        source_index: PendingIndex<EntityRef, SourceGroupKey>,
        view_index: PendingIndex<ViewEntityRef, ViewGroupKey>,
        observer_rx: CoordinatorObserverReceiver,
        cmd_rx: mpsc::UnboundedReceiver<CoordinatorCommand>,
    ) -> Self {
        Self {
            deps,
            config,
            metrics,
            sources: SchedulerLane::new(LaneKind::Source, source_index, config.circuit_breaker),
            views: SchedulerLane::new(LaneKind::View, view_index, config.circuit_breaker),
            observer_rx,
            cmd_rx,
        }
    }

    pub(super) async fn run(mut self) {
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
                self.sources.index.mark_overflow();
                self.sources.start_refill_force(
                    &self.deps.sources,
                    self.config.refill_page_size,
                    &src_refill_tx,
                    &self.metrics,
                );
            }
            if self
                .observer_rx
                .needs_view_rescan
                .swap(false, AtomicOrdering::AcqRel)
            {
                self.views.index.mark_overflow();
                self.views.start_refill_force(
                    &self.deps.views,
                    self.config.refill_page_size,
                    &view_refill_tx,
                    &self.metrics,
                );
            }
            self.dispatch_waiters();
            self.sources.maybe_start_refill(
                &self.deps.sources,
                self.config.refill_page_size,
                &src_refill_tx,
                &self.metrics,
            );
            self.views.maybe_start_refill(
                &self.deps.views,
                self.config.refill_page_size,
                &view_refill_tx,
                &self.metrics,
            );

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
                        self.sources.index.mark_overflow();
                        self.sources.start_refill_force(
                            &self.deps.sources,
                            self.config.refill_page_size,
                            &src_refill_tx,
                            &self.metrics,
                        );
                    }
                    if self.observer_rx.needs_view_rescan.swap(false, AtomicOrdering::AcqRel) {
                        self.views.index.mark_overflow();
                        self.views.start_refill_force(
                            &self.deps.views,
                            self.config.refill_page_size,
                            &view_refill_tx,
                            &self.metrics,
                        );
                    }
                }

                Some(page) = src_refill_rx.recv() => {
                    self.sources.handle_refill_page(
                        page,
                        &self.deps.sources,
                        self.config.refill_page_size,
                        &src_refill_tx,
                        &self.observer_rx.needs_source_rescan,
                        &self.observer_rx.rescan_notify,
                    );
                }

                Some(page) = view_refill_rx.recv() => {
                    self.views.handle_refill_page(
                        page,
                        &self.deps.views,
                        self.config.refill_page_size,
                        &view_refill_tx,
                        &self.observer_rx.needs_view_rescan,
                        &self.observer_rx.rescan_notify,
                    );
                }

                _ = async {
                    match &mut reconcile_interval {
                        Some(ticker) => ticker.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.sources.index.mark_overflow();
                    self.views.index.mark_overflow();
                    self.sources.start_refill_force(
                        &self.deps.sources,
                        self.config.refill_page_size,
                        &src_refill_tx,
                        &self.metrics,
                    );
                    self.views.start_refill_force(
                        &self.deps.views,
                        self.config.refill_page_size,
                        &view_refill_tx,
                        &self.metrics,
                    );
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
                self.sources.push_waiter(caps, reply);
            }
            CoordinatorCommand::AcquireRefresh { caps, reply } => {
                self.views.push_waiter(caps, reply);
            }
            CoordinatorCommand::ReleaseResolutionNeutral { items } => {
                self.sources.release_neutral(items);
            }
            CoordinatorCommand::ReleaseRefreshNeutral { items } => {
                self.views.release_neutral(items);
            }
            CoordinatorCommand::SettleResolution {
                group,
                items,
                has_completions,
                has_failures,
            } => {
                self.sources.settle(
                    group,
                    items,
                    has_completions,
                    has_failures,
                    Instant::now(),
                    &self.metrics,
                );
            }
            CoordinatorCommand::StoreErrorResolution { group, items } => {
                self.sources
                    .store_error(group, items, Instant::now(), &self.metrics);
            }
            CoordinatorCommand::SettleRefresh {
                group,
                items,
                has_completions,
                has_failures,
            } => {
                self.views.settle(
                    group,
                    items,
                    has_completions,
                    has_failures,
                    Instant::now(),
                    &self.metrics,
                );
            }
            CoordinatorCommand::StoreErrorRefresh { group, items } => {
                self.views
                    .store_error(group, items, Instant::now(), &self.metrics);
            }
            CoordinatorCommand::AbandonResolutionClaim { keys } => {
                self.sources.abandon_claim(keys);
            }
            CoordinatorCommand::AbandonRefreshClaim { keys } => {
                self.views.abandon_claim(keys);
            }
            CoordinatorCommand::AbandonResolutionLease { keys } => {
                self.sources.abandon_lease(keys, &self.metrics);
            }
            CoordinatorCommand::AbandonRefreshLease { keys } => {
                self.views.abandon_lease(keys, &self.metrics);
            }
            CoordinatorCommand::ClockAdvanced => {}
            CoordinatorCommand::Stats { reply } => {
                let _ = reply.send(DemandTaskCoordinatorStats {
                    in_flight_resolutions: self.sources.index.in_flight_len(),
                    in_flight_refreshes: self.views.index.in_flight_len(),
                    completed_resolutions: self.sources.completed,
                    failed_resolutions: self.sources.failed,
                    abandoned_resolutions: self.sources.abandoned,
                    completed_refreshes: self.views.completed,
                    failed_refreshes: self.views.failed,
                    abandoned_refreshes: self.views.abandoned,
                });
            }
            CoordinatorCommand::IndexStats { reply } => {
                let _ = reply.send(BoundedHorizonIndexStats {
                    ready_sources: self.sources.index.ready_len(),
                    in_flight_sources: self.sources.index.in_flight_len(),
                    source_has_overflow: self.sources.index.has_overflow(),
                    ready_views: self.views.index.ready_len(),
                    in_flight_views: self.views.index.in_flight_len(),
                    view_has_overflow: self.views.index.has_overflow(),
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
                    let group = SourceGroupKey::from(&u.entity);
                    let rel_deltas: Vec<(Arc<str>, bool)> = u
                        .relationships
                        .into_iter()
                        .map(|r| (r.relationship_id, r.pending.is_some()))
                        .collect();
                    self.sources.index.apply_update(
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
                    let group = ViewGroupKey::from(&u.entity);
                    self.views
                        .index
                        .apply_update(u.entity, group, u.revision, u.pending, &[]);
                }
            }
        }
    }

    fn dispatch_waiters(&mut self) {
        let now_src = self.deps.source_clock.now();
        let now_inst = Instant::now();
        let catalog = self.deps.catalog.current();

        self.sources.dispatch_waiters(
            now_src,
            now_inst,
            |index, breakers, caps, now_src, now_inst| {
                let allowed_types: Option<HashSet<Arc<str>>> =
                    caps.relationship_ids.as_ref().map(|rel_ids| {
                        rel_ids
                            .iter()
                            .filter_map(|id| {
                                catalog.relationship(id).map(|r| r.related_type.clone())
                            })
                            .collect()
                    });
                index.pop_compatible_batch(
                    now_src,
                    caps.max_batch_size,
                    |group| {
                        !breakers.is_open(group, now_inst)
                            && caps
                                .project_ids
                                .as_ref()
                                .is_none_or(|p| p.contains(&group.project_id))
                            && allowed_types
                                .as_ref()
                                .is_none_or(|t| t.contains(&group.entity_type))
                    },
                    |tags| match (&caps.relationship_ids, tags) {
                        (Some(allowed), Some(known)) => known.iter().any(|r| allowed.contains(r)),
                        _ => true,
                    },
                )
            },
        );

        self.views.dispatch_waiters(
            now_src,
            now_inst,
            |index, breakers, caps, now_src, now_inst| {
                index.pop_compatible_batch(
                    now_src,
                    caps.max_batch_size,
                    |group| {
                        !breakers.is_open(group, now_inst)
                            && caps
                                .project_ids
                                .as_ref()
                                .is_none_or(|p| p.contains(&group.project_id))
                            && caps
                                .view_ids
                                .as_ref()
                                .is_none_or(|v| v.contains(&group.view_id))
                    },
                    |_| true,
                )
            },
        );
    }

    fn next_wake_deadline(&self) -> Option<Instant> {
        let now_inst = Instant::now();
        let src = self
            .sources
            .next_wake_deadline(now_inst, self.deps.source_clock.as_ref());
        let view = self
            .views
            .next_wake_deadline(now_inst, self.deps.source_clock.as_ref());
        match (src, view) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}
