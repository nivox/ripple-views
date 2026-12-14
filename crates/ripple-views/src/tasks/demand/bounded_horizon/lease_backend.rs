//! Lease backends and RAII claim guards for `BoundedHorizonCoordinator`.

use super::{
    SourceGroupKey, ViewGroupKey,
    actor::{CoordinatorCommand, ReleaseItem},
    pending_index::SortKey,
};
use crate::{
    entities::{
        RecordFailureOutcome, RefreshError, ResolutionSettleOutcome, ResolutionTargetPage,
        ResolveError, ViewRefreshSettleOutcome,
    },
    model::{EntityRef, Timestamp, ViewEntityRef},
    tasks::{
        demand::lease::{
            EntityLeaseDriver, RefreshLeaseBackend, RefreshWorkItem, ResolutionLeaseBackend,
            ResolutionWorkItem,
        },
        retry::LeaseFailure,
    },
};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::mpsc;

pub(super) struct SourceItemMeta {
    pub(super) original_sk: SortKey,
    pub(super) next_other_sk: Option<SortKey>,
    pub(super) known_relationships: Vec<Arc<str>>,
}

impl SourceItemMeta {
    fn effective_sort_key(&self, primary: SortKey) -> SortKey {
        match self.next_other_sk {
            Some(other) if other < primary => other,
            _ => primary,
        }
    }
}

pub(super) struct BoundedHorizonResolutionBackend {
    pub(super) driver: EntityLeaseDriver,
    pub(super) relationship_id: Arc<str>,
    pub(super) group: SourceGroupKey,
    pub(super) item_meta: HashMap<EntityRef, SourceItemMeta>,
    pub(super) cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
}

impl BoundedHorizonResolutionBackend {
    fn fallback_requeue_items(
        &self,
        items: &[ResolutionWorkItem],
    ) -> Vec<ReleaseItem<EntityRef, SourceGroupKey>> {
        items
            .iter()
            .map(|item| {
                let meta = &self.item_meta[&item.entity];
                let effective = meta.effective_sort_key(meta.original_sk);
                ReleaseItem {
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
                            let effective = meta.effective_sort_key(sk);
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
                            meta.effective_sort_key(meta.original_sk),
                            Some(meta.known_relationships.clone()),
                        )),
                    };
                    release_items.push(ReleaseItem {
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
                            let effective = meta.effective_sort_key(sk);
                            Some((
                                self.group.clone(),
                                effective,
                                Some(meta.known_relationships.clone()),
                            ))
                        }
                        Some(_) => None,
                        None => Some((
                            self.group.clone(),
                            meta.effective_sort_key(meta.original_sk),
                            Some(meta.known_relationships.clone()),
                        )),
                    };
                    release_items.push(ReleaseItem {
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

pub(super) struct BoundedHorizonRefreshBackend {
    pub(super) driver: EntityLeaseDriver,
    pub(super) group: ViewGroupKey,
    pub(super) original_schedules: HashMap<ViewEntityRef, SortKey>,
    pub(super) cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
}

impl BoundedHorizonRefreshBackend {
    fn fallback_requeue_items(
        &self,
        items: &[RefreshWorkItem],
    ) -> Vec<ReleaseItem<ViewEntityRef, ViewGroupKey>> {
        items
            .iter()
            .map(|item| ReleaseItem {
                key: item.entity.clone(),
                requeue: Some((
                    self.group.clone(),
                    self.original_schedules[&item.entity],
                    None,
                )),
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
                            None,
                        )),
                        Some(_) => None,
                        None => Some((
                            self.group.clone(),
                            self.original_schedules[&item.entity],
                            None,
                        )),
                    };
                    release_items.push(ReleaseItem {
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
                            None,
                        )),
                        Some(_) => None,
                        None => Some((
                            self.group.clone(),
                            self.original_schedules[&item.entity],
                            None,
                        )),
                    };
                    release_items.push(ReleaseItem {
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

/// RAII guard that abandons claimed `InFlight` keys if hydration fails or is cancelled
/// before a lease is constructed.
///
/// - `K`: Entity key type held `InFlight` (`EntityRef` or `ViewEntityRef`).
pub(super) struct ClaimGuard<K> {
    keys: Vec<K>,
    cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
    make_abandon: fn(Vec<K>) -> CoordinatorCommand,
    armed: bool,
}

impl<K> ClaimGuard<K> {
    pub(super) fn new(
        keys: Vec<K>,
        cmd_tx: mpsc::UnboundedSender<CoordinatorCommand>,
        make_abandon: fn(Vec<K>) -> CoordinatorCommand,
    ) -> Self {
        Self {
            keys,
            cmd_tx,
            make_abandon,
            armed: true,
        }
    }

    pub(super) fn disarm(mut self) {
        self.armed = false;
    }
}

impl<K> Drop for ClaimGuard<K> {
    fn drop(&mut self) {
        if self.armed {
            let keys = std::mem::take(&mut self.keys);
            let _ = self.cmd_tx.send((self.make_abandon)(keys));
        }
    }
}
