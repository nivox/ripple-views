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
            EntityLeaseDriver, RefreshBatchSettleOutcome, RefreshLeaseBackend, RefreshWorkItem,
            ResolutionBatchSettleOutcome, ResolutionLeaseBackend, ResolutionWorkItem,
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
    fn release_item_for_resolution(
        &self,
        item: &ResolutionWorkItem,
        settled: &std::collections::BTreeMap<EntityRef, ResolutionSettleOutcome>,
        failed: &std::collections::BTreeMap<EntityRef, RecordFailureOutcome>,
    ) -> ReleaseItem<EntityRef, SourceGroupKey> {
        let meta = &self.item_meta[&item.entity];
        let requeue = if let Some(outcome) = settled.get(&item.entity) {
            match outcome {
                ResolutionSettleOutcome::PartiallyCovered {
                    remaining_pending_since,
                } => {
                    let sk = SortKey {
                        eligible_at: *remaining_pending_since,
                        pending_since: *remaining_pending_since,
                    };
                    Some((
                        self.group.clone(),
                        meta.effective_sort_key(sk),
                        Some(meta.known_relationships.clone()),
                    ))
                }
                _ => meta.next_other_sk.map(|sk| {
                    let remaining: Vec<Arc<str>> = meta
                        .known_relationships
                        .iter()
                        .filter(|r| *r != &self.relationship_id)
                        .cloned()
                        .collect();
                    (self.group.clone(), sk, Some(remaining))
                }),
            }
        } else if let Some(outcome) = failed.get(&item.entity) {
            match outcome {
                RecordFailureOutcome::Recorded { retry_after, .. } => {
                    let sk = SortKey {
                        eligible_at: meta.original_sk.pending_since.max(*retry_after),
                        pending_since: meta.original_sk.pending_since,
                    };
                    Some((
                        self.group.clone(),
                        meta.effective_sort_key(sk),
                        Some(meta.known_relationships.clone()),
                    ))
                }
                _ => None,
            }
        } else {
            Some((
                self.group.clone(),
                meta.effective_sort_key(meta.original_sk),
                Some(meta.known_relationships.clone()),
            ))
        };
        ReleaseItem {
            key: item.entity.clone(),
            requeue,
        }
    }
}

#[async_trait]
impl ResolutionLeaseBackend for BoundedHorizonResolutionBackend {
    async fn apply_targets(&self, pages: &[ResolutionTargetPage]) -> Result<(), ResolveError> {
        self.driver.apply_resolution_targets(pages).await
    }

    async fn settle(
        self: Box<Self>,
        items: &[ResolutionWorkItem],
        covered_through_by_entity: &[(EntityRef, Timestamp)],
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<ResolutionBatchSettleOutcome, ResolveError> {
        let settled = if !covered_through_by_entity.is_empty() {
            match self
                .driver
                .complete_resolutions(&self.relationship_id, items, covered_through_by_entity)
                .await
            {
                Ok(s) => s.by_entity,
                Err(err) => {
                    let release_items = self.fallback_requeue_items(items);
                    let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorResolution {
                        group: self.group,
                        items: release_items,
                    });
                    return Err(err);
                }
            }
        } else {
            std::collections::BTreeMap::new()
        };

        let failed = if !failures.is_empty() {
            match self
                .driver
                .fail_resolutions(&self.relationship_id, items, failures)
                .await
            {
                Ok(f) => f.by_entity,
                Err(err) => {
                    let release_items = self.fallback_requeue_items(items);
                    let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorResolution {
                        group: self.group,
                        items: release_items,
                    });
                    return Err(err);
                }
            }
        } else {
            std::collections::BTreeMap::new()
        };

        let release_items = items
            .iter()
            .map(|item| self.release_item_for_resolution(item, &settled, &failed))
            .collect();

        let has_completions = !settled.is_empty();
        let has_failures = !failed.is_empty();
        let _ = self.cmd_tx.send(CoordinatorCommand::SettleResolution {
            group: self.group,
            items: release_items,
            has_completions,
            has_failures,
        });

        let completions = items
            .iter()
            .filter_map(|item| {
                settled
                    .get(&item.entity)
                    .copied()
                    .map(|o| (item.entity.clone(), o))
            })
            .collect();
        let failure_outcomes = items
            .iter()
            .filter_map(|item| {
                failed
                    .get(&item.entity)
                    .copied()
                    .map(|o| (item.entity.clone(), o))
            })
            .collect();

        Ok(ResolutionBatchSettleOutcome {
            completions,
            failures: failure_outcomes,
        })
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
    fn release_item_for_refresh(
        &self,
        item: &RefreshWorkItem,
        settled: &std::collections::BTreeMap<ViewEntityRef, ViewRefreshSettleOutcome>,
        failed: &std::collections::BTreeMap<ViewEntityRef, RecordFailureOutcome>,
    ) -> ReleaseItem<ViewEntityRef, ViewGroupKey> {
        let requeue = if let Some(outcome) = settled.get(&item.entity) {
            match outcome {
                ViewRefreshSettleOutcome::PartiallyCovered {
                    eligible_at,
                    remaining_pending_since,
                } => Some((
                    self.group.clone(),
                    SortKey {
                        eligible_at: *eligible_at,
                        pending_since: *remaining_pending_since,
                    },
                    None,
                )),
                _ => None,
            }
        } else if let Some(outcome) = failed.get(&item.entity) {
            match outcome {
                RecordFailureOutcome::Recorded { retry_after, .. } => Some((
                    self.group.clone(),
                    SortKey {
                        eligible_at: item.demand.eligible_at.max(*retry_after),
                        pending_since: item.demand.bounds.earliest,
                    },
                    None,
                )),
                _ => None,
            }
        } else {
            Some((
                self.group.clone(),
                self.original_schedules[&item.entity],
                None,
            ))
        };
        ReleaseItem {
            key: item.entity.clone(),
            requeue,
        }
    }
}

#[async_trait]
impl RefreshLeaseBackend for BoundedHorizonRefreshBackend {
    async fn settle(
        self: Box<Self>,
        items: &[RefreshWorkItem],
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<RefreshBatchSettleOutcome, RefreshError> {
        let settled = if !covered_through_by_entity.is_empty() {
            match self
                .driver
                .complete_refreshes(items, covered_through_by_entity)
                .await
            {
                Ok(s) => s.by_entity,
                Err(err) => {
                    let release_items = self.fallback_requeue_items(items);
                    let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorRefresh {
                        group: self.group,
                        items: release_items,
                    });
                    return Err(err);
                }
            }
        } else {
            std::collections::BTreeMap::new()
        };

        let failed = if !failures.is_empty() {
            match self.driver.fail_refreshes(items, failures).await {
                Ok(f) => f.by_entity,
                Err(err) => {
                    let release_items = self.fallback_requeue_items(items);
                    let _ = self.cmd_tx.send(CoordinatorCommand::StoreErrorRefresh {
                        group: self.group,
                        items: release_items,
                    });
                    return Err(err);
                }
            }
        } else {
            std::collections::BTreeMap::new()
        };

        let release_items = items
            .iter()
            .map(|item| self.release_item_for_refresh(item, &settled, &failed))
            .collect();

        let has_completions = !settled.is_empty();
        let has_failures = !failed.is_empty();
        let _ = self.cmd_tx.send(CoordinatorCommand::SettleRefresh {
            group: self.group,
            items: release_items,
            has_completions,
            has_failures,
        });

        let completions = items
            .iter()
            .filter_map(|item| {
                settled
                    .get(&item.entity)
                    .copied()
                    .map(|o| (item.entity.clone(), o))
            })
            .collect();
        let failure_outcomes = items
            .iter()
            .filter_map(|item| {
                failed
                    .get(&item.entity)
                    .copied()
                    .map(|o| (item.entity.clone(), o))
            })
            .collect();

        Ok(RefreshBatchSettleOutcome {
            completions,
            failures: failure_outcomes,
        })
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
