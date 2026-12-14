//! Bounded-horizon in-memory `PendingIndex` with per-group secondary indexing.

use crate::{entities::PendingSchedule, model::Timestamp, store::StoreRevision};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt::Debug,
    hash::Hash,
    sync::Arc,
};

/// Total ordering key for pending entities: earliest `eligible_at`, then `pending_since`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SortKey {
    pub eligible_at: Timestamp,
    pub pending_since: Timestamp,
}

impl From<PendingSchedule> for SortKey {
    fn from(value: PendingSchedule) -> Self {
        Self {
            eligible_at: value.eligible_at,
            pending_since: value.pending_since,
        }
    }
}

/// Re-queue payload when releasing an `InFlight` slot back to `Ready`.
pub type RequeueEntry<G> = (G, SortKey, Option<Vec<Arc<str>>>);

#[derive(Clone, Debug)]
struct ReadyEntry<G> {
    sort_key: SortKey,
    group: G,
    known_tags: Option<Vec<Arc<str>>>,
    last_revision: Option<StoreRevision>,
}

#[derive(Clone, Debug)]
enum SlotState<G> {
    Ready(ReadyEntry<G>),
    InFlight {
        sort_key: SortKey,
        group: G,
        known_tags: Option<Vec<Arc<str>>>,
        dirty_schedule: Option<Option<SortKey>>,
        last_revision: Option<StoreRevision>,
    },
}

/// Bounded-horizon discovery index separating `Ready` and `InFlight` slots,
/// with a per-group secondary index for `O(batch_size * log N)` capability dispatch.
pub struct PendingIndex<K, G> {
    max_ready: usize,
    low_watermark: usize,
    slots: HashMap<K, SlotState<G>>,
    ready_global: BTreeSet<(SortKey, K)>,
    ready_by_group: HashMap<G, BTreeSet<(SortKey, K)>>,
    group_heads: BTreeSet<(SortKey, G)>,
    has_overflow: bool,
    refill_in_flight: bool,
    mutated_during_refill: HashSet<K>,
    refill_overflowed: bool,
}

impl<K, G> PendingIndex<K, G>
where
    K: Clone + Ord + Hash + Debug,
    G: Clone + Ord + Hash + Debug,
{
    pub fn new(max_ready: usize, low_watermark: usize) -> Self {
        let max_ready = max_ready.max(1);
        let low_watermark = low_watermark.min(max_ready);
        Self {
            max_ready,
            low_watermark,
            slots: HashMap::with_capacity(max_ready.min(1024)),
            ready_global: BTreeSet::new(),
            ready_by_group: HashMap::new(),
            group_heads: BTreeSet::new(),
            has_overflow: false,
            refill_in_flight: false,
            mutated_during_refill: HashSet::new(),
            refill_overflowed: false,
        }
    }

    pub fn max_ready(&self) -> usize {
        self.max_ready
    }

    pub fn ready_len(&self) -> usize {
        self.ready_global.len()
    }

    pub fn in_flight_len(&self) -> usize {
        self.slots.len().saturating_sub(self.ready_global.len())
    }

    pub fn has_overflow(&self) -> bool {
        self.has_overflow
    }

    pub fn refill_in_flight(&self) -> bool {
        self.refill_in_flight
    }

    pub fn needs_refill(&self) -> bool {
        !self.refill_in_flight && self.has_overflow && self.ready_global.len() <= self.low_watermark
    }

    pub fn mark_overflow(&mut self) {
        self.has_overflow = true;
    }

    /// Apply a live `DemandObserver` update for `key`, ignoring stale revisions.
    /// `rel_deltas` are `(relationship_id, is_pending)` changes for `key` (not necessarily exhaustive).
    pub fn apply_update(
        &mut self,
        key: K,
        group: G,
        revision: StoreRevision,
        schedule: Option<PendingSchedule>,
        rel_deltas: &[(Arc<str>, bool)],
    ) {
        self.record_refill_mutation(&key);

        match self.slots.get_mut(&key) {
            Some(SlotState::InFlight {
                known_tags: in_flight_tags,
                dirty_schedule,
                last_revision,
                ..
            }) => {
                if last_revision.as_ref().is_some_and(|prev| &revision <= prev) {
                    return;
                }
                *last_revision = Some(revision);
                *dirty_schedule = Some(schedule.map(SortKey::from));
                apply_rel_deltas(in_flight_tags, rel_deltas);
            }
            Some(SlotState::Ready(entry)) => {
                if entry
                    .last_revision
                    .as_ref()
                    .is_some_and(|prev| &revision <= prev)
                {
                    return;
                }
                let mut prev_tags = self.remove_ready(&key).and_then(|e| e.known_tags);
                if let Some(sched) = schedule {
                    apply_rel_deltas(&mut prev_tags, rel_deltas);
                    self.insert_ready_bounded(
                        key,
                        group,
                        SortKey::from(sched),
                        prev_tags,
                        Some(revision),
                    );
                }
            }
            None => {
                if let Some(sched) = schedule {
                    self.insert_ready_bounded(
                        key,
                        group,
                        SortKey::from(sched),
                        None,
                        Some(revision),
                    );
                }
            }
        }
    }

    /// Begin a transient head-to-fill refill pass. Returns `false` if one is already active
    /// (and marks `refill_overflowed = true` so a follow-up rescan runs once the active pass ends).
    pub fn begin_refill(&mut self) -> bool {
        if self.refill_in_flight {
            self.refill_overflowed = true;
            return false;
        }
        self.refill_in_flight = true;
        self.mutated_during_refill.clear();
        self.refill_overflowed = false;
        true
    }

    /// Merge one sorted page from `scan_pending` into `Ready`.
    /// Returns `true` if the refill pass should continue fetching the next page.
    pub fn merge_refill_page(&mut self, rows: Vec<(K, G, SortKey)>, page_size: usize) -> bool {
        let row_count = rows.len();
        let mut hit_horizon = false;

        for (key, group, sk) in rows {
            if self.slots.contains_key(&key) || self.mutated_during_refill.contains(&key) {
                continue;
            }
            if self.ready_global.len() < self.max_ready {
                self.insert_ready_raw(key, group, sk, None, None);
            } else if let Some((max_sk, _)) = self.ready_global.last().cloned()
                && sk < max_sk
            {
                self.evict_newest_ready();
                self.insert_ready_raw(key, group, sk, None, None);
                self.has_overflow = true;
            } else {
                self.has_overflow = true;
                hit_horizon = true;
                break;
            }
        }

        if hit_horizon || self.ready_global.len() >= self.max_ready {
            if row_count == page_size || hit_horizon {
                self.has_overflow = true;
            }
            return false;
        }

        if row_count < page_size {
            if !self.refill_overflowed {
                self.has_overflow = false;
            }
            return false;
        }

        !self.refill_overflowed
    }

    /// Complete the active refill pass. Returns `true` if `mutated_during_refill` overflowed
    /// and a follow-up rescan is recommended.
    pub fn finish_refill(&mut self) -> bool {
        self.refill_in_flight = false;
        self.mutated_during_refill.clear();
        std::mem::take(&mut self.refill_overflowed)
    }

    /// Pop up to `max_batch_size` eligible `Ready` keys from the earliest matching group,
    /// transitioning them to `InFlight`.
    pub fn pop_compatible_batch(
        &mut self,
        now: Timestamp,
        max_batch_size: usize,
        group_allowed: impl FnMut(&G) -> bool,
        tags_allowed: impl FnMut(Option<&[Arc<str>]>) -> bool,
    ) -> Option<(G, Vec<K>)> {
        let (group, chosen_keys) =
            self.select_compatible_batch(now, max_batch_size, group_allowed, tags_allowed)?;
        self.transition_to_in_flight(&chosen_keys);
        Some((group, chosen_keys))
    }

    fn select_compatible_batch(
        &self,
        now: Timestamp,
        max_batch_size: usize,
        mut group_allowed: impl FnMut(&G) -> bool,
        mut tags_allowed: impl FnMut(Option<&[Arc<str>]>) -> bool,
    ) -> Option<(G, Vec<K>)> {
        if max_batch_size == 0 || self.group_heads.is_empty() {
            return None;
        }

        let mut chosen_keys: Vec<K> = Vec::new();
        for (head_sk, group) in &self.group_heads {
            if head_sk.eligible_at > now {
                break;
            }
            if !group_allowed(group) {
                continue;
            }
            let Some(group_set) = self.ready_by_group.get(group) else {
                continue;
            };
            for (sk, key) in group_set {
                if sk.eligible_at > now {
                    break;
                }
                let tags = match self.slots.get(key) {
                    Some(SlotState::Ready(entry)) => entry.known_tags.as_deref(),
                    _ => None,
                };
                if tags_allowed(tags) {
                    chosen_keys.push(key.clone());
                    if chosen_keys.len() >= max_batch_size {
                        break;
                    }
                }
            }
            if !chosen_keys.is_empty() {
                return Some((group.clone(), chosen_keys));
            }
        }
        None
    }

    fn transition_to_in_flight(&mut self, keys: &[K]) {
        for key in keys {
            let entry = self
                .remove_ready(key)
                .expect("chosen key must be present in Ready");
            self.slots.insert(
                key.clone(),
                SlotState::InFlight {
                    sort_key: entry.sort_key,
                    group: entry.group,
                    known_tags: entry.known_tags,
                    dirty_schedule: None,
                    last_revision: entry.last_revision,
                },
            );
        }
    }

    /// Earliest `eligible_at` among `Ready` groups satisfying `group_allowed`.
    pub fn next_eligible_at(&self, mut group_allowed: impl FnMut(&G) -> bool) -> Option<Timestamp> {
        for (sk, group) in &self.group_heads {
            if group_allowed(group) {
                return Some(sk.eligible_at);
            }
        }
        None
    }

    /// Return an `InFlight` key back to `Ready` at its previously captured `SortKey`
    /// (used on guard cancellation or lease abandonment), respecting any
    /// concurrent `dirty_schedule` observed while `InFlight`.
    pub fn abandon_in_flight(&mut self, key: &K) {
        self.record_refill_mutation(key);
        let prev = match self.slots.get(key) {
            Some(SlotState::InFlight { .. }) => self.slots.remove(key),
            _ => return,
        };
        if let Some(SlotState::InFlight {
            sort_key,
            group,
            known_tags,
            dirty_schedule,
            last_revision,
        }) = prev
        {
            match dirty_schedule {
                Some(None) => {}
                Some(Some(new_sk)) => {
                    self.insert_ready_bounded(
                        key.clone(),
                        group,
                        new_sk,
                        known_tags,
                        last_revision,
                    );
                }
                None => {
                    self.insert_ready_bounded(
                        key.clone(),
                        group,
                        sort_key,
                        known_tags,
                        last_revision,
                    );
                }
            }
        }
    }

    /// Return an `InFlight` key back to `Ready` (or drop it if `requeue` is `None`),
    /// reconciling with any concurrent `dirty_schedule` observed while `InFlight`.
    pub fn release_in_flight(&mut self, key: &K, requeue: Option<RequeueEntry<G>>) {
        self.record_refill_mutation(key);
        let prev = match self.slots.get(key) {
            Some(SlotState::InFlight { .. }) => self.slots.remove(key),
            _ => return,
        };
        let (prev_group, prev_tags, dirty_schedule, last_revision) = match prev {
            Some(SlotState::InFlight {
                group,
                known_tags,
                dirty_schedule,
                last_revision,
                ..
            }) => (group, known_tags, dirty_schedule, last_revision),
            _ => return,
        };
        match requeue {
            Some((group, sk, tags)) => match dirty_schedule {
                Some(None) => {}
                Some(Some(dirty_sk)) => {
                    self.insert_ready_bounded(
                        key.clone(),
                        group,
                        dirty_sk,
                        tags.or(prev_tags),
                        last_revision,
                    );
                }
                None => {
                    self.insert_ready_bounded(
                        key.clone(),
                        group,
                        sk,
                        tags.or(prev_tags),
                        last_revision,
                    );
                }
            },
            None => {
                if let Some(Some(dirty_sk)) = dirty_schedule {
                    self.insert_ready_bounded(
                        key.clone(),
                        prev_group,
                        dirty_sk,
                        None,
                        last_revision,
                    );
                }
            }
        }
    }

    fn record_refill_mutation(&mut self, key: &K) {
        if self.refill_in_flight {
            if self.mutated_during_refill.len() < self.max_ready {
                self.mutated_during_refill.insert(key.clone());
            } else {
                self.refill_overflowed = true;
            }
        }
    }

    fn insert_ready_bounded(
        &mut self,
        key: K,
        group: G,
        sk: SortKey,
        known_tags: Option<Vec<Arc<str>>>,
        last_revision: Option<StoreRevision>,
    ) {
        if self.ready_global.len() < self.max_ready {
            self.insert_ready_raw(key, group, sk, known_tags, last_revision);
        } else if let Some((max_sk, _)) = self.ready_global.last().cloned()
            && sk < max_sk
        {
            self.evict_newest_ready();
            self.insert_ready_raw(key, group, sk, known_tags, last_revision);
            self.has_overflow = true;
        } else {
            self.has_overflow = true;
        }
    }

    fn evict_newest_ready(&mut self) {
        if let Some((_, evicted_key)) = self.ready_global.last().cloned() {
            let _ = self.remove_ready(&evicted_key);
        }
    }

    fn insert_ready_raw(
        &mut self,
        key: K,
        group: G,
        sk: SortKey,
        known_tags: Option<Vec<Arc<str>>>,
        last_revision: Option<StoreRevision>,
    ) {
        self.ready_global.insert((sk, key.clone()));
        let group_set = self.ready_by_group.entry(group.clone()).or_default();
        let prev_head = group_set.first().map(|(s, _)| *s);
        group_set.insert((sk, key.clone()));
        let new_head = group_set.first().map(|(s, _)| *s);
        if prev_head != new_head {
            if let Some(old_sk) = prev_head {
                self.group_heads.remove(&(old_sk, group.clone()));
            }
            if let Some(new_sk) = new_head {
                self.group_heads.insert((new_sk, group.clone()));
            }
        }
        self.slots.insert(
            key,
            SlotState::Ready(ReadyEntry {
                sort_key: sk,
                group,
                known_tags,
                last_revision,
            }),
        );
    }

    fn remove_ready(&mut self, key: &K) -> Option<ReadyEntry<G>> {
        let entry = match self.slots.remove(key) {
            Some(SlotState::Ready(entry)) => entry,
            Some(other) => {
                self.slots.insert(key.clone(), other);
                return None;
            }
            None => return None,
        };
        self.ready_global.remove(&(entry.sort_key, key.clone()));
        if let Some(group_set) = self.ready_by_group.get_mut(&entry.group) {
            let prev_head = group_set.first().map(|(s, _)| *s);
            group_set.remove(&(entry.sort_key, key.clone()));
            let new_head = group_set.first().map(|(s, _)| *s);
            if prev_head != new_head {
                if let Some(old_sk) = prev_head {
                    self.group_heads.remove(&(old_sk, entry.group.clone()));
                }
                if let Some(new_sk) = new_head {
                    self.group_heads.insert((new_sk, entry.group.clone()));
                }
            }
            if group_set.is_empty() {
                self.ready_by_group.remove(&entry.group);
            }
        }
        Some(entry)
    }
}

fn apply_rel_deltas(known_tags: &mut Option<Vec<Arc<str>>>, deltas: &[(Arc<str>, bool)]) {
    let Some(tags) = known_tags else {
        return;
    };
    for (rel_id, is_pending) in deltas {
        if *is_pending {
            if !tags.iter().any(|t| t == rel_id) {
                tags.push(rel_id.clone());
            }
        } else {
            tags.retain(|t| t != rel_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignores_stale_revisions_in_ready_and_in_flight() {
        let mut index = PendingIndex::<u64, u64>::new(16, 4);
        let rev1 = StoreRevision::new(1u64.to_be_bytes());
        let rev2 = StoreRevision::new(2u64.to_be_bytes());

        // Ready: rev2 arrives first, then stale rev1 (pending: None) arrives -> ignored.
        index.apply_update(
            10,
            1,
            rev2.clone(),
            Some(PendingSchedule {
                eligible_at: 50,
                pending_since: 50,
            }),
            &[],
        );
        index.apply_update(10, 1, rev1.clone(), None, &[]);
        let popped = index.pop_compatible_batch(100, 8, |_| true, |_| true);
        assert_eq!(popped, Some((1, vec![10])));

        // InFlight: rev3 arrives, then stale rev1 (pending: None) arrives -> ignored.
        let rev3 = StoreRevision::new(3u64.to_be_bytes());
        index.apply_update(
            10,
            1,
            rev3,
            Some(PendingSchedule {
                eligible_at: 60,
                pending_since: 60,
            }),
            &[],
        );
        index.apply_update(10, 1, rev1, None, &[]);
        index.release_in_flight(&10, None);
        let requeued = index.pop_compatible_batch(100, 8, |_| true, |_| true);
        assert_eq!(requeued, Some((1, vec![10])));
    }
}
