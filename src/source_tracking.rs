//! Volatile source-change observation. Entries exist only while a source is
//! watched by preparation or covered by an accepted mutation operation.
use crate::EntityRef;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::Notify;

#[derive(Default)]
struct Source {
    epoch: u64,
    pending: usize,
    watches: usize,
}

#[derive(Default)]
pub(crate) struct Sources {
    entries: BTreeMap<EntityRef, Source>,
}

#[derive(Default)]
pub(crate) struct SourceTracker {
    state: Mutex<Sources>,
    pub(crate) changed: Notify,
}

impl SourceTracker {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Sources> {
        self.state.lock().expect("source tracker lock poisoned")
    }

    pub(crate) fn begin(
        self: &Arc<Self>,
        entities: impl IntoIterator<Item = EntityRef>,
    ) -> MutationScope {
        let entities: BTreeSet<_> = entities.into_iter().collect();
        let mut state = self.lock();
        let mut watched = false;
        for entity in &entities {
            let source = state.entries.entry(entity.clone()).or_default();
            source.pending += 1;
            watched |= source.watches != 0;
        }
        drop(state);
        if watched {
            self.changed.notify_one();
        }
        MutationScope {
            tracker: self.clone(),
            entities,
        }
    }

    pub(crate) fn watch(self: &Arc<Self>, entity: &EntityRef) -> SourceWatch {
        let mut state = self.lock();
        let source = state.entries.entry(entity.clone()).or_default();
        source.watches += 1;
        SourceWatch(Arc::new(Watch {
            tracker: self.clone(),
            entity: entity.clone(),
            epoch: source.epoch,
        }))
    }

    /// Called only for changed demand/metadata or an uncertain/conflicting
    /// demand write. Pure coverage/reconciliation changes do not invalidate.
    pub(crate) fn invalidate(&self, entity: &EntityRef) {
        if let Some(o) = crate::observations::active() {
            o.count("changed_demand_notifications", 1);
            o.event(
                "changed_demand",
                o.entity_sampled(entity),
                || serde_json::json!({"entity":entity,"context":crate::observations::context()}),
            );
        }
        let mut state = self.lock();
        if let Some(source) = state.entries.get_mut(entity) {
            source.epoch = source.epoch.checked_add(1).expect("source epoch exhausted");
            if source.watches != 0 {
                self.changed.notify_one();
            }
        }
    }
}

pub(crate) struct MutationScope {
    tracker: Arc<SourceTracker>,
    entities: BTreeSet<EntityRef>,
}
impl Drop for MutationScope {
    fn drop(&mut self) {
        let Ok(mut state) = self.tracker.state.lock() else {
            return;
        };
        let mut watched = false;
        for entity in &self.entities {
            if let Some(source) = state.entries.get_mut(entity) {
                source.pending -= 1;
                watched |= source.watches != 0;
                if source.pending == 0 && source.watches == 0 {
                    state.entries.remove(entity);
                }
            }
        }
        drop(state);
        if watched {
            self.tracker.changed.notify_one();
        }
    }
}

#[derive(Clone)]
pub(crate) struct SourceWatch(Arc<Watch>);
struct Watch {
    tracker: Arc<SourceTracker>,
    entity: EntityRef,
    epoch: u64,
}
impl SourceWatch {
    pub(crate) fn stale(&self, state: &Sources) -> bool {
        state
            .entries
            .get(&self.0.entity)
            .is_none_or(|source| source.epoch != self.0.epoch)
    }
    pub(crate) fn blocked(&self, state: &Sources) -> bool {
        state
            .entries
            .get(&self.0.entity)
            .is_some_and(|source| source.pending != 0)
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        let Ok(mut state) = self.tracker.state.lock() else {
            return;
        };
        if let Some(source) = state.entries.get_mut(&self.entity) {
            source.watches -= 1;
            if source.pending == 0 && source.watches == 0 {
                state.entries.remove(&self.entity);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenario::commerce_entity;

    #[test]
    fn entries_retire_after_last_cloned_watch_and_mutation_scope() {
        let tracker = Arc::new(SourceTracker::default());
        for index in 0..256 {
            let entity = commerce_entity("Product", index.to_string());
            let mutation = tracker.begin([entity.clone()]);
            let second_mutation = tracker.begin([entity.clone()]);
            let watch = tracker.watch(&entity);
            let clone = watch.clone();
            tracker.invalidate(&entity);
            assert!(watch.stale(&tracker.lock()));
            drop(watch);
            drop(mutation);
            assert!(clone.blocked(&tracker.lock()));
            drop(second_mutation);
            assert!(!clone.blocked(&tracker.lock()));
            assert_eq!(tracker.lock().entries.len(), 1);
            drop(clone);
            assert!(tracker.lock().entries.is_empty());
        }
        let entity = commerce_entity("Product", "pending-only");
        let mutation = tracker.begin([entity]);
        assert_eq!(tracker.lock().entries.len(), 1);
        drop(mutation);
        assert!(tracker.lock().entries.is_empty());
    }
}
