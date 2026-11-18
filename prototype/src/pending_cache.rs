//! Coordinator-owned ranking and ownership signals for storage discovery.
use crate::{cache::CacheProfile, *};
use std::{collections::BTreeSet, sync::Mutex};

type Slot = (EntityRef, String, bool, String);
#[derive(Default)]
struct Signals {
    now: Timestamp,
    owned: BTreeSet<Slot>,
}
pub(crate) struct UnassignedPending {
    configuration: Configuration,
    signals: Mutex<Signals>,
}
impl UnassignedPending {
    pub(crate) fn new(configuration: Configuration) -> Self {
        Self {
            configuration,
            signals: Mutex::new(Signals::default()),
        }
    }
    pub(crate) fn update<'a>(&self, now: Timestamp, tasks: impl Iterator<Item = &'a Task>) {
        let owned = tasks
            .map(|task| {
                let (refresh, id) = match &task.kind {
                    WorkKind::Resolve { rule, .. } => (false, rule.id.clone()),
                    WorkKind::Refresh { subscription } => (true, subscription.id.clone()),
                };
                (
                    task.entity.clone(),
                    task.record_lifetime.clone(),
                    refresh,
                    id,
                )
            })
            .collect();
        *self.signals.lock().unwrap() = Signals { now, owned };
    }
}
impl CacheProfile for UnassignedPending {
    fn population_scope(&self) -> crate::cache::PopulationScope {
        crate::cache::PopulationScope::Pending
    }
    fn retain(&self, state: &EntityState) -> bool {
        state.has_pending()
    }
    fn rank(&self, state: &EntityState) -> Option<Timestamp> {
        let signals = self.signals.lock().unwrap();
        let owned = |refresh, id: &String| {
            signals.owned.contains(&(
                state.entity.clone(),
                state.version.lifetime.clone(),
                refresh,
                id.clone(),
            ))
        };
        let project = self.configuration.projects.iter().find(|p| {
            p.id == state.entity.project_id && p.incarnation_id == state.entity.incarnation_id
        })?;
        let impacts = self.configuration.rules.iter().filter_map(|rule| {
            let bounds = state.impacts.get(&rule.id)?.bounds?;
            (!owned(false, &rule.id)).then_some(bounds.earliest)
        });
        let refreshes = project.subscriptions.iter().filter_map(|subscription| {
            let bounds = state.refreshes.get(&subscription.id)?.bounds?;
            let eligible = bounds
                .latest
                .saturating_add(subscription.view.stability_period)
                .min(
                    bounds
                        .earliest
                        .saturating_add(subscription.view.max_latency),
                );
            (!owned(true, &subscription.id) && eligible <= signals.now).then_some(bounds.earliest)
        });
        impacts.chain(refreshes).min()
    }
}
