//! Admission policies over a bounded, authoritatively revalidated candidate window.
use crate::{Result, Task, Timestamp, WorkKind};
use std::collections::BTreeMap;

/// Runtime admission ordering; independent of persisted domain configuration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SchedulingPolicy {
    #[default]
    RoundRobin,
    /// Prefer the greatest outstanding age, not a configured latency threshold.
    MaxLatency,
}

type ProjectKey = (String, String);
// JSON encodes the full frozen contract, retaining the existing compatibility
// equality rather than conflating subscriptions or definition versions.
type WorkTypeKey = (String, String, u8, String);
pub(crate) type GroupKey = (ProjectKey, WorkTypeKey);
pub(crate) type Candidates = BTreeMap<GroupKey, Vec<Task>>;

#[derive(Clone, Default)]
pub(crate) struct Scheduler {
    pub(crate) policy: SchedulingPolicy,
    current_project: Option<ProjectKey>,
    last_work_type: Option<WorkTypeKey>,
}
impl Scheduler {
    pub(crate) fn new(policy: SchedulingPolicy) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }
    pub(crate) fn key(task: &Task) -> Result<GroupKey> {
        let (kind, contract) = match &task.kind {
            WorkKind::Resolve { rule, .. } => (0, serde_json::to_string(rule)?),
            WorkKind::Refresh { subscription } => (1, serde_json::to_string(subscription)?),
        };
        Ok((
            (
                task.entity.project_id.clone(),
                task.entity.incarnation_id.clone(),
            ),
            (
                task.entity.source_system.clone(),
                task.entity.entity_type.clone(),
                kind,
                contract,
            ),
        ))
    }
    pub(crate) fn select(&self, candidates: &Candidates, now: Timestamp) -> Option<GroupKey> {
        match self.policy {
            SchedulingPolicy::RoundRobin => {
                if let Some(project) = &self.current_project {
                    if let Some((key, _)) = candidates.iter().find(|((p, t), _)| {
                        p == project && self.last_work_type.as_ref().is_none_or(|last| t > last)
                    }) {
                        return Some(key.clone());
                    }
                    if let Some((key, _)) = candidates.iter().find(|((p, _), _)| p > project) {
                        return Some(key.clone());
                    }
                }
                candidates.keys().next().cloned()
            }
            SchedulingPolicy::MaxLatency => {
                // Taking the maximum input age globally is equivalent to first
                // taking maxima per project, then per type. Ordered traversal
                // supplies stable project/type tie-breaking, including age zero.
                let mut best = None;
                let mut greatest = 0;
                for (key, inputs) in candidates {
                    let age = inputs
                        .iter()
                        .map(|t| now.saturating_sub(t.bounds.earliest))
                        .max()?;
                    if best.is_none() || age > greatest {
                        best = Some(key.clone());
                        greatest = age;
                    }
                }
                best
            }
        }
    }
    pub(crate) fn admitted(&mut self, key: GroupKey) {
        if self.policy == SchedulingPolicy::RoundRobin {
            self.current_project = Some(key.0);
            self.last_work_type = Some(key.1);
        }
    }
}
