//! Candidate ordering and tentative cursor advancement; no I/O or execution state.
use super::{Candidates, GroupKey, ProjectKey, SchedulingPolicy, WorkTypeKey};
use crate::Timestamp;

#[derive(Clone, Default)]
pub(crate) struct AdmissionPolicy {
    policy: SchedulingPolicy,
    current_project: Option<ProjectKey>,
    last_work_type: Option<WorkTypeKey>,
}
impl AdmissionPolicy {
    pub(crate) fn new(policy: SchedulingPolicy) -> Self {
        Self {
            policy,
            ..Self::default()
        }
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
