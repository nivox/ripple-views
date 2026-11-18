//! Worker messages and bounded coordinator-owned result receipts.
//!
//! Workers use assignments and acknowledgements, never execution-registry views.
use crate::{
    engine::{ApplyResult, MAX_ACTIVE_TASKS, TaskResult},
    *,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[async_trait]
pub trait WorkerResults: Send + Sync {
    async fn submit_results(&self, id: &str, results: Vec<TaskResult>) -> Result<SubmissionStatus>;
    async fn retry_submission(&self, id: &str) -> Result<SubmissionStatus>;
    async fn acknowledge_submission(&self, id: &str) -> Result<()>;
}
#[async_trait]
impl WorkerResults for crate::concurrent::WorkerHandle {
    async fn submit_results(&self, id: &str, results: Vec<TaskResult>) -> Result<SubmissionStatus> {
        self.submit_results(id, results).await
    }
    async fn retry_submission(&self, id: &str) -> Result<SubmissionStatus> {
        self.retry_submission(id).await
    }
    async fn acknowledge_submission(&self, id: &str) -> Result<()> {
        self.acknowledge_submission(id).await
    }
}

pub const MAX_SUBMISSION_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssignedInput {
    pub task: Task,
    pub continuation: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assignment {
    pub id: String,
    pub inputs: Vec<AssignedInput>,
}
impl Assignment {
    pub(crate) fn fresh(batch: TaskBatch) -> Self {
        Self {
            id: batch.id,
            inputs: batch
                .inputs
                .into_iter()
                .map(|task| AssignedInput {
                    task,
                    continuation: None,
                })
                .collect(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WorkRequest {
    Tasks {
        now: Timestamp,
        limit: usize,
        max_live_inputs: usize,
    },
    Batches {
        now: Timestamp,
        limit: usize,
        max_inputs: usize,
        max_bytes: usize,
    },
}
impl WorkRequest {
    pub(crate) fn reservation(&self) -> usize {
        match self {
            Self::Tasks { limit, .. } => *limit,
            Self::Batches {
                limit, max_inputs, ..
            } => limit.saturating_mul(*max_inputs),
        }
    }
    pub(crate) fn limit(&self) -> usize {
        match self {
            Self::Tasks { limit, .. } | Self::Batches { limit, .. } => *limit,
        }
    }
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Tasks {
                limit,
                max_live_inputs,
                ..
            } if *limit <= MAX_ACTIVE_TASKS && (1..=MAX_ACTIVE_TASKS).contains(max_live_inputs) => {
                Ok(())
            }
            Self::Tasks { .. } => Err(Error::Invalid(
                "worker task request exceeds live-input limits".into(),
            )),
            Self::Batches {
                limit,
                max_inputs,
                max_bytes,
                ..
            } => crate::engine::validate_batch_limits(*limit, *max_inputs, *max_bytes),
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WorkOffer {
    pub assignments: Vec<Assignment>,
    /// Admission diagnostics, not a registry exposed to worker decisions.
    pub admitted_tasks: usize,
    pub admitted_inputs: usize,
    pub live_inputs: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputAck {
    Pending,
    Complete,
    Continue { continuation: String },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acknowledgement {
    pub input_id: String,
    pub state: InputAck,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmissionStatus {
    pub submission_id: String,
    pub inputs: Vec<Acknowledgement>,
}
impl SubmissionStatus {
    pub fn is_complete(&self) -> bool {
        self.inputs.iter().all(|a| a.state != InputAck::Pending)
    }
}
#[derive(Clone)]
pub(crate) struct Submission {
    pub(crate) results: Vec<TaskResult>,
    pub(crate) states: Vec<InputAck>,
    attempted: Vec<bool>,
    bytes: usize,
    failed: bool,
}

/// Volatile assignment ownership and bounded retained answers for one owner.
/// This state is never replayed from the task journal.
#[derive(Default)]
pub(crate) struct WorkerSession {
    claims: BTreeSet<String>,
    submissions: BTreeMap<String, Submission>,
}

impl WorkerSession {
    pub(crate) fn snapshot_claims(&self) -> Self {
        Self {
            claims: self.claims.clone(),
            submissions: BTreeMap::new(),
        }
    }

    pub(crate) fn claim(&mut self, ids: impl IntoIterator<Item = String>) {
        self.claims.extend(ids);
    }

    pub(crate) fn submission(&self, id: &str) -> Option<&Submission> {
        self.submissions.get(id)
    }

    pub(crate) fn install_submission(&mut self, id: String, submission: Submission) {
        self.submissions.insert(id, submission);
    }

    pub(crate) fn merge_submission_from(&mut self, other: &mut Self, id: &str) {
        if let Some(submission) = other.submissions.remove(id) {
            self.submissions.insert(id.to_string(), submission);
        }
    }
}

impl crate::task_controller::TaskController {
    /// Supervisor-only reset after all local workers have been stopped/joined.
    /// Durable effects and execution checkpoints remain; answers may be repeated.
    pub fn abandon_worker_session(&mut self) {
        self.workers.claims.clear();
        self.workers.submissions.clear();
    }
    pub(crate) fn prune_worker_claims(&mut self) {
        self.workers
            .claims
            .retain(|id| self.task_store.contains(id));
    }
    /// Explicit dispatch, including recovered inputs and their checkpointed cursors.
    /// A delivered input is offered only once until the owner is reopened.
    pub async fn request_work(&mut self, request: WorkRequest) -> Result<WorkOffer> {
        request.validate()?;
        self.ready()?;
        self.reconcile().await?;
        self.dispatch_work(request).await
    }
    pub(crate) async fn dispatch_work(&mut self, request: WorkRequest) -> Result<WorkOffer> {
        request.validate()?;
        self.ready()?;
        self.prune_worker_claims();
        let mut offer = WorkOffer::default();
        match request {
            WorkRequest::Tasks {
                now,
                limit,
                max_live_inputs,
            } => {
                let existing: Vec<_> = self
                    .task_store
                    .values()
                    .filter(|e| e.outcome.is_none() && !self.workers.claims.contains(&e.task.id))
                    .take(limit)
                    .map(|e| e.task.clone())
                    .collect();
                let capacity = max_live_inputs
                    .saturating_sub(self.task_store.len())
                    .min(limit.saturating_sub(existing.len()));
                let new = self.discover_and_admit(now, capacity).await?;
                offer.admitted_inputs = new.len();
                offer.admitted_tasks = new.len();
                for task in existing.into_iter().chain(new) {
                    let e = self.task_store.get(&task.id).expect("live input");
                    offer.assignments.push(Assignment {
                        id: e.batch_id.clone(),
                        inputs: vec![AssignedInput {
                            task,
                            continuation: e.continuation.clone(),
                        }],
                    });
                }
            }
            WorkRequest::Batches {
                now,
                limit,
                max_inputs,
                max_bytes,
            } => {
                for mut batch in self.batches() {
                    batch
                        .inputs
                        .retain(|t| !self.workers.claims.contains(&t.id));
                    if !batch.inputs.is_empty() && offer.assignments.len() < limit {
                        offer.assignments.push(self.assignment(batch));
                    }
                }
                let new = self
                    .discover_and_admit_batches(
                        now,
                        limit.saturating_sub(offer.assignments.len()),
                        max_inputs,
                        max_bytes,
                    )
                    .await?;
                offer.admitted_tasks = new.len();
                offer.admitted_inputs = new.iter().map(|b| b.inputs.len()).sum();
                for batch in new {
                    offer.assignments.push(self.assignment(batch));
                }
            }
        }
        self.workers.claims.extend(
            offer
                .assignments
                .iter()
                .flat_map(|a| a.inputs.iter().map(|i| i.task.id.clone())),
        );
        offer.live_inputs = self.task_store.len();
        Ok(offer)
    }
    fn assignment(&self, batch: TaskBatch) -> Assignment {
        Assignment {
            id: batch.id,
            inputs: batch
                .inputs
                .into_iter()
                .map(|task| AssignedInput {
                    continuation: self
                        .task_store
                        .get(&task.id)
                        .expect("live input")
                        .continuation
                        .clone(),
                    task,
                })
                .collect(),
        }
    }
    pub(crate) fn register_submission(&mut self, id: &str, results: &[TaskResult]) -> Result<()> {
        self.ready()?;
        if id.is_empty()
            || id.len() > 128
            || results.is_empty()
            || results.len() > MAX_CAS_BATCH_ITEMS
        {
            return Err(Error::Invalid(
                "worker submission requires an ID of 1..=128 bytes and 1..=256 results".into(),
            ));
        }
        if let Some(previous) = self.workers.submissions.get(id) {
            return if previous.results == results {
                Ok(())
            } else {
                Err(Error::Invalid(
                    "submission ID reused with different results".into(),
                ))
            };
        }
        let mut seen = BTreeSet::new();
        for result in results {
            if !seen.insert(result.id())
                || !self.workers.claims.contains(result.id())
                || !self.task_store.contains(result.id())
            {
                return Err(Error::Invalid(
                    "duplicate, unassigned, unknown or settled worker input".into(),
                ));
            }
            if self.workers.submissions.values().any(|s| {
                s.results
                    .iter()
                    .zip(&s.states)
                    .any(|(r, a)| r.id() == result.id() && *a == InputAck::Pending)
            }) {
                return Err(Error::Invalid(
                    "worker input already has a pending submission".into(),
                ));
            }
        }
        let bytes = serde_json::to_vec(results)?.len();
        let items: usize = self
            .workers
            .submissions
            .values()
            .map(|s| s.results.len())
            .sum();
        let retained: usize = self.workers.submissions.values().map(|s| s.bytes).sum();
        if items + results.len() > MAX_ACTIVE_TASKS
            || bytes > MAX_SUBMISSION_BYTES.saturating_sub(retained)
        {
            return Err(Error::Invalid(
                "worker receipt capacity exceeded; acknowledge completed submissions".into(),
            ));
        }
        self.workers.submissions.insert(
            id.into(),
            Submission {
                results: results.to_vec(),
                states: vec![InputAck::Pending; results.len()],
                attempted: vec![false; results.len()],
                bytes,
                failed: false,
            },
        );
        Ok(())
    }
    /// Submission identity makes retry after a missing response explicit. The
    /// coordinator retains the original answers until final acknowledgement.
    pub async fn submit_worker_results(
        &mut self,
        id: &str,
        results: &[TaskResult],
    ) -> Result<SubmissionStatus> {
        self.register_submission(id, results)?;
        self.retry_worker_submission(id).await
    }
    /// Retry only this accepted submission; no live-ID or cursor query is needed.
    pub async fn retry_worker_submission(&mut self, id: &str) -> Result<SubmissionStatus> {
        self.ready()?;
        let mut submission = self
            .workers
            .submissions
            .remove(id)
            .ok_or_else(|| Error::Invalid("unknown worker submission".into()))?;
        let result = self.advance_submission(id, &mut submission).await;
        let result = result.map_err(|error| {
            submission.failed = true;
            Error::WorkerSubmissionFailed(error.to_string())
        });
        self.workers.submissions.insert(id.into(), submission);
        result
    }
    async fn advance_submission(
        &mut self,
        id: &str,
        s: &mut Submission,
    ) -> Result<SubmissionStatus> {
        if s.failed {
            return Err(Error::Backend(
                "worker submission failed; stop and reopen the owner".into(),
            ));
        }
        let mut pending = Vec::new();
        let mut indices = Vec::new();
        for (i, result) in s.results.iter().enumerate() {
            if s.states[i] != InputAck::Pending {
                continue;
            }
            if s.attempted[i] && !self.task_store.contains(result.id()) {
                s.states[i] = InputAck::Complete;
            } else {
                pending.push(result.clone());
                indices.push(i);
            }
        }
        if !pending.is_empty() {
            let outcomes = self.apply_results(&pending).await?;
            for ((i, result), outcome) in indices.into_iter().zip(&pending).zip(outcomes) {
                s.attempted[i] = true;
                s.states[i] = match outcome {
                    ApplyResult::Deferred { .. } => InputAck::Pending,
                    ApplyResult::Applied { finished: true } => InputAck::Complete,
                    ApplyResult::Applied { finished: false } => match result {
                        TaskResult::Resolution { page, .. } => InputAck::Continue {
                            continuation: page
                                .continuation
                                .clone()
                                .expect("validated nonfinal page"),
                        },
                        _ => {
                            return Err(Error::Invalid(
                                "refresh returned nonfinal acknowledgement".into(),
                            ));
                        }
                    },
                };
            }
        }
        self.prune_worker_claims();
        Ok(SubmissionStatus {
            submission_id: id.into(),
            inputs: s
                .results
                .iter()
                .zip(&s.states)
                .map(|(r, state)| Acknowledgement {
                    input_id: r.id().into(),
                    state: state.clone(),
                })
                .collect(),
        })
    }
    /// Release a receipt only after receiving all final per-input responses.
    /// Completed receipts are bounded live responsibility, not a history index.
    pub fn acknowledge_submission(&mut self, id: &str) -> Result<()> {
        let s = self
            .workers
            .submissions
            .get(id)
            .ok_or_else(|| Error::Invalid("unknown worker submission".into()))?;
        if s.failed || s.states.contains(&InputAck::Pending) {
            return Err(Error::Invalid(
                "worker submission is not fully acknowledged".into(),
            ));
        }
        self.workers.submissions.remove(id);
        Ok(())
    }
}
