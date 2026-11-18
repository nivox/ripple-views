//! Compatibility facade for the single-partition task controller.
//! Use the existing Engine API while components own their state and transitions.
use crate::task_controller::TaskController;
use crate::worker::{SubmissionStatus, WorkOffer, WorkRequest};
use crate::{CoordinationStore, Journal, Result, SchedulingPolicy, model::*};
use std::sync::Arc;

pub(crate) use crate::task_controller::validate_batch_limits;
pub use crate::task_controller::{
    ApplyResult, MAX_ACTIVE_TASKS, MAX_PAGE_BYTES, MAX_PAGE_TARGETS, TaskResult,
};

pub struct Engine {
    controller: TaskController,
}

impl Engine {
    pub(crate) fn into_controller(self) -> TaskController {
        self.controller
    }

    pub fn configure_discovery_cache(
        &mut self,
        options: Option<crate::cache::CacheOptions>,
    ) -> Result<()> {
        self.controller.configure_discovery_cache(options)
    }

    pub async fn open(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
    ) -> Result<Self> {
        TaskController::open(store, _journal, configuration)
            .await
            .map(|controller| Self { controller })
    }

    pub async fn open_with_policy(
        store: Arc<dyn CoordinationStore>,
        _journal: Arc<dyn Journal>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        TaskController::open_with_policy(store, _journal, configuration, policy)
            .await
            .map(|controller| Self { controller })
    }

    pub async fn open_ephemeral(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
    ) -> Result<Self> {
        TaskController::open_ephemeral(store, configuration)
            .await
            .map(|controller| Self { controller })
    }

    pub async fn open_ephemeral_with_policy(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        TaskController::open_ephemeral_with_policy(store, configuration, policy)
            .await
            .map(|controller| Self { controller })
    }

    pub async fn open_checkpointed(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
    ) -> Result<Self> {
        TaskController::open_checkpointed(store, journal, configuration)
            .await
            .map(|controller| Self { controller })
    }

    pub async fn open_checkpointed_with_policy(
        store: Arc<dyn CoordinationStore>,
        journal: Arc<dyn Journal>,
        configuration: Configuration,
        policy: SchedulingPolicy,
    ) -> Result<Self> {
        TaskController::open_checkpointed_with_policy(store, journal, configuration, policy)
            .await
            .map(|controller| Self { controller })
    }

    pub fn execution_mode(&self) -> ExecutionMode {
        self.controller.execution_mode()
    }

    pub async fn ingest(&mut self, change: Change) -> Result<()> {
        self.controller.ingest(change).await
    }

    pub async fn schedule(&mut self, now: Timestamp, limit: usize) -> Result<Vec<Task>> {
        self.controller.schedule(now, limit).await
    }

    pub async fn schedule_batches(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
    ) -> Result<Vec<TaskBatch>> {
        self.controller
            .schedule_batches(now, max_batches, max_inputs, max_bytes)
            .await
    }

    pub fn batches(&self) -> Vec<TaskBatch> {
        self.controller.batches()
    }

    pub fn active_batch_count(&self) -> usize {
        self.controller.active_batch_count()
    }

    pub fn tasks(&self) -> Vec<Task> {
        self.controller.tasks()
    }

    pub fn has_task(&self, task_id: &str) -> bool {
        self.controller.has_task(task_id)
    }

    pub fn active_task_count(&self) -> usize {
        self.controller.active_task_count()
    }

    pub fn continuation(&self, task_id: &str) -> Option<String> {
        self.controller.continuation(task_id)
    }

    pub async fn apply_resolution_page(
        &mut self,
        task_id: &str,
        page: ResolutionPage,
    ) -> Result<()> {
        self.controller.apply_resolution_page(task_id, page).await
    }

    pub async fn complete_refresh(&mut self, task_id: &str, coverage: Timestamp) -> Result<()> {
        self.controller.complete_refresh(task_id, coverage).await
    }

    pub async fn apply_results(&mut self, results: &[TaskResult]) -> Result<Vec<ApplyResult>> {
        self.controller.apply_results(results).await
    }

    pub async fn reconcile(&mut self) -> Result<()> {
        self.controller.reconcile().await
    }

    pub async fn is_idle(&mut self) -> Result<bool> {
        self.controller.is_idle().await
    }

    pub fn abandon_worker_session(&mut self) {
        self.controller.abandon_worker_session()
    }

    pub async fn request_work(&mut self, request: WorkRequest) -> Result<WorkOffer> {
        self.controller.request_work(request).await
    }

    pub async fn submit_worker_results(
        &mut self,
        id: &str,
        results: &[TaskResult],
    ) -> Result<SubmissionStatus> {
        self.controller.submit_worker_results(id, results).await
    }

    pub async fn retry_worker_submission(&mut self, id: &str) -> Result<SubmissionStatus> {
        self.controller.retry_worker_submission(id).await
    }

    pub fn acknowledge_submission(&mut self, id: &str) -> Result<()> {
        self.controller.acknowledge_submission(id)
    }
}
