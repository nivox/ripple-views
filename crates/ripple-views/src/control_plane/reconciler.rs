//! Level-triggered `LifecycleReconciler` bridging `MutableProjectStore` and `LifecycleTaskCoordinator`.
//!
//! `LifecycleReconciler` is the sole writer to `LifecycleTaskCoordinator` and never opens
//! or touches `SourceEntityStore` or `ViewEntityStore`.

use super::{ControlPlaneError, controller::DEFAULT_MAX_CAS_RETRIES};
use crate::{
    config::MutableProjectStore,
    model::{DisablingIncarnation, IncarnationPhase, IncarnationState, Project, ViewInstanceState},
    store::{ConditionalWrite, WriteOutcome},
    tasks::{
        LifecycleTask, LifecycleTaskCoordinator, LifecycleTaskKey, LifecycleTaskKind,
        LifecycleTaskRecord, LifecycleTaskState, SubmitPolicy,
    },
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};

/// Configuration for `LifecycleReconciler`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub drift_interval: Duration,
    pub max_cas_retries: usize,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            drift_interval: Duration::from_secs(5),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
        }
    }
}

/// Handle to a running `LifecycleReconciler` background loop.
pub struct ReconcilerHandle {
    shutdown_tx: watch::Sender<bool>,
    join: JoinHandle<()>,
}

impl ReconcilerHandle {
    /// Stop the reconciliation loop cleanly without cancelling `Running` lifecycle tasks.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;
    }
}

/// Level-triggered reconciler driving `ProjectStore` state transitions and lifecycle tasks.
pub struct LifecycleReconciler {
    projects: Arc<dyn MutableProjectStore>,
    lifecycle: Arc<dyn LifecycleTaskCoordinator>,
    wake: Arc<Notify>,
    config: ReconcilerConfig,
}

impl LifecycleReconciler {
    pub fn new(
        projects: Arc<dyn MutableProjectStore>,
        lifecycle: Arc<dyn LifecycleTaskCoordinator>,
        wake: Arc<Notify>,
        config: ReconcilerConfig,
    ) -> Self {
        Self {
            projects,
            lifecycle,
            wake,
            config,
        }
    }

    /// Spawn the background reconciliation loop woken by controller writes, terminal task
    /// notifications, and periodic drift ticks.
    pub fn start(self: Arc<Self>) -> ReconcilerHandle {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let terminal_notify = self.lifecycle.terminal_notify();
        let join = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(self.config.drift_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                let _ = self.reconcile_once().await;

                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = self.wake.notified() => {}
                    _ = terminal_notify.notified() => {}
                    _ = ticker.tick() => {}
                }
            }
        });

        ReconcilerHandle { shutdown_tx, join }
    }

    /// Execute one full level-triggered reconciliation pass (unacked terminals + state sync).
    pub async fn reconcile_once(&self) -> Result<(), ControlPlaneError> {
        self.process_unacked_terminals().await?;
        self.reconcile_projects_and_tasks().await
    }

    async fn process_unacked_terminals(&self) -> Result<(), ControlPlaneError> {
        let terminals = self.lifecycle.list_unacked_terminal().await?;
        for rec in terminals {
            match (&rec.task, &rec.state) {
                (
                    LifecycleTask::InitializeViewIncarnation {
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                    },
                    LifecycleTaskState::Completed { output, .. },
                ) => {
                    self.handle_init_completed(
                        &rec,
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                        output.as_ref(),
                    )
                    .await?;
                }
                (
                    LifecycleTask::InitializeViewIncarnation {
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                    },
                    LifecycleTaskState::Cancelled { .. },
                ) => {
                    self.handle_init_cancelled(&rec, project_id, view_id, instance_id, incarnation)
                        .await?;
                }
                (
                    LifecycleTask::BackfillViewIncarnation {
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                        ..
                    },
                    LifecycleTaskState::Completed { .. },
                ) => {
                    self.handle_backfill_completed(
                        &rec,
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                    )
                    .await?;
                }
                (
                    LifecycleTask::BackfillViewIncarnation { .. },
                    LifecycleTaskState::Cancelled { .. },
                ) => {
                    self.lifecycle
                        .ack_terminal(&rec.task.key(), rec.run_id)
                        .await?;
                }
                _ => {
                    // Reclaim / Cleanup* terminals are evaluated against ProjectStore barriers in Pass 2.
                }
            }
        }
        Ok(())
    }

    async fn handle_init_completed(
        &self,
        rec: &LifecycleTaskRecord,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        incarnation: &Arc<str>,
        output: Option<&serde_json::Value>,
    ) -> Result<(), ControlPlaneError> {
        let key = rec.task.key();
        let Some(destination) = extract_destination(output) else {
            // Defensive malformed output handling: leave unacked while still Initializing so we
            // don't spin; if operator disabled the instance, drop CancellingInit and ack.
            let should_ack = self
                .cas_project_if_present(project_id, |project| {
                    match get_instance_mut(project, view_id, instance_id) {
                        Some(ViewInstanceState::Active { current })
                            if current.incarnation == *incarnation
                                && matches!(current.phase, IncarnationPhase::Initializing) =>
                        {
                            (false, false)
                        }
                        Some(ViewInstanceState::Migrating { target, .. })
                            if target.incarnation == *incarnation
                                && matches!(target.phase, IncarnationPhase::Initializing) =>
                        {
                            (false, false)
                        }
                        Some(ViewInstanceState::Disabling { incarnations }) => {
                            let removed = remove_cancelling_init(incarnations, incarnation);
                            if incarnations.is_empty() {
                                remove_instance_and_prune(project, view_id, instance_id);
                            }
                            (removed, true)
                        }
                        _ => (false, true),
                    }
                })
                .await?;
            if should_ack.unwrap_or(true) {
                self.lifecycle.ack_terminal(&key, rec.run_id).await?;
            }
            return Ok(());
        };

        let mut needs_orphan_reclaim = false;
        let updated = self
            .cas_project_if_present(project_id, |project| {
                needs_orphan_reclaim = false;
                if project.is_deleting() {
                    needs_orphan_reclaim = true;
                    return (false, ());
                }
                match get_instance_mut(project, view_id, instance_id) {
                    Some(ViewInstanceState::Active { current })
                        if current.incarnation == *incarnation =>
                    {
                        if matches!(current.phase, IncarnationPhase::Initializing) {
                            current.phase = IncarnationPhase::Refreshing {
                                destination: destination.clone(),
                            };
                            (true, ())
                        } else {
                            (false, ())
                        }
                    }
                    Some(ViewInstanceState::Migrating { target, .. })
                        if target.incarnation == *incarnation =>
                    {
                        if matches!(target.phase, IncarnationPhase::Initializing) {
                            target.phase = IncarnationPhase::Refreshing {
                                destination: destination.clone(),
                            };
                            (true, ())
                        } else {
                            (false, ())
                        }
                    }
                    Some(ViewInstanceState::Disabling { incarnations }) => {
                        if upgrade_cancelling_init(incarnations, incarnation, &destination) {
                            (true, ())
                        } else if has_reclaiming_incarnation(incarnations, incarnation) {
                            (false, ())
                        } else {
                            needs_orphan_reclaim = true;
                            (false, ())
                        }
                    }
                    _ => {
                        needs_orphan_reclaim = true;
                        (false, ())
                    }
                }
            })
            .await?;

        if updated.is_none() || needs_orphan_reclaim {
            self.lifecycle
                .submit(
                    LifecycleTask::ReclaimViewIncarnation {
                        project_id: project_id.clone(),
                        view_id: view_id.clone(),
                        instance_id: instance_id.clone(),
                        incarnation: incarnation.clone(),
                        destination,
                    },
                    SubmitPolicy::Idempotent,
                )
                .await?;
        }
        self.lifecycle.ack_terminal(&key, rec.run_id).await?;
        Ok(())
    }

    async fn handle_init_cancelled(
        &self,
        rec: &LifecycleTaskRecord,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        incarnation: &Arc<str>,
    ) -> Result<(), ControlPlaneError> {
        let key = rec.task.key();
        let checkpoint_dest = extract_destination(rec.checkpoint.as_ref());
        let mut needs_orphan_reclaim = false;

        let updated = self
            .cas_project_if_present(project_id, |project| {
                needs_orphan_reclaim = false;
                if let Some(ViewInstanceState::Disabling { incarnations }) =
                    get_instance_mut(project, view_id, instance_id)
                {
                    if let Some(dest) = &checkpoint_dest {
                        if upgrade_cancelling_init(incarnations, incarnation, dest) {
                            return (true, ());
                        }
                        if has_reclaiming_incarnation(incarnations, incarnation) {
                            return (false, ());
                        }
                        needs_orphan_reclaim = true;
                        return (false, ());
                    }
                    let removed = remove_cancelling_init(incarnations, incarnation);
                    if incarnations.is_empty() {
                        remove_instance_and_prune(project, view_id, instance_id);
                    }
                    return (removed, ());
                }
                if checkpoint_dest.is_some() {
                    needs_orphan_reclaim = true;
                }
                (false, ())
            })
            .await?;

        if let Some(destination) = checkpoint_dest
            && (updated.is_none() || needs_orphan_reclaim)
        {
            self.lifecycle
                .submit(
                    LifecycleTask::ReclaimViewIncarnation {
                        project_id: project_id.clone(),
                        view_id: view_id.clone(),
                        instance_id: instance_id.clone(),
                        incarnation: incarnation.clone(),
                        destination,
                    },
                    SubmitPolicy::Idempotent,
                )
                .await?;
        }
        self.lifecycle.ack_terminal(&key, rec.run_id).await?;
        Ok(())
    }

    async fn handle_backfill_completed(
        &self,
        rec: &LifecycleTaskRecord,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        incarnation: &Arc<str>,
    ) -> Result<(), ControlPlaneError> {
        let key = rec.task.key();
        let _ = self
            .cas_project_if_present(project_id, |project| {
                let Some(state) = get_instance_mut(project, view_id, instance_id) else {
                    return (false, ());
                };
                match state {
                    ViewInstanceState::Active { current }
                        if current.incarnation == *incarnation =>
                    {
                        if let IncarnationPhase::Refreshing { destination } = &current.phase {
                            current.phase = IncarnationPhase::Ready {
                                destination: destination.clone(),
                            };
                            return (true, ());
                        }
                        (false, ())
                    }
                    ViewInstanceState::Migrating { current, target }
                        if target.incarnation == *incarnation =>
                    {
                        if let IncarnationPhase::Refreshing { destination } = &target.phase {
                            let next_current = IncarnationState {
                                incarnation: target.incarnation.clone(),
                                phase: IncarnationPhase::Ready {
                                    destination: destination.clone(),
                                },
                            };
                            let retired = current.clone();
                            *state = ViewInstanceState::FinalizingMigration {
                                current: next_current,
                                retired,
                            };
                            return (true, ());
                        }
                        (false, ())
                    }
                    _ => (false, ()),
                }
            })
            .await?;

        self.lifecycle.ack_terminal(&key, rec.run_id).await?;
        Ok(())
    }

    async fn reconcile_projects_and_tasks(&self) -> Result<(), ControlPlaneError> {
        let projects = self.projects.list_projects().await?;
        let tasks = self.lifecycle.list_tasks().await?;
        let tasks_by_key: HashMap<LifecycleTaskKey, LifecycleTaskRecord> =
            tasks.into_iter().map(|rec| (rec.task.key(), rec)).collect();

        let mut desired_active: HashSet<LifecycleTaskKey> = HashSet::new();
        let mut active_barriers: HashSet<LifecycleTaskKey> = HashSet::new();

        for versioned in projects {
            if versioned.state.is_deleting() {
                self.reconcile_deleting_project(
                    &versioned.state.id,
                    &versioned.revision,
                    &tasks_by_key,
                    &mut active_barriers,
                )
                .await?;
                continue;
            }
            self.reconcile_active_project(
                &versioned.state,
                &tasks_by_key,
                &mut desired_active,
                &mut active_barriers,
            )
            .await?;
        }

        // Cancel orphaned active Initialize/Backfill tasks and ack unreferenced terminal cleanup tasks.
        for (key, rec) in &tasks_by_key {
            if (rec.task.is_initialize() || rec.task.is_backfill())
                && is_active_state(&rec.state)
                && !desired_active.contains(key)
            {
                self.lifecycle.cancel(key).await?;
            } else if is_cleanup_or_reclaim(key.kind)
                && is_terminal_state(&rec.state)
                && !active_barriers.contains(key)
            {
                self.lifecycle.ack_terminal(key, rec.run_id).await?;
            }
        }
        Ok(())
    }

    async fn reconcile_deleting_project(
        &self,
        project_id: &Arc<str>,
        revision: &crate::store::StoreRevision,
        tasks_by_key: &HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
        active_barriers: &mut HashSet<LifecycleTaskKey>,
    ) -> Result<(), ControlPlaneError> {
        let task = LifecycleTask::CleanupProjectEntities {
            project_id: project_id.clone(),
        };
        let key = task.key();
        if let Some(rec) = tasks_by_key.get(&key)
            && matches!(rec.state, LifecycleTaskState::Completed { .. })
        {
            if let WriteOutcome::Success(_) = self
                .projects
                .write(&ConditionalWrite::Delete {
                    entity: project_id.clone(),
                    expected: revision.clone(),
                })
                .await?
            {
                self.lifecycle.ack_terminal(&key, rec.run_id).await?;
            }
            return Ok(());
        }
        active_barriers.insert(key);
        self.lifecycle
            .submit(task, SubmitPolicy::Idempotent)
            .await?;
        Ok(())
    }

    async fn reconcile_active_project(
        &self,
        project: &Project,
        tasks_by_key: &HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
        desired_active: &mut HashSet<LifecycleTaskKey>,
        active_barriers: &mut HashSet<LifecycleTaskKey>,
    ) -> Result<(), ControlPlaneError> {
        for (view_id, view_cfg) in &project.views {
            for (instance_id, state) in &view_cfg.instances {
                match state {
                    ViewInstanceState::Active { current } => {
                        self.reconcile_live_incarnation(
                            &project.id,
                            view_id,
                            instance_id,
                            current,
                            desired_active,
                        )
                        .await?;
                    }
                    ViewInstanceState::Migrating { current, target } => {
                        self.reconcile_live_incarnation(
                            &project.id,
                            view_id,
                            instance_id,
                            current,
                            desired_active,
                        )
                        .await?;
                        self.reconcile_live_incarnation(
                            &project.id,
                            view_id,
                            instance_id,
                            target,
                            desired_active,
                        )
                        .await?;
                    }
                    ViewInstanceState::FinalizingMigration { current, retired } => {
                        self.reconcile_finalizing_migration(
                            &project.id,
                            view_id,
                            instance_id,
                            current,
                            retired,
                            tasks_by_key,
                            active_barriers,
                        )
                        .await?;
                    }
                    ViewInstanceState::Disabling { incarnations } => {
                        self.reconcile_disabling_instance(
                            &project.id,
                            view_id,
                            instance_id,
                            incarnations,
                            tasks_by_key,
                            active_barriers,
                        )
                        .await?;
                    }
                    ViewInstanceState::Disabled => {}
                }
            }
        }
        Ok(())
    }

    async fn reconcile_live_incarnation(
        &self,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        inc: &IncarnationState,
        desired_active: &mut HashSet<LifecycleTaskKey>,
    ) -> Result<(), ControlPlaneError> {
        match &inc.phase {
            IncarnationPhase::Initializing => {
                let task = LifecycleTask::InitializeViewIncarnation {
                    project_id: project_id.clone(),
                    view_id: view_id.clone(),
                    instance_id: instance_id.clone(),
                    incarnation: inc.incarnation.clone(),
                };
                desired_active.insert(task.key());
                self.lifecycle
                    .submit(task, SubmitPolicy::Idempotent)
                    .await?;
            }
            IncarnationPhase::Refreshing { destination } => {
                let task = LifecycleTask::BackfillViewIncarnation {
                    project_id: project_id.clone(),
                    view_id: view_id.clone(),
                    instance_id: instance_id.clone(),
                    incarnation: inc.incarnation.clone(),
                    destination: destination.clone(),
                };
                desired_active.insert(task.key());
                self.lifecycle
                    .submit(task, SubmitPolicy::Idempotent)
                    .await?;
            }
            IncarnationPhase::Ready { .. } => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn reconcile_finalizing_migration(
        &self,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        current: &IncarnationState,
        retired: &IncarnationState,
        tasks_by_key: &HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
        active_barriers: &mut HashSet<LifecycleTaskKey>,
    ) -> Result<(), ControlPlaneError> {
        let cleanup_task = LifecycleTask::CleanupViewIncarnationEntities {
            project_id: project_id.clone(),
            view_id: view_id.clone(),
            instance_id: instance_id.clone(),
            incarnation: retired.incarnation.clone(),
        };
        let cleanup_key = cleanup_task.key();
        let cleanup_done = completed_run_id(tasks_by_key, &cleanup_key);

        let reclaim_pair = retired.destination().map(|dest| {
            let task = LifecycleTask::ReclaimViewIncarnation {
                project_id: project_id.clone(),
                view_id: view_id.clone(),
                instance_id: instance_id.clone(),
                incarnation: retired.incarnation.clone(),
                destination: dest.clone(),
            };
            let key = task.key();
            let done = completed_run_id(tasks_by_key, &key);
            (task, key, done)
        });

        let both_done = cleanup_done.is_some()
            && reclaim_pair
                .as_ref()
                .is_none_or(|(_, _, done)| done.is_some());

        if both_done {
            let transitioned = self
                .cas_project_if_present(project_id, |project| {
                    let Some(state) = get_instance_mut(project, view_id, instance_id) else {
                        return (false, false);
                    };
                    if matches!(
                        state,
                        ViewInstanceState::FinalizingMigration {
                            current: c,
                            retired: r,
                        } if c.incarnation == current.incarnation && r.incarnation == retired.incarnation
                    ) {
                        *state = ViewInstanceState::Active {
                            current: current.clone(),
                        };
                        return (true, true);
                    }
                    (false, false)
                })
                .await?;
            if transitioned == Some(true) {
                if let Some(run_id) = cleanup_done {
                    self.lifecycle.ack_terminal(&cleanup_key, run_id).await?;
                }
                if let Some((_, reclaim_key, Some(run_id))) = reclaim_pair {
                    self.lifecycle.ack_terminal(&reclaim_key, run_id).await?;
                }
            }
            return Ok(());
        }

        active_barriers.insert(cleanup_key);
        self.lifecycle
            .submit(cleanup_task, SubmitPolicy::Idempotent)
            .await?;
        if let Some((reclaim_task, reclaim_key, _)) = reclaim_pair {
            active_barriers.insert(reclaim_key);
            self.lifecycle
                .submit(reclaim_task, SubmitPolicy::Idempotent)
                .await?;
        }
        Ok(())
    }

    async fn reconcile_disabling_instance(
        &self,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        incarnations: &[DisablingIncarnation],
        tasks_by_key: &HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
        active_barriers: &mut HashSet<LifecycleTaskKey>,
    ) -> Result<(), ControlPlaneError> {
        let mut finished: HashSet<Arc<str>> = HashSet::new();
        let mut to_ack: Vec<(LifecycleTaskKey, u64)> = Vec::new();

        for entry in incarnations {
            match entry {
                DisablingIncarnation::CancellingInit { incarnation } => {
                    let init_key = LifecycleTaskKey::for_incarnation(
                        LifecycleTaskKind::Initialize,
                        project_id.clone(),
                        view_id.clone(),
                        instance_id.clone(),
                        incarnation.clone(),
                    );
                    match tasks_by_key.get(&init_key) {
                        None => {
                            finished.insert(incarnation.clone());
                        }
                        Some(rec) if is_active_state(&rec.state) => {
                            self.lifecycle.cancel(&init_key).await?;
                        }
                        Some(_) => {}
                    }
                }
                DisablingIncarnation::Reclaiming {
                    incarnation,
                    destination,
                } => {
                    let backfill_key = LifecycleTaskKey::for_incarnation(
                        LifecycleTaskKind::Backfill,
                        project_id.clone(),
                        view_id.clone(),
                        instance_id.clone(),
                        incarnation.clone(),
                    );
                    if let Some(rec) = tasks_by_key.get(&backfill_key)
                        && is_active_state(&rec.state)
                    {
                        self.lifecycle.cancel(&backfill_key).await?;
                    }

                    let reclaim_task = LifecycleTask::ReclaimViewIncarnation {
                        project_id: project_id.clone(),
                        view_id: view_id.clone(),
                        instance_id: instance_id.clone(),
                        incarnation: incarnation.clone(),
                        destination: destination.clone(),
                    };
                    let cleanup_task = LifecycleTask::CleanupViewIncarnationEntities {
                        project_id: project_id.clone(),
                        view_id: view_id.clone(),
                        instance_id: instance_id.clone(),
                        incarnation: incarnation.clone(),
                    };
                    let reclaim_key = reclaim_task.key();
                    let cleanup_key = cleanup_task.key();

                    if let (Some(r_run), Some(c_run)) = (
                        completed_run_id(tasks_by_key, &reclaim_key),
                        completed_run_id(tasks_by_key, &cleanup_key),
                    ) {
                        finished.insert(incarnation.clone());
                        to_ack.push((reclaim_key, r_run));
                        to_ack.push((cleanup_key, c_run));
                    } else {
                        active_barriers.insert(reclaim_key);
                        active_barriers.insert(cleanup_key);
                        self.lifecycle
                            .submit(reclaim_task, SubmitPolicy::Idempotent)
                            .await?;
                        self.lifecycle
                            .submit(cleanup_task, SubmitPolicy::Idempotent)
                            .await?;
                    }
                }
            }
        }

        if incarnations.is_empty() || !finished.is_empty() {
            let committed = self
                .cas_project_if_present(project_id, |project| {
                    let Some(ViewInstanceState::Disabling { incarnations }) =
                        get_instance_mut(project, view_id, instance_id)
                    else {
                        return (false, false);
                    };
                    let before = incarnations.len();
                    incarnations.retain(|e| !finished.contains(e.incarnation()));
                    let empty = incarnations.is_empty();
                    let changed = empty || incarnations.len() != before;
                    if empty {
                        remove_instance_and_prune(project, view_id, instance_id);
                    }
                    (changed, true)
                })
                .await?;
            if committed == Some(true) {
                for (key, run_id) in to_ack {
                    self.lifecycle.ack_terminal(&key, run_id).await?;
                }
            }
        }
        Ok(())
    }

    async fn cas_project_if_present<F, R>(
        &self,
        project_id: &str,
        mut mutate: F,
    ) -> Result<Option<R>, ControlPlaneError>
    where
        F: FnMut(&mut Project) -> (bool, R),
    {
        for _ in 0..=self.config.max_cas_retries {
            let Some(mut versioned) = self.projects.read_versioned(project_id).await? else {
                return Ok(None);
            };
            let (changed, result) = mutate(&mut versioned.state);
            if !changed {
                return Ok(Some(result));
            }
            match self
                .projects
                .write(&ConditionalWrite::Put {
                    expected: Some(versioned.revision),
                    state: versioned.state,
                })
                .await?
            {
                WriteOutcome::Success(_) => return Ok(Some(result)),
                WriteOutcome::Conflict => continue,
            }
        }
        Err(ControlPlaneError::CasRetriesExhausted {
            project_id: project_id.into(),
            retries: self.config.max_cas_retries,
        })
    }
}

fn extract_destination(value: Option<&serde_json::Value>) -> Option<Arc<str>> {
    value?
        .as_object()?
        .get("destination")?
        .as_str()
        .filter(|s| !s.is_empty())
        .map(Arc::from)
}

fn get_instance_mut<'a>(
    project: &'a mut Project,
    view_id: &str,
    instance_id: &str,
) -> Option<&'a mut ViewInstanceState> {
    project
        .views
        .get_mut(view_id)
        .and_then(|cfg| cfg.instances.get_mut(instance_id))
}

fn remove_instance_and_prune(project: &mut Project, view_id: &str, instance_id: &str) {
    if let Some(cfg) = project.views.get_mut(view_id) {
        cfg.instances.remove(instance_id);
        if cfg.instances.is_empty() {
            project.views.remove(view_id);
        }
    }
}

fn upgrade_cancelling_init(
    incarnations: &mut [DisablingIncarnation],
    incarnation: &Arc<str>,
    destination: &Arc<str>,
) -> bool {
    for entry in incarnations.iter_mut() {
        if let DisablingIncarnation::CancellingInit { incarnation: inc } = entry
            && inc == incarnation
        {
            *entry = DisablingIncarnation::Reclaiming {
                incarnation: incarnation.clone(),
                destination: destination.clone(),
            };
            return true;
        }
    }
    false
}

fn remove_cancelling_init(
    incarnations: &mut Vec<DisablingIncarnation>,
    incarnation: &Arc<str>,
) -> bool {
    let before = incarnations.len();
    incarnations.retain(|e| {
        !matches!(
            e,
            DisablingIncarnation::CancellingInit { incarnation: inc } if inc == incarnation
        )
    });
    incarnations.len() != before
}

fn has_reclaiming_incarnation(
    incarnations: &[DisablingIncarnation],
    incarnation: &Arc<str>,
) -> bool {
    incarnations.iter().any(|e| {
        matches!(
            e,
            DisablingIncarnation::Reclaiming { incarnation: inc, .. } if inc == incarnation
        )
    })
}

fn completed_run_id(
    tasks_by_key: &HashMap<LifecycleTaskKey, LifecycleTaskRecord>,
    key: &LifecycleTaskKey,
) -> Option<u64> {
    tasks_by_key
        .get(key)
        .filter(|rec| matches!(rec.state, LifecycleTaskState::Completed { .. }))
        .map(|rec| rec.run_id)
}

fn is_active_state(state: &LifecycleTaskState) -> bool {
    matches!(
        state,
        LifecycleTaskState::Pending { .. } | LifecycleTaskState::Running { .. }
    )
}

fn is_terminal_state(state: &LifecycleTaskState) -> bool {
    matches!(
        state,
        LifecycleTaskState::Completed { .. } | LifecycleTaskState::Cancelled { .. }
    )
}

fn is_cleanup_or_reclaim(kind: LifecycleTaskKind) -> bool {
    matches!(
        kind,
        LifecycleTaskKind::Reclaim
            | LifecycleTaskKind::CleanupViewIncarnationEntities
            | LifecycleTaskKind::CleanupProjectEntities
    )
}
