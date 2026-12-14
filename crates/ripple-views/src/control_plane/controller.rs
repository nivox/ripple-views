//! Pure `MutableProjectStore` CAS intent API (`ProjectLifecycleController`).
//!
//! Handlers validate against `CompiledCatalog`, perform CAS writes to `MutableProjectStore`,
//! and wake `LifecycleReconciler` via `Notify` without touching `LifecycleTaskCoordinator`
//! or entity stores directly.

use super::ControlPlaneError;
use crate::{
    config::{CompiledCatalogHandle, MutableProjectStore},
    entities::{GenerationGenerator, UuidGenerationGenerator},
    model::{
        DisablingIncarnation, IncarnationPhase, IncarnationState, Project, ProjectStatus,
        ProjectViewConfig, ViewInstanceState,
    },
    store::{ConditionalWrite, WriteOutcome},
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Notify;

pub const DEFAULT_MAX_CAS_RETRIES: usize = 16;

/// Outcome of `ProjectLifecycleController::disable_instance`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DisableInstanceOutcome {
    pub project: Project,
    /// `true` if the instance was already absent or `Disabled` (no state transition needed).
    pub already_disabled: bool,
}

/// Control-plane project and view-instance intent API backed solely by `MutableProjectStore`.
#[derive(Clone)]
pub struct ProjectLifecycleController {
    projects: Arc<dyn MutableProjectStore>,
    catalog: CompiledCatalogHandle,
    wake_reconciler: Arc<Notify>,
    generations: Arc<dyn GenerationGenerator>,
    max_cas_retries: usize,
}

impl ProjectLifecycleController {
    pub fn new(
        projects: Arc<dyn MutableProjectStore>,
        catalog: CompiledCatalogHandle,
        wake_reconciler: Arc<Notify>,
    ) -> Self {
        Self {
            projects,
            catalog,
            wake_reconciler,
            generations: Arc::new(UuidGenerationGenerator),
            max_cas_retries: DEFAULT_MAX_CAS_RETRIES,
        }
    }

    pub fn with_generations(mut self, generations: Arc<dyn GenerationGenerator>) -> Self {
        self.generations = generations;
        self
    }

    pub fn with_max_cas_retries(mut self, max_cas_retries: usize) -> Self {
        self.max_cas_retries = max_cas_retries;
        self
    }

    pub async fn create_project(&self, project_id: &str) -> Result<Project, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        let project = Project {
            id: Arc::from(project_id),
            status: ProjectStatus::Active,
            views: BTreeMap::new(),
        };
        match self
            .projects
            .write(&ConditionalWrite::Put {
                expected: None,
                state: project.clone(),
            })
            .await?
        {
            WriteOutcome::Success(_) => Ok(project),
            WriteOutcome::Conflict => {
                Err(ControlPlaneError::ProjectAlreadyExists(project_id.into()))
            }
        }
    }

    pub async fn get_project(
        &self,
        project_id: &str,
    ) -> Result<Option<Project>, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        Ok(self
            .projects
            .read_versioned(project_id)
            .await?
            .map(|v| v.state))
    }

    pub async fn list_projects(&self) -> Result<Vec<Project>, ControlPlaneError> {
        Ok(self
            .projects
            .list_projects()
            .await?
            .into_iter()
            .map(|v| v.state)
            .collect())
    }

    pub async fn delete_project(&self, project_id: &str) -> Result<Project, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        let (project, mutated) = self
            .cas_update_project(project_id, |project| {
                if project.is_deleting() {
                    return Ok(CasMutation::Noop);
                }
                let has_active_instance = project.views.values().any(|cfg| {
                    cfg.instances
                        .values()
                        .any(|state| !matches!(state, ViewInstanceState::Disabled))
                });
                if has_active_instance {
                    return Err(ControlPlaneError::Conflict(
                        "cannot delete project while non-disabled view instances exist".into(),
                    ));
                }
                project.status = ProjectStatus::Deleting;
                Ok(CasMutation::Write)
            })
            .await?;
        if mutated || project.is_deleting() {
            self.wake_reconciler.notify_one();
        }
        Ok(project)
    }

    pub async fn enable_instance(
        &self,
        project_id: &str,
        view_id: &str,
        instance_id: &str,
    ) -> Result<Project, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        validate_id("view_id", view_id)?;
        validate_id("instance_id", instance_id)?;
        self.ensure_view_exists(view_id)?;

        let incarnation: Arc<str> = Arc::from(self.generations.next_generation());
        let (project, _) = self
            .cas_update_project(project_id, |project| {
                ensure_project_active(project)?;
                let view_cfg = project
                    .views
                    .entry(Arc::from(view_id))
                    .or_insert_with(|| ProjectViewConfig {
                        instances: BTreeMap::new(),
                    });
                match view_cfg.instances.get(instance_id) {
                    None | Some(ViewInstanceState::Disabled) => {
                        view_cfg.instances.insert(
                            Arc::from(instance_id),
                            ViewInstanceState::Active {
                                current: IncarnationState {
                                    incarnation: incarnation.clone(),
                                    phase: IncarnationPhase::Initializing,
                                },
                            },
                        );
                        Ok(CasMutation::Write)
                    }
                    Some(other) => Err(ControlPlaneError::Conflict(format!(
                        "instance {instance_id:?} of view {view_id:?} cannot be enabled from state {other:?}"
                    ))),
                }
            })
            .await?;
        self.wake_reconciler.notify_one();
        Ok(project)
    }

    pub async fn migrate_instance(
        &self,
        project_id: &str,
        view_id: &str,
        instance_id: &str,
    ) -> Result<Project, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        validate_id("view_id", view_id)?;
        validate_id("instance_id", instance_id)?;
        self.ensure_view_exists(view_id)?;

        let (project, _) = self
            .cas_update_project(project_id, |project| {
                ensure_project_active(project)?;
                let Some(view_cfg) = project.views.get_mut(view_id) else {
                    return Err(ControlPlaneError::Conflict(format!(
                        "instance {instance_id:?} of view {view_id:?} is not Active(Ready)"
                    )));
                };
                let current = match view_cfg.instances.get(instance_id) {
                    Some(ViewInstanceState::Active { current })
                        if matches!(current.phase, IncarnationPhase::Ready { .. }) =>
                    {
                        current.clone()
                    }
                    _ => {
                        return Err(ControlPlaneError::Conflict(format!(
                            "instance {instance_id:?} of view {view_id:?} must be Active(Ready) to migrate"
                        )));
                    }
                };
                let mut target_inc: Arc<str> = Arc::from(self.generations.next_generation());
                while target_inc == current.incarnation {
                    target_inc = Arc::from(self.generations.next_generation());
                }
                view_cfg.instances.insert(
                    Arc::from(instance_id),
                    ViewInstanceState::Migrating {
                        current,
                        target: IncarnationState {
                            incarnation: target_inc,
                            phase: IncarnationPhase::Initializing,
                        },
                    },
                );
                Ok(CasMutation::Write)
            })
            .await?;
        self.wake_reconciler.notify_one();
        Ok(project)
    }

    pub async fn disable_instance(
        &self,
        project_id: &str,
        view_id: &str,
        instance_id: &str,
    ) -> Result<DisableInstanceOutcome, ControlPlaneError> {
        validate_id("project_id", project_id)?;
        validate_id("view_id", view_id)?;
        validate_id("instance_id", instance_id)?;

        let mut already_disabled = false;
        let (project, mutated) = self
            .cas_update_project(project_id, |project| {
                ensure_project_active(project)?;
                already_disabled = false;
                let Some(view_cfg) = project.views.get_mut(view_id) else {
                    already_disabled = true;
                    return Ok(CasMutation::Noop);
                };
                let next_incarnations = match view_cfg.instances.get(instance_id) {
                    None | Some(ViewInstanceState::Disabled) => {
                        already_disabled = true;
                        return Ok(CasMutation::Noop);
                    }
                    Some(ViewInstanceState::Disabling { .. }) => {
                        return Ok(CasMutation::Noop);
                    }
                    Some(ViewInstanceState::Active { current }) => {
                        vec![incarnation_to_disabling(current)]
                    }
                    Some(ViewInstanceState::Migrating { current, target }) => {
                        vec![
                            incarnation_to_disabling(current),
                            incarnation_to_disabling(target),
                        ]
                    }
                    Some(ViewInstanceState::FinalizingMigration { current, retired }) => {
                        vec![
                            incarnation_to_disabling(current),
                            incarnation_to_disabling(retired),
                        ]
                    }
                };
                view_cfg.instances.insert(
                    Arc::from(instance_id),
                    ViewInstanceState::Disabling {
                        incarnations: next_incarnations,
                    },
                );
                Ok(CasMutation::Write)
            })
            .await?;

        if mutated || !already_disabled {
            self.wake_reconciler.notify_one();
        }
        Ok(DisableInstanceOutcome {
            project,
            already_disabled,
        })
    }

    fn ensure_view_exists(&self, view_id: &str) -> Result<(), ControlPlaneError> {
        if self.catalog.current().view(view_id).is_some() {
            Ok(())
        } else {
            Err(ControlPlaneError::UnknownView(view_id.into()))
        }
    }

    async fn cas_update_project<F>(
        &self,
        project_id: &str,
        mut mutate: F,
    ) -> Result<(Project, bool), ControlPlaneError>
    where
        F: FnMut(&mut Project) -> Result<CasMutation, ControlPlaneError>,
    {
        for _ in 0..=self.max_cas_retries {
            let Some(mut versioned) = self.projects.read_versioned(project_id).await? else {
                return Err(ControlPlaneError::ProjectNotFound(project_id.into()));
            };
            match mutate(&mut versioned.state)? {
                CasMutation::Noop => return Ok((versioned.state, false)),
                CasMutation::Write => {
                    match self
                        .projects
                        .write(&ConditionalWrite::Put {
                            expected: Some(versioned.revision),
                            state: versioned.state.clone(),
                        })
                        .await?
                    {
                        WriteOutcome::Success(_) => return Ok((versioned.state, true)),
                        WriteOutcome::Conflict => continue,
                    }
                }
            }
        }
        Err(ControlPlaneError::CasRetriesExhausted {
            project_id: project_id.into(),
            retries: self.max_cas_retries,
        })
    }
}

enum CasMutation {
    Noop,
    Write,
}

fn validate_id(label: &str, value: &str) -> Result<(), ControlPlaneError> {
    if value.trim().is_empty() {
        Err(ControlPlaneError::InvalidInput(format!(
            "{label} must not be empty"
        )))
    } else {
        Ok(())
    }
}

fn ensure_project_active(project: &Project) -> Result<(), ControlPlaneError> {
    if project.is_deleting() {
        Err(ControlPlaneError::ProjectDeleting(project.id.to_string()))
    } else {
        Ok(())
    }
}

fn incarnation_to_disabling(inc: &IncarnationState) -> DisablingIncarnation {
    match &inc.phase {
        IncarnationPhase::Initializing => DisablingIncarnation::CancellingInit {
            incarnation: inc.incarnation.clone(),
        },
        IncarnationPhase::Refreshing { destination } | IncarnationPhase::Ready { destination } => {
            DisablingIncarnation::Reclaiming {
                incarnation: inc.incarnation.clone(),
                destination: destination.clone(),
            }
        }
    }
}
