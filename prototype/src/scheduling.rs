//! Admission planning: discovery, eligibility, selected validation, and packing.
//! Plans carry tentative policy state; the owner commits it after installing work.
mod policy;

use crate::{
    CoordinationStore, Error, Result,
    engine::MAX_ACTIVE_TASKS,
    model::*,
    observations::{self, Admission, add},
    source_tracking::{SourceTracker, SourceWatch},
};
use policy::AdmissionPolicy;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use uuid::Uuid;

const DISCOVERY_WINDOW: usize = 256;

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

pub(crate) fn group_key(task: &Task) -> Result<GroupKey> {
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

#[derive(Clone)]
pub(crate) struct DiscoveryCache {
    pub(crate) store: Arc<crate::cache::ProfiledStore>,
    pub(crate) handle: crate::cache::CacheHandle,
    pub(crate) profile: Arc<crate::pending_cache::UnassignedPending>,
}

#[derive(Clone)]
pub(crate) struct Scheduler {
    policy: AdmissionPolicy,
    cursor: Option<String>,
    pub(crate) cache: Option<DiscoveryCache>,
}

/// Read-only execution view. Planning cannot install or settle task state or
/// append to the journal. The shared fence stops decisions after append failure.
pub(crate) struct AdmissionContext<'a> {
    pub(crate) configuration: &'a Configuration,
    pub(crate) store: &'a dyn CoordinationStore,
    pub(crate) occupied: Vec<&'a Task>,
    pub(crate) source_tracker: Option<&'a Arc<SourceTracker>>,
    pub(crate) fence: &'a AtomicBool,
}

pub(crate) struct PlannedBatch {
    pub(crate) batch: TaskBatch,
    policy_after: AdmissionPolicy,
}

impl PlannedBatch {
    pub(crate) fn into_parts(self) -> (TaskBatch, AdmissionPolicy) {
        (self.batch, self.policy_after)
    }
}

pub(crate) struct AdmissionBudget {
    pub(crate) max_batches: usize,
    pub(crate) max_inputs: usize,
    pub(crate) max_bytes: usize,
    pub(crate) total_bytes: usize,
}

impl Scheduler {
    pub(crate) fn new(policy: SchedulingPolicy) -> Self {
        Self {
            policy: AdmissionPolicy::new(policy),
            cursor: None,
            cache: None,
        }
    }

    pub(crate) fn reset_discovery(&mut self) {
        self.cursor = None;
    }

    pub(crate) fn commit_policy(&mut self, policy: AdmissionPolicy) {
        self.policy = policy;
    }

    pub(crate) async fn plan(
        &mut self,
        context: AdmissionContext<'_>,
        now: Timestamp,
        budget: AdmissionBudget,
        watches: &mut BTreeMap<EntityRef, SourceWatch>,
        report: &mut Option<Admission>,
    ) -> Result<Vec<PlannedBatch>> {
        Planner {
            scheduler: self,
            context,
            watches,
        }
        .plan(
            now,
            budget.max_batches,
            budget.max_inputs,
            budget.max_bytes,
            budget.total_bytes,
            report,
        )
        .await
    }

    pub(crate) async fn observed_scan(
        &self,
        store: &dyn CoordinationStore,
        after: Option<&str>,
        limit: usize,
        purpose: &'static str,
        mut report: Option<&mut Admission>,
    ) -> Result<Vec<EntityState>> {
        let started = observations::active().map(|o| o.now());
        let result = if purpose == "admission"
            && let Some(cache) = &self.cache
        {
            cache
                .store
                .scan_with_profile(&cache.handle, None, limit)
                .await
        } else {
            store.scan_pending(after, limit).await
        };
        if let Some(o) = observations::active() {
            let rows = result.as_ref().map_or(0, Vec::len);
            let duration = o.now() - started.unwrap();
            o.count(
                if purpose == "admission" {
                    "admission_scan_calls"
                } else {
                    "idle_scan_calls"
                },
                1,
            );
            o.count(
                if purpose == "admission" {
                    "admission_scan_rows"
                } else {
                    "idle_scan_rows"
                },
                rows as u64,
            );
            o.count(
                if rows == 0 {
                    "empty_scan_calls"
                } else {
                    "nonempty_scan_calls"
                },
                1,
            );
            o.span("scan_ns", duration);
            let scan = serde_json::json!({"context":observations::context(),"purpose":purpose,
                "start_ns":started,"end_ns":o.now(),"rows":rows,"after":after,
                "last_returned":result.as_ref().ok().and_then(|r|r.last()).map(|r|r.entity.key()),
                "failed":result.is_err()});
            if let Some(report) = &mut report {
                report.scans.push(scan.clone());
            }
            o.event(
                "scan",
                o.sampled(observations::context().refill) || duration >= 200_000_000,
                || scan,
            );
        }
        result
    }
}

struct Planner<'a> {
    scheduler: &'a mut Scheduler,
    context: AdmissionContext<'a>,
    watches: &'a mut BTreeMap<EntityRef, SourceWatch>,
}

impl Planner<'_> {
    fn ready(&self) -> Result<()> {
        if self.context.fence.load(Ordering::SeqCst) {
            invalid("engine requires reopen after interrupted or failed journal append")
        } else {
            Ok(())
        }
    }

    async fn discover_candidates(
        &mut self,
        now: Timestamp,
        report: &mut Option<Admission>,
    ) -> Result<Vec<Task>> {
        self.ready()?;
        let capacity = MAX_ACTIVE_TASKS;
        if let Some(cache) = &self.scheduler.cache {
            cache
                .profile
                .update(now, self.context.occupied.iter().copied());
            cache.handle.refresh();
            self.scheduler.cursor = None;
        }
        let mut states = self
            .scheduler
            .observed_scan(
                self.context.store,
                self.scheduler.cursor.as_deref(),
                DISCOVERY_WINDOW,
                "admission",
                report.as_mut(),
            )
            .await?;
        if states.is_empty() && self.scheduler.cursor.is_some() {
            self.scheduler.cursor = None;
            add(report, "cursor_wraps", 1);
            if let Some(o) = observations::active() {
                o.cursor_wrap();
            }
            states = self
                .scheduler
                .observed_scan(
                    self.context.store,
                    None,
                    DISCOVERY_WINDOW,
                    "admission",
                    report.as_mut(),
                )
                .await?;
        }
        if states.is_empty() {
            self.scheduler.cursor = None;
            return Ok(Vec::new());
        }
        let mut tasks = Vec::new();
        for candidate in states {
            add(report, "discovery_processed_rows", 1);
            let discovered = self.candidates_from_state(&candidate, now, report, false)?;
            add(
                report,
                "discovery_candidate_cap_excluded",
                discovered.len().saturating_sub(capacity - tasks.len()),
            );
            tasks.extend(discovered.into_iter().take(capacity - tasks.len()));
            if self.scheduler.cache.is_none() {
                self.scheduler.cursor = Some(candidate.entity.key());
            }
            add(report, "cursor_advances", 1);
            if tasks.len() == capacity {
                break;
            }
        }
        Ok(tasks)
    }

    // Discovery values are provisional hints. Only selected entities are read
    // authoritatively before their inputs become live execution responsibilities.
    fn candidates_from_state(
        &self,
        state: &EntityState,
        now: Timestamp,
        report: &mut Option<Admission>,
        validation: bool,
    ) -> Result<Vec<Task>> {
        let project = self
            .context
            .configuration
            .projects
            .iter()
            .find(|p| {
                p.id == state.entity.project_id && p.incarnation_id == state.entity.incarnation_id
            })
            .ok_or_else(|| Error::Invalid("unknown project or incarnation".into()))?;
        let mut kinds = Vec::new();
        for rule in &self.context.configuration.rules {
            let Some(demand) = state.impacts.get(&rule.id) else {
                continue;
            };
            if let Some(bounds) = demand.bounds {
                add(
                    report,
                    if validation {
                        "validation_slots"
                    } else {
                        "discovery_slots"
                    },
                    1,
                );
                kinds.push((
                    bounds.earliest,
                    bounds,
                    WorkKind::Resolve {
                        rule: rule.clone(),
                        revision: demand.revision,
                        subscriptions: demand.subscriptions.clone(),
                    },
                ));
            }
        }
        for subscription in &project.subscriptions {
            let Some(demand) = state.refreshes.get(&subscription.id) else {
                continue;
            };
            if let Some(bounds) = demand.bounds {
                add(
                    report,
                    if validation {
                        "validation_slots"
                    } else {
                        "discovery_slots"
                    },
                    1,
                );
                let eligible_at = bounds
                    .latest
                    .saturating_add(subscription.view.stability_period)
                    .min(
                        bounds
                            .earliest
                            .saturating_add(subscription.view.max_latency),
                    );
                if eligible_at <= now {
                    kinds.push((
                        eligible_at,
                        bounds,
                        WorkKind::Refresh {
                            subscription: subscription.clone(),
                        },
                    ));
                } else {
                    add(
                        report,
                        if validation {
                            "validation_ineligible"
                        } else {
                            "discovery_ineligible"
                        },
                        1,
                    );
                }
            }
        }
        kinds.sort_by_key(|(eligible_at, _, _)| *eligible_at);
        let mut tasks = Vec::new();
        for (eligible_at, bounds, kind) in kinds {
            let occupied = self.context.occupied.iter().any(|task| {
                task.entity == state.entity
                    && task.record_lifetime == state.version.lifetime
                    && task.kind.same_slot(&kind)
            });
            if !validation && let Some(o) = observations::active() {
                o.visit(state, &kind, bounds.latest, occupied);
            }
            if occupied {
                add(
                    report,
                    if validation {
                        "validation_occupied"
                    } else {
                        "discovery_occupied"
                    },
                    1,
                );
                continue;
            }
            add(
                report,
                if validation {
                    "validation_candidates"
                } else {
                    "discovery_candidates"
                },
                1,
            );
            let task = Task {
                id: Uuid::new_v4().to_string(),
                entity: state.entity.clone(),
                record_lifetime: state.version.lifetime.clone(),
                bounds,
                metadata: state.metadata.clone(),
                kind,
                created_at: now,
                eligible_at,
            };
            if let Some(o) = observations::active() {
                o.task(
                    if validation {
                        "validated"
                    } else {
                        "discovered"
                    },
                    &task,
                );
            }
            tasks.push(task);
            if tasks.len() == MAX_ACTIVE_TASKS {
                break;
            }
        }
        Ok(tasks)
    }

    async fn plan(
        &mut self,
        now: Timestamp,
        max_batches: usize,
        max_inputs: usize,
        max_bytes: usize,
        mut total_bytes: usize,
        report: &mut Option<Admission>,
    ) -> Result<Vec<PlannedBatch>> {
        let mut capacity = MAX_ACTIVE_TASKS.saturating_sub(self.context.occupied.len());
        if capacity == 0 || max_batches == 0 {
            if let Some(report) = report {
                report.limit = "input_or_task_capacity";
            }
            return Ok(Vec::new());
        }
        // Lookahead is independent of free input slots: a tight capacity limit
        // must not force selection of whichever class occurs first by row key.
        let mut candidates = Candidates::new();
        for task in self.discover_candidates(now, report).await? {
            candidates.entry(group_key(&task)?).or_default().push(task);
        }
        for inputs in candidates.values_mut() {
            inputs.sort_by(|a, b| {
                (a.bounds.earliest, &a.entity).cmp(&(b.bounds.earliest, &b.entity))
            });
        }
        let byte_limit = max_bytes;
        let mut policy = self.scheduler.policy.clone();
        let mut plans = Vec::new();
        let mut validated = BTreeSet::new();
        while plans.len() < max_batches && capacity > 0 {
            let Some(key) = policy.select(&candidates, now) else {
                break;
            };
            let empty_bytes = serde_json::to_vec(&TaskBatch {
                id: Uuid::nil().to_string(),
                inputs: Vec::new(),
            })?
            .len();
            let mut provisional_bytes = empty_bytes;
            let mut provisional_count = 0;
            for task in candidates[&key].iter().take(max_inputs.min(capacity)) {
                let next = provisional_bytes
                    .saturating_add(serde_json::to_vec(task)?.len())
                    .saturating_add(usize::from(provisional_count > 0));
                if provisional_count > 0 && (next > byte_limit || next > total_bytes) {
                    break;
                }
                if next > total_bytes && next <= byte_limit {
                    if let Some(report) = report {
                        report.limit = "ready_bytes";
                    }
                    add(
                        report,
                        "packing_remaining_candidates",
                        candidates.values().map(Vec::len).sum(),
                    );
                    return Ok(plans);
                }
                provisional_count += 1;
                provisional_bytes = next;
                if next > byte_limit {
                    break;
                }
            }
            let entities: Vec<_> = candidates[&key]
                .iter()
                .take(provisional_count)
                .filter(|input| !validated.contains(&input.entity))
                .map(|input| input.entity.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            if !entities.is_empty() {
                if let Some(tracker) = &self.context.source_tracker {
                    for entity in &entities {
                        self.watches
                            .entry(entity.clone())
                            .or_insert_with(|| tracker.watch(entity));
                    }
                }
                add(report, "validation_entities", entities.len());
                let records = self.read_selected(&entities).await?;
                self.ready()?;
                if records.len() != entities.len() {
                    return invalid("multi_get returned invalid result count");
                }
                let selected: BTreeSet<_> = entities.iter().cloned().collect();
                let previous: Vec<_> = if report.is_some() {
                    candidates
                        .values()
                        .flatten()
                        .filter(|input| selected.contains(&input.entity))
                        .cloned()
                        .collect()
                } else {
                    Vec::new()
                };
                add(report, "validation_replaced_provisional", previous.len());
                candidates.retain(|_, inputs| {
                    inputs.retain(|input| !selected.contains(&input.entity));
                    !inputs.is_empty()
                });
                let mut count: usize = candidates.values().map(Vec::len).sum();
                for (entity, record) in entities.into_iter().zip(records) {
                    validated.insert(entity.clone());
                    if let Some(record) = record {
                        if record.entity != entity {
                            return invalid("multi_get returned an unrelated entity");
                        }
                        let fresh = self.candidates_from_state(&record, now, report, true)?;
                        add(
                            report,
                            "validation_stale_or_missing",
                            previous
                                .iter()
                                .filter(|old| {
                                    old.entity == entity
                                        && !fresh.iter().any(|new| {
                                            new.record_lifetime == old.record_lifetime
                                                && new.kind == old.kind
                                                && new.bounds == old.bounds
                                                && new.metadata == old.metadata
                                        })
                                })
                                .count(),
                        );
                        for task in fresh {
                            if count == MAX_ACTIVE_TASKS {
                                break;
                            }
                            candidates.entry(group_key(&task)?).or_default().push(task);
                            count += 1;
                        }
                    } else {
                        add(report, "validation_missing_entities", 1);
                        add(
                            report,
                            "validation_stale_or_missing",
                            previous.iter().filter(|old| old.entity == entity).count(),
                        );
                    }
                }
                for inputs in candidates.values_mut() {
                    inputs.sort_by(|a, b| {
                        (a.bounds.earliest, &a.entity).cmp(&(b.bounds.earliest, &b.entity))
                    });
                }
                // Recompute policy selection after changed priorities, missing
                // demand or new eligibility; an entity is validated once per call.
                continue;
            }
            let inputs = candidates.get_mut(&key).expect("selected group");
            let mut batch = TaskBatch {
                id: Uuid::new_v4().to_string(),
                inputs: Vec::new(),
            };
            let mut bytes = serde_json::to_vec(&batch)?.len();
            let mut take = 0;
            for task in inputs.iter().take(max_inputs.min(capacity)) {
                let next = bytes
                    .saturating_add(serde_json::to_vec(task)?.len())
                    .saturating_add(usize::from(take > 0));
                if next > byte_limit {
                    if take == 0 {
                        return invalid("one frozen task input cannot fit the batch byte limit");
                    }
                    break;
                }
                if next > total_bytes {
                    if take == 0 {
                        if let Some(report) = report {
                            report.limit = "ready_bytes";
                        }
                        add(
                            report,
                            "packing_remaining_candidates",
                            candidates.values().map(Vec::len).sum(),
                        );
                        return Ok(plans);
                    }
                    break;
                }
                bytes = next;
                take += 1;
            }
            batch.inputs.extend(inputs.drain(..take));
            add(report, "planned_inputs", take);
            add(report, "planned_tasks", 1);
            total_bytes -= bytes;
            capacity -= take;
            if inputs.is_empty() {
                candidates.remove(&key);
            }
            policy.admitted(key);
            plans.push(PlannedBatch {
                batch,
                policy_after: policy.clone(),
            });
        }
        add(
            report,
            "packing_remaining_candidates",
            candidates.values().map(Vec::len).sum(),
        );
        if let Some(report) = report {
            if capacity == 0 {
                report.limit = "live_input_capacity";
            } else if plans.len() == max_batches {
                report.limit = "task_target";
            }
        }
        Ok(plans)
    }

    async fn read_selected(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        let mut pending = vec![entities];
        let mut records = Vec::with_capacity(entities.len());
        while let Some(keys) = pending.pop() {
            if let Some(o) = observations::active() {
                o.count("validation_read_calls", 1);
                o.count("validation_read_items", keys.len() as u64);
            }
            match self.context.store.multi_get(keys).await {
                Err(Error::ReadBatchTooLarge) if keys.len() > 1 => {
                    let (left, right) = keys.split_at(keys.len() / 2);
                    pending.push(right);
                    pending.push(left);
                }
                result => {
                    let values = result?;
                    if values.len() != keys.len()
                        || keys.iter().zip(&values).any(|(key, value)| {
                            value.as_ref().is_some_and(|record| &record.entity != key)
                        })
                    {
                        return invalid("multi_get returned invalid identities or count");
                    }
                    records.extend(values);
                }
            }
            self.ready()?;
        }
        Ok(records)
    }
}

fn invalid<T>(message: &str) -> Result<T> {
    Err(Error::Invalid(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Engine,
        scenario::{commerce_configuration, commerce_entity},
        storage::SqliteStore,
    };

    async fn plan_one(
        scheduler: &mut Scheduler,
        store: &dyn CoordinationStore,
        configuration: &Configuration,
    ) -> PlannedBatch {
        scheduler
            .plan(
                AdmissionContext {
                    configuration,
                    store,
                    occupied: Vec::new(),
                    source_tracker: None,
                    fence: &AtomicBool::new(false),
                },
                100,
                AdmissionBudget {
                    max_batches: 1,
                    max_inputs: 1,
                    max_bytes: 1024 * 1024,
                    total_bytes: 1024 * 1024,
                },
                &mut BTreeMap::new(),
                &mut None,
            )
            .await
            .unwrap()
            .remove(0)
    }

    #[tokio::test]
    async fn discarded_plan_preserves_policy_and_durable_demand() {
        let mut configuration = commerce_configuration();
        configuration.projects[0].id = "A".into();
        for subscription in &mut configuration.projects[0].subscriptions {
            subscription.view.stability_period = 0;
        }
        let mut second = configuration.projects[0].clone();
        second.id = "B".into();
        configuration.projects.push(second);
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        let mut owner = Engine::open_ephemeral(store.clone(), configuration.clone())
            .await
            .unwrap();
        for project in ["A", "B"] {
            let mut entity = commerce_entity("Product", "1");
            entity.project_id = project.into();
            owner
                .ingest(Change {
                    entity,
                    changed_at: 1,
                    metadata: Metadata::new(),
                })
                .await
                .unwrap();
        }
        let before = store.scan(None, 10).await.unwrap();
        let mut scheduler = Scheduler::new(SchedulingPolicy::RoundRobin);
        let discarded = plan_one(&mut scheduler, store.as_ref(), &configuration).await;
        assert_eq!(discarded.batch.inputs[0].entity.project_id, "A");
        drop(discarded);
        let installed = plan_one(&mut scheduler, store.as_ref(), &configuration).await;
        assert_eq!(installed.batch.inputs[0].entity.project_id, "A");
        scheduler.commit_policy(installed.into_parts().1);
        let next = plan_one(&mut scheduler, store.as_ref(), &configuration).await;
        assert_eq!(next.batch.inputs[0].entity.project_id, "B");
        assert_eq!(store.scan(None, 10).await.unwrap(), before);
        assert_eq!(owner.active_task_count(), 0);
    }
}
