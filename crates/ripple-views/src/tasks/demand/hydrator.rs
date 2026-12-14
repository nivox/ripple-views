//! Reusable `WorkHydrator` for reading and revalidating candidate entity batches
//! against `CompiledCatalog`, `ProjectStore`, and `SourceClock`.

use super::{
    DemandTaskCoordinatorDeps, DemandTaskCoordinatorError,
    lease::{RefreshWorkItem, ResolutionCapabilities, ResolutionWorkItem},
};
use crate::{
    config::{CompiledCatalog, CompiledCatalogHandle, ProjectStore, ResolvedProject},
    entities::{GcCandidate, GcCandidateObserver, PendingSchedule},
    model::{
        Bounds, EntityRef, ImpactContinuation, SourceClock, SourceEntityState, Timestamp,
        ViewEntityRef,
    },
    store::{SourceEntityStore, ViewEntityStore},
};
use std::{collections::BTreeMap, sync::Arc};

/// Validated resolution work item together with scheduling hints for remaining relationships.
#[derive(Clone, Debug)]
pub struct HydratedResolutionItem {
    pub work_item: ResolutionWorkItem,
    pub schedule: PendingSchedule,
    pub next_other_schedule: Option<PendingSchedule>,
    pub known_relationships: Vec<Arc<str>>,
}

/// Candidate entity rejected or deferred during resolution hydration.
#[derive(Clone, Debug)]
pub enum RejectedResolutionItem {
    NotPending {
        entity: EntityRef,
    },
    Deferred {
        entity: EntityRef,
        schedule: PendingSchedule,
        known_relationships: Vec<Arc<str>>,
    },
}

/// Result of hydrating a candidate batch of source entities for resolution.
#[derive(Clone, Debug)]
pub struct HydratedResolutionBatch {
    pub relationship_id: Option<Arc<str>>,
    pub chosen: Vec<HydratedResolutionItem>,
    pub rejected: Vec<RejectedResolutionItem>,
}

/// Candidate view entity rejected or deferred during refresh hydration.
#[derive(Clone, Debug)]
pub enum RejectedRefreshItem {
    NotPending {
        entity: ViewEntityRef,
    },
    Deferred {
        entity: ViewEntityRef,
        schedule: PendingSchedule,
    },
}

/// Result of hydrating a candidate batch of view entities for refresh.
#[derive(Clone, Debug)]
pub struct HydratedRefreshBatch {
    pub destination: Option<Arc<str>>,
    pub chosen: Vec<RefreshWorkItem>,
    pub rejected: Vec<RejectedRefreshItem>,
}

/// Shared batch reader and domain validator for key-based `DemandTaskCoordinator` implementations.
#[derive(Clone)]
pub struct WorkHydrator {
    catalog: CompiledCatalogHandle,
    projects: Arc<dyn ProjectStore>,
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    source_clock: Arc<dyn SourceClock>,
    gc_observer: Arc<dyn GcCandidateObserver>,
}

impl WorkHydrator {
    pub fn from_deps(deps: &DemandTaskCoordinatorDeps) -> Self {
        Self {
            catalog: deps.catalog.clone(),
            projects: deps.projects.clone(),
            sources: deps.sources.clone(),
            views: deps.views.clone(),
            source_clock: deps.source_clock.clone(),
            gc_observer: deps.gc_observer.clone(),
        }
    }

    /// Read `keys` from `SourceEntityStore`, revalidate active views/expansions and `eligible_at <= now`,
    /// select the earliest compatible `relationship_id`, and split out non-matching/deferred items.
    pub async fn hydrate_resolution_batch(
        &self,
        project_id: &Arc<str>,
        keys: &[EntityRef],
        caps: &ResolutionCapabilities,
    ) -> Result<HydratedResolutionBatch, DemandTaskCoordinatorError> {
        let read_results = self.sources.read_many(keys).await?;
        let catalog = self.catalog.current();
        let projects = self.projects.get_projects(&[project_id.as_ref()]).await?;
        let resolved_project = projects.get(project_id).map(|p| catalog.resolve_project(p));
        let now = self.source_clock.now();

        let mut by_rel: BTreeMap<Arc<str>, Vec<HydratedResolutionItem>> = BTreeMap::new();
        let mut rejected = Vec::new();
        let mut gc_candidates = Vec::new();
        let mut earliest_rel: Option<(PendingSchedule, Arc<str>)> = None;

        for (key, maybe_versioned) in read_results {
            let Some(versioned) = maybe_versioned else {
                rejected.push(RejectedResolutionItem::NotPending { entity: key });
                continue;
            };
            let (eval, has_retired) = evaluate_source_entity(
                key.clone(),
                versioned.state,
                &catalog,
                resolved_project.as_ref(),
                caps,
                now,
            );
            if has_retired {
                gc_candidates.push(GcCandidate::Source(key));
            }
            match eval {
                SourceEntityEval::Eligible {
                    relationship_id,
                    item,
                } => {
                    if earliest_rel
                        .as_ref()
                        .is_none_or(|(best_sk, _)| cmp_schedule(&item.schedule, best_sk).is_lt())
                    {
                        earliest_rel = Some((item.schedule, relationship_id.clone()));
                    }
                    by_rel.entry(relationship_id).or_default().push(item);
                }
                SourceEntityEval::Rejected(rej) => rejected.push(rej),
            }
        }

        if !gc_candidates.is_empty() {
            self.gc_observer.report_candidates(&gc_candidates);
        }

        if let Some((_, target_rel)) = earliest_rel {
            let chosen = by_rel.remove(&target_rel).unwrap_or_default();
            for (_, other_items) in by_rel {
                for item in other_items {
                    let schedule = min_schedule(item.next_other_schedule, item.schedule);
                    rejected.push(RejectedResolutionItem::Deferred {
                        entity: item.work_item.entity,
                        schedule,
                        known_relationships: item.known_relationships,
                    });
                }
            }
            Ok(HydratedResolutionBatch {
                relationship_id: Some(target_rel),
                chosen,
                rejected,
            })
        } else {
            Ok(HydratedResolutionBatch {
                relationship_id: None,
                chosen: Vec::new(),
                rejected,
            })
        }
    }

    /// Read `keys` from `ViewEntityStore`, revalidate incarnation tracking and `effective_eligible_at <= now`.
    pub async fn hydrate_refresh_batch(
        &self,
        project_id: &Arc<str>,
        view_id: &Arc<str>,
        instance_id: &Arc<str>,
        incarnation: &Arc<str>,
        keys: &[ViewEntityRef],
    ) -> Result<HydratedRefreshBatch, DemandTaskCoordinatorError> {
        let read_results = self.views.read_many(keys).await?;
        let catalog = self.catalog.current();
        let projects = self.projects.get_projects(&[project_id.as_ref()]).await?;
        let resolved_project = projects.get(project_id).map(|p| catalog.resolve_project(p));
        let now = self.source_clock.now();

        let destination = if catalog.view(view_id).is_some() {
            resolved_project
                .as_ref()
                .and_then(|rp| {
                    rp.tracked_incarnation_destination(view_id, instance_id, incarnation)
                })
                .cloned()
        } else {
            None
        };

        let mut chosen = Vec::new();
        let mut rejected = Vec::new();
        let mut gc_candidates = Vec::new();

        for (key, maybe_versioned) in read_results {
            if destination.is_none() {
                if maybe_versioned.is_some() {
                    gc_candidates.push(GcCandidate::View(key.clone()));
                }
                rejected.push(RejectedRefreshItem::NotPending { entity: key });
                continue;
            }
            let Some(versioned) = maybe_versioned else {
                rejected.push(RejectedRefreshItem::NotPending { entity: key });
                continue;
            };
            let state = versioned.state;
            let Some(demand) = state.pending_demand().cloned() else {
                rejected.push(RejectedRefreshItem::NotPending { entity: key });
                continue;
            };
            let effective_elig = demand.effective_eligible_at();
            if effective_elig > now {
                rejected.push(RejectedRefreshItem::Deferred {
                    entity: key,
                    schedule: PendingSchedule {
                        eligible_at: effective_elig,
                        pending_since: demand.bounds.earliest,
                    },
                });
                continue;
            }
            let consecutive_failures = demand
                .failure
                .as_ref()
                .map_or(0, |f| f.consecutive_failures);
            let coverage = state.coverage();
            chosen.push(RefreshWorkItem {
                entity: key,
                captured_generation: state.generation,
                demand,
                coverage,
                consecutive_failures,
            });
        }

        if !gc_candidates.is_empty() {
            self.gc_observer.report_candidates(&gc_candidates);
        }

        Ok(HydratedRefreshBatch {
            destination,
            chosen,
            rejected,
        })
    }
}

enum SourceEntityEval {
    Eligible {
        relationship_id: Arc<str>,
        item: HydratedResolutionItem,
    },
    Rejected(RejectedResolutionItem),
}

fn active_continuations_for_rel(
    impact: &crate::model::ImpactDemand,
    rel_id: &str,
    catalog: &CompiledCatalog,
    resolved_project: Option<&ResolvedProject<'_>>,
) -> (BTreeMap<ImpactContinuation, Bounds>, bool) {
    let mut active = BTreeMap::new();
    let mut has_retired = false;
    for (cont, bounds) in &impact.pending {
        let is_active = resolved_project.is_some_and(|rp| rp.is_view_active(&cont.view_id))
            && catalog
                .expand(&cont.view_id, &cont.view_dependency_id, rel_id)
                .is_some();
        if is_active {
            active.insert(cont.clone(), *bounds);
        } else {
            has_retired = true;
        }
    }
    (active, has_retired)
}

struct EligibleMatch {
    schedule: PendingSchedule,
    relationship_id: Arc<str>,
    continuations: BTreeMap<ImpactContinuation, Bounds>,
    consecutive_failures: u32,
}

fn evaluate_source_entity(
    key: EntityRef,
    state: SourceEntityState,
    catalog: &CompiledCatalog,
    resolved_project: Option<&ResolvedProject<'_>>,
    caps: &ResolutionCapabilities,
    now: Timestamp,
) -> (SourceEntityEval, bool) {
    let mut active_rels: Vec<(Arc<str>, PendingSchedule)> = Vec::new();
    let mut eligible_matches: Vec<EligibleMatch> = Vec::new();
    let mut other_min_sk: Option<PendingSchedule> = None;
    let mut has_retired = false;

    for (rel_id, impact) in &state.impacts {
        if !impact.has_pending() {
            continue;
        }
        let (Some(elig), Some(ps)) = (impact.eligible_at(), impact.pending_since()) else {
            continue;
        };
        let (active_conts, rel_retired) =
            active_continuations_for_rel(impact, rel_id, catalog, resolved_project);
        has_retired |= rel_retired;
        if active_conts.is_empty() {
            continue;
        }

        let sk = PendingSchedule {
            eligible_at: elig,
            pending_since: ps,
        };
        active_rels.push((rel_id.clone(), sk));

        let matches_cap = caps
            .relationship_ids
            .as_ref()
            .is_none_or(|allowed| allowed.contains(rel_id));

        if matches_cap && elig <= now {
            let failures = impact
                .failure
                .as_ref()
                .map_or(0, |f| f.consecutive_failures);
            eligible_matches.push(EligibleMatch {
                schedule: sk,
                relationship_id: rel_id.clone(),
                continuations: active_conts,
                consecutive_failures: failures,
            });
        } else {
            other_min_sk = Some(min_schedule(other_min_sk, sk));
        }
    }

    let known_rels: Vec<Arc<str>> = active_rels.iter().map(|(r, _)| r.clone()).collect();

    if let Some(best) = eligible_matches.into_iter().min_by(|a, b| {
        cmp_schedule(&a.schedule, &b.schedule)
            .then_with(|| a.relationship_id.cmp(&b.relationship_id))
    }) {
        let next_other_schedule =
            min_other_active_schedule(&active_rels, &best.relationship_id, other_min_sk);
        let work_item = ResolutionWorkItem {
            entity: key,
            captured_generation: state.generation,
            continuations: best.continuations,
            metadata: state.metadata,
            consecutive_failures: best.consecutive_failures,
        };
        return (
            SourceEntityEval::Eligible {
                relationship_id: best.relationship_id,
                item: HydratedResolutionItem {
                    work_item,
                    schedule: best.schedule,
                    next_other_schedule,
                    known_relationships: known_rels,
                },
            },
            has_retired,
        );
    }

    let eval = match other_min_sk {
        Some(schedule) => SourceEntityEval::Rejected(RejectedResolutionItem::Deferred {
            entity: key,
            schedule,
            known_relationships: known_rels,
        }),
        None => SourceEntityEval::Rejected(RejectedResolutionItem::NotPending { entity: key }),
    };
    (eval, has_retired)
}

fn min_other_active_schedule(
    active_rels: &[(Arc<str>, PendingSchedule)],
    excluded_rel: &str,
    mut min_sk: Option<PendingSchedule>,
) -> Option<PendingSchedule> {
    for (other_rel, sk) in active_rels {
        if other_rel.as_ref() != excluded_rel {
            min_sk = Some(min_schedule(min_sk, *sk));
        }
    }
    min_sk
}

fn cmp_schedule(a: &PendingSchedule, b: &PendingSchedule) -> std::cmp::Ordering {
    a.eligible_at
        .cmp(&b.eligible_at)
        .then_with(|| a.pending_since.cmp(&b.pending_since))
}

fn min_schedule(prev: Option<PendingSchedule>, next: PendingSchedule) -> PendingSchedule {
    match prev {
        Some(p) if cmp_schedule(&p, &next).is_le() => p,
        _ => next,
    }
}
