//! Lossless conversions between `ripple_views_proto::ripple::v1` and `ripple_views` domain types.

use ripple_views::{
    entities::{
        RecordFailureOutcome, ResolutionSettleOutcome, ResolutionTargetPage,
        ViewRefreshSettleOutcome,
    },
    model::{
        Bounds, EntityRef, ImpactContinuation, Metadata, RefreshDemand, Timestamp, ViewCoverage,
        ViewEntityRef,
    },
    tasks::{
        HeartbeatOutcome, LeaseFailure, LifecycleClaim, LifecycleError, LifecycleLeaseToken,
        LifecycleTask, LifecycleTaskKey, LifecycleTaskKind, RefreshBatchSettleOutcome,
        RefreshWorkItem, ResolutionBatchSettleOutcome, ResolutionLease, ResolutionWorkItem,
    },
};
use ripple_views_proto::ripple::v1 as proto;
use std::{collections::HashMap, sync::Arc};
use tonic::Status;

pub fn entity_ref_to_proto(e: &EntityRef) -> proto::EntityRef {
    proto::EntityRef {
        project_id: e.project_id.to_string(),
        entity_type: e.entity_type.to_string(),
        entity_id: e.entity_id.clone(),
    }
}

pub fn entity_ref_from_proto(e: proto::EntityRef) -> Result<EntityRef, String> {
    if e.project_id.is_empty() || e.entity_type.is_empty() || e.entity_id.is_empty() {
        return Err("EntityRef fields must not be empty".into());
    }
    Ok(EntityRef {
        project_id: Arc::from(e.project_id),
        entity_type: Arc::from(e.entity_type),
        entity_id: e.entity_id,
    })
}

pub fn view_entity_ref_to_proto(e: &ViewEntityRef) -> proto::ViewEntityRef {
    proto::ViewEntityRef {
        project_id: e.project_id.to_string(),
        view_id: e.view_id.to_string(),
        instance_id: e.instance_id.to_string(),
        incarnation: e.incarnation.to_string(),
        entity_id: e.entity_id.clone(),
    }
}

pub fn view_entity_ref_from_proto(e: proto::ViewEntityRef) -> Result<ViewEntityRef, String> {
    if e.project_id.is_empty()
        || e.view_id.is_empty()
        || e.instance_id.is_empty()
        || e.incarnation.is_empty()
        || e.entity_id.is_empty()
    {
        return Err("ViewEntityRef fields must not be empty".into());
    }
    Ok(ViewEntityRef {
        project_id: Arc::from(e.project_id),
        view_id: Arc::from(e.view_id),
        instance_id: Arc::from(e.instance_id),
        incarnation: Arc::from(e.incarnation),
        entity_id: e.entity_id,
    })
}

pub fn bounds_to_proto(b: Bounds) -> proto::Bounds {
    proto::Bounds {
        earliest_ms: b.earliest,
        latest_ms: b.latest,
    }
}

pub fn metadata_to_proto(meta: &Metadata) -> proto::Metadata {
    let keys = meta
        .iter()
        .map(|(key, entries)| proto::MetadataKeyEntries {
            key: key.to_owned(),
            entries: entries
                .iter()
                .map(|entry| proto::MetadataEntry {
                    timestamp_ms: entry.timestamp,
                    value_json: entry.value.to_string(),
                })
                .collect(),
        })
        .collect();
    proto::Metadata { keys }
}

pub fn resolution_item_to_proto(item: &ResolutionWorkItem) -> proto::ResolutionWorkItem {
    let continuations = item
        .continuations
        .iter()
        .map(|(cont, bounds)| proto::ContinuationBounds {
            continuation: Some(proto::ImpactContinuation {
                view_id: cont.view_id.to_string(),
                view_dependency_id: cont.view_dependency_id.to_string(),
            }),
            bounds: Some(bounds_to_proto(*bounds)),
        })
        .collect();
    proto::ResolutionWorkItem {
        entity: Some(entity_ref_to_proto(&item.entity)),
        captured_generation: item.captured_generation.clone(),
        continuations,
        metadata: (!item.metadata.is_empty()).then(|| metadata_to_proto(&item.metadata)),
        consecutive_failures: item.consecutive_failures,
    }
}

pub fn refresh_item_to_proto(item: &RefreshWorkItem) -> proto::RefreshWorkItem {
    proto::RefreshWorkItem {
        entity: Some(view_entity_ref_to_proto(&item.entity)),
        captured_generation: item.captured_generation.clone(),
        demand: Some(refresh_demand_to_proto(&item.demand)),
        coverage: item.coverage.map(view_coverage_to_proto),
        consecutive_failures: item.consecutive_failures,
    }
}

fn refresh_demand_to_proto(d: &RefreshDemand) -> proto::RefreshDemand {
    proto::RefreshDemand {
        bounds: Some(bounds_to_proto(d.bounds)),
        eligible_at_ms: d.eligible_at,
        metadata: (!d.metadata.is_empty()).then(|| metadata_to_proto(&d.metadata)),
    }
}

fn view_coverage_to_proto(c: ViewCoverage) -> proto::ViewCoverage {
    proto::ViewCoverage {
        covered_through_ms: c.covered_through,
    }
}

/// Build authoritative `ResolutionTargetPage`s from lean wire pages using the active `ResolutionLease`.
pub fn build_resolution_target_pages(
    lease: &ResolutionLease,
    pages: &[proto::ResolutionTargetPage],
) -> Result<Vec<ResolutionTargetPage>, String> {
    let by_id: HashMap<&str, &ResolutionWorkItem> = lease
        .items
        .iter()
        .map(|item| (item.entity.entity_id.as_str(), item))
        .collect();
    let mut out = Vec::with_capacity(pages.len());
    for page in pages {
        let Some(item) = by_id.get(page.source_entity_id.as_str()) else {
            return Err(format!(
                "source_entity_id {:?} is not part of active resolution lease",
                page.source_entity_id
            ));
        };
        out.push(ResolutionTargetPage {
            source: item.entity.clone(),
            relationship_id: lease.relationship_id.clone(),
            continuations: item.continuations.clone(),
            target_entity_ids: page.target_entity_ids.clone(),
        });
    }
    Ok(out)
}

pub type SettleOutcomes<K> = (Vec<(K, Timestamp)>, Vec<LeaseFailure<K>>);

pub fn parse_resolution_settle(
    msg: proto::SettleResolution,
) -> Result<SettleOutcomes<EntityRef>, String> {
    let mut completions = Vec::with_capacity(msg.completions.len());
    for c in msg.completions {
        let entity = c
            .entity
            .ok_or_else(|| "ResolutionCompletion missing entity".to_string())
            .and_then(entity_ref_from_proto)?;
        completions.push((entity, c.covered_through_ms));
    }
    let mut failures = Vec::with_capacity(msg.failures.len());
    for f in msg.failures {
        let entity = f
            .entity
            .ok_or_else(|| "ResolutionFailure missing entity".to_string())
            .and_then(entity_ref_from_proto)?;
        failures.push(LeaseFailure {
            entity,
            last_error: f.last_error,
        });
    }
    Ok((completions, failures))
}

pub fn parse_refresh_settle(
    msg: proto::SettleRefresh,
) -> Result<SettleOutcomes<ViewEntityRef>, String> {
    let mut completions = Vec::with_capacity(msg.completions.len());
    for c in msg.completions {
        let entity = c
            .entity
            .ok_or_else(|| "RefreshCompletion missing entity".to_string())
            .and_then(view_entity_ref_from_proto)?;
        completions.push((entity, c.covered_through_ms));
    }
    let mut failures = Vec::with_capacity(msg.failures.len());
    for f in msg.failures {
        let entity = f
            .entity
            .ok_or_else(|| "RefreshFailure missing entity".to_string())
            .and_then(view_entity_ref_from_proto)?;
        failures.push(LeaseFailure {
            entity,
            last_error: f.last_error,
        });
    }
    Ok((completions, failures))
}

pub fn resolution_settle_outcome_to_proto(
    lease_id: String,
    out: ResolutionBatchSettleOutcome,
) -> proto::ResolveSettled {
    let completions = out
        .completions
        .into_iter()
        .map(|(entity, outcome)| {
            let (status, remaining_pending_since_ms) = match outcome {
                ResolutionSettleOutcome::Settled => (proto::ResolutionSettleStatus::Settled, None),
                ResolutionSettleOutcome::PartiallyCovered {
                    remaining_pending_since,
                } => (
                    proto::ResolutionSettleStatus::PartiallyCovered,
                    Some(remaining_pending_since),
                ),
                ResolutionSettleOutcome::StaleGeneration => {
                    (proto::ResolutionSettleStatus::StaleGeneration, None)
                }
                ResolutionSettleOutcome::NotFound => {
                    (proto::ResolutionSettleStatus::NotFound, None)
                }
            };
            proto::ResolutionItemOutcome {
                entity: Some(entity_ref_to_proto(&entity)),
                status: status as i32,
                remaining_pending_since_ms,
            }
        })
        .collect();
    let failures = out
        .failures
        .into_iter()
        .map(|(entity, outcome)| {
            let (status, consecutive_failures, retry_after_ms) =
                failure_outcome_to_proto_parts(outcome);
            proto::ResolutionFailureOutcome {
                entity: Some(entity_ref_to_proto(&entity)),
                status: status as i32,
                consecutive_failures,
                retry_after_ms,
            }
        })
        .collect();
    proto::ResolveSettled {
        lease_id,
        completions,
        failures,
    }
}

pub fn refresh_settle_outcome_to_proto(
    lease_id: String,
    out: RefreshBatchSettleOutcome,
) -> proto::RefreshSettled {
    let completions = out
        .completions
        .into_iter()
        .map(|(entity, outcome)| {
            let (status, eligible_at_ms, remaining_pending_since_ms) = match outcome {
                ViewRefreshSettleOutcome::Settled => {
                    (proto::RefreshSettleStatus::Settled, None, None)
                }
                ViewRefreshSettleOutcome::PartiallyCovered {
                    eligible_at,
                    remaining_pending_since,
                } => (
                    proto::RefreshSettleStatus::PartiallyCovered,
                    Some(eligible_at),
                    Some(remaining_pending_since),
                ),
                ViewRefreshSettleOutcome::StaleGeneration => {
                    (proto::RefreshSettleStatus::StaleGeneration, None, None)
                }
                ViewRefreshSettleOutcome::NotFound => {
                    (proto::RefreshSettleStatus::NotFound, None, None)
                }
                ViewRefreshSettleOutcome::RetiredView => {
                    (proto::RefreshSettleStatus::RetiredView, None, None)
                }
            };
            proto::RefreshItemOutcome {
                entity: Some(view_entity_ref_to_proto(&entity)),
                status: status as i32,
                eligible_at_ms,
                remaining_pending_since_ms,
            }
        })
        .collect();
    let failures = out
        .failures
        .into_iter()
        .map(|(entity, outcome)| {
            let (status, consecutive_failures, retry_after_ms) =
                failure_outcome_to_proto_parts(outcome);
            proto::RefreshFailureOutcome {
                entity: Some(view_entity_ref_to_proto(&entity)),
                status: status as i32,
                consecutive_failures,
                retry_after_ms,
            }
        })
        .collect();
    proto::RefreshSettled {
        lease_id,
        completions,
        failures,
    }
}

fn failure_outcome_to_proto_parts(
    outcome: RecordFailureOutcome,
) -> (proto::FailureRecordStatus, Option<u32>, Option<u64>) {
    match outcome {
        RecordFailureOutcome::Recorded {
            consecutive_failures,
            retry_after,
        } => (
            proto::FailureRecordStatus::Recorded,
            Some(consecutive_failures),
            Some(retry_after),
        ),
        RecordFailureOutcome::StaleGeneration => {
            (proto::FailureRecordStatus::StaleGeneration, None, None)
        }
        RecordFailureOutcome::NoLongerPending => {
            (proto::FailureRecordStatus::NotPending, None, None)
        }
        RecordFailureOutcome::NotFound => (proto::FailureRecordStatus::NotFound, None, None),
    }
}

// ---------------------------------------------------------------------------
// External Lifecycle conversions
// ---------------------------------------------------------------------------

#[allow(clippy::result_large_err)]
pub fn parse_optional_json(raw: Option<&str>) -> Result<Option<serde_json::Value>, Status> {
    match raw {
        None => Ok(None),
        Some(s) => serde_json::from_str(s)
            .map(Some)
            .map_err(|e| Status::invalid_argument(format!("invalid JSON payload: {e}"))),
    }
}

#[allow(clippy::result_large_err)]
pub fn proto_token_to_domain(
    token: Option<proto::LifecycleLeaseToken>,
) -> Result<LifecycleLeaseToken, Status> {
    let token = token.ok_or_else(|| Status::invalid_argument("missing lifecycle lease token"))?;
    let key = token
        .key
        .ok_or_else(|| Status::invalid_argument("missing lifecycle task key"))?;
    let kind = match proto::ExternalLifecycleTaskKind::try_from(key.kind) {
        Ok(proto::ExternalLifecycleTaskKind::Initialize) => LifecycleTaskKind::Initialize,
        Ok(proto::ExternalLifecycleTaskKind::Backfill) => LifecycleTaskKind::Backfill,
        Ok(proto::ExternalLifecycleTaskKind::Reclaim) => LifecycleTaskKind::Reclaim,
        _ => {
            return Err(Status::invalid_argument(
                "invalid or non-external lifecycle task kind",
            ));
        }
    };
    if key.project_id.trim().is_empty()
        || key.view_id.trim().is_empty()
        || key.instance_id.trim().is_empty()
        || key.incarnation.trim().is_empty()
        || token.worker_id.trim().is_empty()
        || token.lease_id.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "lifecycle token fields must not be empty",
        ));
    }
    Ok(LifecycleLeaseToken {
        key: LifecycleTaskKey::for_incarnation(
            kind,
            Arc::from(key.project_id),
            Arc::from(key.view_id),
            Arc::from(key.instance_id),
            Arc::from(key.incarnation),
        ),
        worker_id: Arc::from(token.worker_id),
        run_id: token.run_id,
        attempt: token.attempt,
        lease_id: token.lease_id,
    })
}

#[allow(clippy::result_large_err)]
pub fn lifecycle_claim_to_proto(claim: LifecycleClaim) -> Result<proto::LifecycleClaim, Status> {
    let kind = match claim.token.key.kind {
        LifecycleTaskKind::Initialize => proto::ExternalLifecycleTaskKind::Initialize,
        LifecycleTaskKind::Backfill => proto::ExternalLifecycleTaskKind::Backfill,
        LifecycleTaskKind::Reclaim => proto::ExternalLifecycleTaskKind::Reclaim,
        _ => {
            return Err(Status::internal(
                "internal lifecycle task cannot be exposed over external gRPC",
            ));
        }
    };
    let key = proto::LifecycleTaskKey {
        kind: kind as i32,
        project_id: claim.token.key.project_id().to_string(),
        view_id: claim
            .token
            .key
            .view_id()
            .map(ToString::to_string)
            .unwrap_or_default(),
        instance_id: claim
            .token
            .key
            .instance_id()
            .map(ToString::to_string)
            .unwrap_or_default(),
        incarnation: claim
            .token
            .key
            .incarnation()
            .map(ToString::to_string)
            .unwrap_or_default(),
    };
    let token = proto::LifecycleLeaseToken {
        key: Some(key),
        worker_id: claim.token.worker_id.to_string(),
        run_id: claim.token.run_id,
        attempt: claim.token.attempt,
        lease_id: claim.token.lease_id,
    };
    let task_variant = match claim.task {
        LifecycleTask::InitializeViewIncarnation {
            project_id,
            view_id,
            instance_id,
            incarnation,
        } => proto::lifecycle_task::Task::Initialize(proto::InitializeViewIncarnationTask {
            project_id: project_id.to_string(),
            view_id: view_id.to_string(),
            instance_id: instance_id.to_string(),
            incarnation: incarnation.to_string(),
        }),
        LifecycleTask::BackfillViewIncarnation {
            project_id,
            view_id,
            instance_id,
            incarnation,
            destination,
        } => proto::lifecycle_task::Task::Backfill(proto::BackfillViewIncarnationTask {
            project_id: project_id.to_string(),
            view_id: view_id.to_string(),
            instance_id: instance_id.to_string(),
            incarnation: incarnation.to_string(),
            destination: destination.to_string(),
        }),
        LifecycleTask::ReclaimViewIncarnation {
            project_id,
            view_id,
            instance_id,
            incarnation,
            destination,
        } => proto::lifecycle_task::Task::Reclaim(proto::ReclaimViewIncarnationTask {
            project_id: project_id.to_string(),
            view_id: view_id.to_string(),
            instance_id: instance_id.to_string(),
            incarnation: incarnation.to_string(),
            destination: destination.to_string(),
        }),
        _ => {
            return Err(Status::internal(
                "internal lifecycle task cannot be exposed over external gRPC",
            ));
        }
    };
    Ok(proto::LifecycleClaim {
        token: Some(token),
        task: Some(proto::LifecycleTask {
            task: Some(task_variant),
        }),
        lease_expires_at_ms: claim.lease_expires_at.0,
        consecutive_failures: claim.consecutive_failures,
        checkpoint_json: claim.checkpoint.map(|v| v.to_string()),
    })
}

pub fn heartbeat_outcome_to_proto(outcome: HeartbeatOutcome) -> proto::HeartbeatLifecycleResponse {
    match outcome {
        HeartbeatOutcome::Renewed { lease_expires_at } => proto::HeartbeatLifecycleResponse {
            cancel_requested: false,
            lease_expires_at_ms: lease_expires_at.0,
        },
        HeartbeatOutcome::CancelRequested { lease_expires_at } => {
            proto::HeartbeatLifecycleResponse {
                cancel_requested: true,
                lease_expires_at_ms: lease_expires_at.0,
            }
        }
    }
}

pub fn map_lifecycle_error(err: LifecycleError) -> Status {
    match err {
        LifecycleError::LeaseLost => Status::failed_precondition(err.to_string()),
        LifecycleError::CheckpointTooLarge { .. } | LifecycleError::InvalidOutput { .. } => {
            Status::invalid_argument(err.to_string())
        }
        LifecycleError::Shutdown => Status::unavailable(err.to_string()),
        LifecycleError::Store(_) => Status::unavailable(err.to_string()),
        LifecycleError::Other { .. } => Status::internal(err.to_string()),
    }
}

#[allow(dead_code)]
fn _keep_continuation_import(_: ImpactContinuation) {}
