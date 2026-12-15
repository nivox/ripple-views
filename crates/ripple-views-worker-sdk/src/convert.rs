//! Lossless conversions between `ripple_views_proto::ripple::v1` and SDK types.

use crate::{
    error::WorkerError,
    types::{
        Bounds, EntityRef, ImpactContinuation, Metadata, RefreshBatch, RefreshDemand,
        RefreshWorkItem, ResolutionBatch, ResolutionTargetPage, ResolutionWorkItem, ViewCoverage,
        ViewEntityRef,
    },
};
use ripple_views_proto::ripple::v1 as proto;
use ripple_views_types::MetadataLimits;
use std::{collections::BTreeMap, sync::Arc};

pub fn entity_ref_from_proto(e: proto::EntityRef) -> Result<EntityRef, WorkerError> {
    if e.project_id.is_empty() || e.entity_type.is_empty() || e.entity_id.is_empty() {
        return Err(WorkerError::Protocol(
            "EntityRef fields must not be empty".into(),
        ));
    }
    Ok(EntityRef {
        project_id: Arc::from(e.project_id),
        entity_type: Arc::from(e.entity_type),
        entity_id: e.entity_id,
    })
}

pub fn entity_ref_to_proto(e: &EntityRef) -> proto::EntityRef {
    proto::EntityRef {
        project_id: e.project_id.to_string(),
        entity_type: e.entity_type.to_string(),
        entity_id: e.entity_id.clone(),
    }
}

pub fn view_entity_ref_from_proto(e: proto::ViewEntityRef) -> Result<ViewEntityRef, WorkerError> {
    if e.project_id.is_empty()
        || e.view_id.is_empty()
        || e.instance_id.is_empty()
        || e.incarnation.is_empty()
        || e.entity_id.is_empty()
    {
        return Err(WorkerError::Protocol(
            "ViewEntityRef fields must not be empty".into(),
        ));
    }
    Ok(ViewEntityRef {
        project_id: Arc::from(e.project_id),
        view_id: Arc::from(e.view_id),
        instance_id: Arc::from(e.instance_id),
        incarnation: Arc::from(e.incarnation),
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

pub fn bounds_from_proto(b: proto::Bounds) -> Bounds {
    Bounds {
        earliest: b.earliest_ms,
        latest: b.latest_ms,
    }
}

pub fn metadata_from_proto(proto_meta: Option<proto::Metadata>) -> Metadata {
    let Some(proto_meta) = proto_meta else {
        return Metadata::new();
    };
    let limits = MetadataLimits {
        max_entries_per_key: usize::MAX,
        max_total_entries: usize::MAX,
    };
    let mut meta = Metadata::new();
    for key_entries in proto_meta.keys {
        for entry in key_entries.entries {
            let value = serde_json::from_str(&entry.value_json)
                .unwrap_or(serde_json::Value::String(entry.value_json));
            meta.insert(key_entries.key.clone(), entry.timestamp_ms, value, &limits);
        }
    }
    meta
}

pub fn resolution_batch_from_proto(
    batch: proto::ResolutionBatchAssignment,
) -> Result<ResolutionBatch, WorkerError> {
    let mut items = Vec::with_capacity(batch.items.len());
    for item in batch.items {
        let entity = item
            .entity
            .ok_or_else(|| WorkerError::Protocol("ResolutionWorkItem missing entity".into()))
            .and_then(entity_ref_from_proto)?;
        let mut continuations = BTreeMap::new();
        for cb in item.continuations {
            let cont = cb.continuation.ok_or_else(|| {
                WorkerError::Protocol("ContinuationBounds missing continuation".into())
            })?;
            let bounds = cb
                .bounds
                .ok_or_else(|| WorkerError::Protocol("ContinuationBounds missing bounds".into()))?;
            continuations.insert(
                ImpactContinuation {
                    view_id: Arc::from(cont.view_id),
                    view_dependency_id: Arc::from(cont.view_dependency_id),
                },
                bounds_from_proto(bounds),
            );
        }
        items.push(ResolutionWorkItem {
            entity,
            captured_generation: item.captured_generation,
            continuations,
            metadata: metadata_from_proto(item.metadata),
            consecutive_failures: item.consecutive_failures,
        });
    }
    Ok(ResolutionBatch {
        lease_id: batch.lease_id,
        project_id: Arc::from(batch.project_id),
        relationship_id: Arc::from(batch.relationship_id),
        lease_timeout_ms: batch.lease_timeout_ms,
        items,
    })
}

pub fn refresh_batch_from_proto(
    batch: proto::RefreshBatchAssignment,
) -> Result<RefreshBatch, WorkerError> {
    let mut items = Vec::with_capacity(batch.items.len());
    for item in batch.items {
        let entity = item
            .entity
            .ok_or_else(|| WorkerError::Protocol("RefreshWorkItem missing entity".into()))
            .and_then(view_entity_ref_from_proto)?;
        let demand = item
            .demand
            .ok_or_else(|| WorkerError::Protocol("RefreshWorkItem missing demand".into()))?;
        let bounds = demand
            .bounds
            .ok_or_else(|| WorkerError::Protocol("RefreshDemand missing bounds".into()))?;
        items.push(RefreshWorkItem {
            entity,
            captured_generation: item.captured_generation,
            demand: RefreshDemand {
                bounds: bounds_from_proto(bounds),
                eligible_at_ms: demand.eligible_at_ms,
                metadata: metadata_from_proto(demand.metadata),
            },
            coverage: item.coverage.map(|c| ViewCoverage {
                covered_through: c.covered_through_ms,
            }),
            consecutive_failures: item.consecutive_failures,
        });
    }
    Ok(RefreshBatch {
        lease_id: batch.lease_id,
        project_id: Arc::from(batch.project_id),
        view_id: Arc::from(batch.view_id),
        instance_id: Arc::from(batch.instance_id),
        incarnation: Arc::from(batch.incarnation),
        destination: Arc::from(batch.destination),
        lease_timeout_ms: batch.lease_timeout_ms,
        items,
    })
}

pub fn target_pages_to_proto(pages: Vec<ResolutionTargetPage>) -> Vec<proto::ResolutionTargetPage> {
    pages
        .into_iter()
        .map(|p| proto::ResolutionTargetPage {
            source_entity_id: p.source_entity_id,
            target_entity_ids: p.target_entity_ids,
        })
        .collect()
}
