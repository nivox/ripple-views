//! Pull-first typed `Lease` handles, worker capabilities, backend traits, and `EntityLeaseDriver`.

use crate::{
    entities::{
        EntityManager, RecordFailureOutcome, RefreshError, ResolutionCompletion, ResolutionFailure,
        ResolutionSettleOutcome, ResolutionTargetPage, ResolveError, ViewRefreshCompletion,
        ViewRefreshFailure, ViewRefreshSettleOutcome,
    },
    model::{
        Bounds, EntityRef, ImpactContinuation, Metadata, RefreshDemand, SourceClock, Timestamp,
        ViewCoverage, ViewEntityRef,
    },
    tasks::retry::{LeaseFailure, RetryPolicy},
};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

/// Capabilities advertised by an impact resolution worker when acquiring a batch.
#[derive(Clone, Debug)]
pub struct ResolutionCapabilities {
    /// If `Some`, only relationships in this set are assigned.
    pub relationship_ids: Option<HashSet<Arc<str>>>,
    /// If `Some`, only projects in this set are assigned.
    pub project_ids: Option<HashSet<Arc<str>>>,
    pub max_batch_size: usize,
}

impl Default for ResolutionCapabilities {
    fn default() -> Self {
        Self {
            relationship_ids: None,
            project_ids: None,
            max_batch_size: 64,
        }
    }
}

/// Capabilities advertised by a view materializer worker when acquiring a batch.
#[derive(Clone, Debug)]
pub struct RefreshCapabilities {
    /// If `Some`, only views in this set are assigned.
    pub view_ids: Option<HashSet<Arc<str>>>,
    /// If `Some`, only projects in this set are assigned.
    pub project_ids: Option<HashSet<Arc<str>>>,
    pub max_batch_size: usize,
}

impl Default for RefreshCapabilities {
    fn default() -> Self {
        Self {
            view_ids: None,
            project_ids: None,
            max_batch_size: 64,
        }
    }
}

/// Validated source resolution work item inside a `ResolutionLease`.
#[derive(Clone, Debug)]
pub struct ResolutionWorkItem {
    pub entity: EntityRef,
    pub captured_generation: String,
    pub continuations: BTreeMap<ImpactContinuation, Bounds>,
    pub metadata: Metadata,
    pub consecutive_failures: u32,
}

/// Validated view refresh work item inside a `RefreshLease`.
#[derive(Clone, Debug)]
pub struct RefreshWorkItem {
    pub entity: ViewEntityRef,
    pub captured_generation: String,
    pub demand: RefreshDemand,
    pub coverage: Option<ViewCoverage>,
    pub consecutive_failures: u32,
}

/// Keyed mixed settlement outcomes returned by `ResolutionLease::settle`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolutionBatchSettleOutcome {
    pub completions: Vec<(EntityRef, ResolutionSettleOutcome)>,
    pub failures: Vec<(EntityRef, RecordFailureOutcome)>,
}

/// Keyed mixed settlement outcomes returned by `RefreshLease::settle`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RefreshBatchSettleOutcome {
    pub completions: Vec<(ViewEntityRef, ViewRefreshSettleOutcome)>,
    pub failures: Vec<(ViewEntityRef, RecordFailureOutcome)>,
}

fn validate_settle_inputs<K: Ord + std::fmt::Debug>(
    completions: &[(K, Timestamp)],
    failures: &[LeaseFailure<K>],
) -> Result<(), String> {
    let mut completion_keys = std::collections::BTreeSet::new();
    for (key, _) in completions {
        if !completion_keys.insert(key) {
            return Err(format!("duplicate completion key {key:?}"));
        }
    }
    let mut failure_keys = std::collections::BTreeSet::new();
    for failure in failures {
        if !failure_keys.insert(&failure.entity) {
            return Err(format!("duplicate failure key {:?}", failure.entity));
        }
        if completion_keys.contains(&failure.entity) {
            return Err(format!(
                "key {:?} cannot appear in both completions and failures",
                failure.entity
            ));
        }
    }
    Ok(())
}

/// Coordinator-owned backend handling `Engine` interaction and lease lifecycle for `ResolutionLease`.
#[async_trait]
pub trait ResolutionLeaseBackend: Send + Sync {
    async fn apply_targets(&self, pages: &[ResolutionTargetPage]) -> Result<(), ResolveError>;

    async fn settle(
        self: Box<Self>,
        items: &[ResolutionWorkItem],
        covered_through_by_entity: &[(EntityRef, Timestamp)],
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<ResolutionBatchSettleOutcome, ResolveError>;

    /// Non-blocking release called from `Drop` if `settle`/`complete`/`fail` was not called.
    fn abandon(self: Box<Self>);
}

/// Coordinator-owned backend handling `Engine` interaction and lease lifecycle for `RefreshLease`.
#[async_trait]
pub trait RefreshLeaseBackend: Send + Sync {
    async fn settle(
        self: Box<Self>,
        items: &[RefreshWorkItem],
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<RefreshBatchSettleOutcome, RefreshError>;

    /// Non-blocking release called from `Drop` if `settle`/`complete`/`fail` was not called.
    fn abandon(self: Box<Self>);
}

/// Typed pull-first lease for a compatible `(project_id, relationship_id)` resolution batch.
///
/// Dropping the lease without calling `complete` or `fail` automatically calls
/// `ResolutionLeaseBackend::abandon`.
pub struct ResolutionLease {
    pub project_id: Arc<str>,
    pub relationship_id: Arc<str>,
    pub items: Vec<ResolutionWorkItem>,
    backend: Option<Box<dyn ResolutionLeaseBackend>>,
}

impl ResolutionLease {
    pub fn new(
        project_id: Arc<str>,
        relationship_id: Arc<str>,
        items: Vec<ResolutionWorkItem>,
        backend: Box<dyn ResolutionLeaseBackend>,
    ) -> Self {
        Self {
            project_id,
            relationship_id,
            items,
            backend: Some(backend),
        }
    }

    /// Durably apply target source and view demands before calling `complete`.
    pub async fn apply_targets(&self, pages: &[ResolutionTargetPage]) -> Result<(), ResolveError> {
        self.backend
            .as_ref()
            .expect("resolution lease backend already consumed")
            .apply_targets(pages)
            .await
    }

    /// Settle completed items, record failures for failed items, and neutrally release omitted items.
    pub async fn settle(
        mut self,
        covered_through_by_entity: &[(EntityRef, Timestamp)],
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<ResolutionBatchSettleOutcome, ResolveError> {
        validate_settle_inputs(covered_through_by_entity, failures)
            .map_err(ResolveError::InvalidSettleInput)?;
        let backend = self
            .backend
            .take()
            .expect("resolution lease backend already consumed");
        backend
            .settle(&self.items, covered_through_by_entity, failures)
            .await
    }

    /// Settle items in this batch and release slots.
    pub async fn complete(
        self,
        covered_through_by_entity: &[(EntityRef, Timestamp)],
    ) -> Result<Vec<ResolutionSettleOutcome>, ResolveError> {
        let outcome = self.settle(covered_through_by_entity, &[]).await?;
        Ok(outcome.completions.into_iter().map(|(_, o)| o).collect())
    }

    /// Record durable `FailureState` for failed items and release slots.
    pub async fn fail(
        self,
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<Vec<RecordFailureOutcome>, ResolveError> {
        let outcome = self.settle(&[], failures).await?;
        Ok(outcome.failures.into_iter().map(|(_, o)| o).collect())
    }
}

impl Drop for ResolutionLease {
    fn drop(&mut self) {
        if let Some(backend) = self.backend.take() {
            backend.abandon();
        }
    }
}

/// Identifies the view incarnation and destination targeted by a `RefreshLease`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshLeaseTarget {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
}

/// Typed pull-first lease for a compatible `(project_id, view_id, instance_id, incarnation)` refresh batch.
///
/// Dropping the lease without calling `complete` or `fail` automatically calls
/// `RefreshLeaseBackend::abandon`.
pub struct RefreshLease {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub destination: Arc<str>,
    pub items: Vec<RefreshWorkItem>,
    backend: Option<Box<dyn RefreshLeaseBackend>>,
}

impl RefreshLease {
    pub fn new(
        target: RefreshLeaseTarget,
        items: Vec<RefreshWorkItem>,
        backend: Box<dyn RefreshLeaseBackend>,
    ) -> Self {
        Self {
            project_id: target.project_id,
            view_id: target.view_id,
            instance_id: target.instance_id,
            incarnation: target.incarnation,
            destination: target.destination,
            items,
            backend: Some(backend),
        }
    }

    /// Settle completed items, record failures for failed items, and neutrally release omitted items.
    pub async fn settle(
        mut self,
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<RefreshBatchSettleOutcome, RefreshError> {
        validate_settle_inputs(covered_through_by_entity, failures)
            .map_err(RefreshError::InvalidSettleInput)?;
        let backend = self
            .backend
            .take()
            .expect("refresh lease backend already consumed");
        backend
            .settle(&self.items, covered_through_by_entity, failures)
            .await
    }

    /// Settle items in this batch and release slots.
    pub async fn complete(
        self,
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
    ) -> Result<Vec<ViewRefreshSettleOutcome>, RefreshError> {
        let outcome = self.settle(covered_through_by_entity, &[]).await?;
        Ok(outcome.completions.into_iter().map(|(_, o)| o).collect())
    }

    /// Record durable `FailureState` for failed items and release slots.
    pub async fn fail(
        self,
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<Vec<RecordFailureOutcome>, RefreshError> {
        let outcome = self.settle(&[], failures).await?;
        Ok(outcome.failures.into_iter().map(|(_, o)| o).collect())
    }
}

impl Drop for RefreshLease {
    fn drop(&mut self) {
        if let Some(backend) = self.backend.take() {
            backend.abandon();
        }
    }
}

/// Keyed settlement results returned by `EntityLeaseDriver::complete_resolutions`.
pub struct SettledResolutions {
    pub outcomes: Vec<ResolutionSettleOutcome>,
    pub by_entity: BTreeMap<EntityRef, ResolutionSettleOutcome>,
}

/// Keyed failure recording results returned by `EntityLeaseDriver::fail_resolutions`.
pub struct FailedResolutions {
    pub outcomes: Vec<RecordFailureOutcome>,
    pub by_entity: BTreeMap<EntityRef, RecordFailureOutcome>,
}

/// Keyed settlement results returned by `EntityLeaseDriver::complete_refreshes`.
pub struct SettledRefreshes {
    pub outcomes: Vec<ViewRefreshSettleOutcome>,
    pub by_entity: BTreeMap<ViewEntityRef, ViewRefreshSettleOutcome>,
}

/// Keyed failure recording results returned by `EntityLeaseDriver::fail_refreshes`.
pub struct FailedRefreshes {
    pub outcomes: Vec<RecordFailureOutcome>,
    pub by_entity: BTreeMap<ViewEntityRef, RecordFailureOutcome>,
}

/// Reusable stateless helper executing `Engine` CAS settlements and `RetryPolicy`
/// failure recording for `DemandTaskCoordinator` lease backends.
#[derive(Clone)]
pub struct EntityLeaseDriver {
    entities: Arc<EntityManager>,
    clock: Arc<dyn SourceClock>,
    retry_policy: RetryPolicy,
}

impl EntityLeaseDriver {
    pub fn new(
        entities: Arc<EntityManager>,
        clock: Arc<dyn SourceClock>,
        retry_policy: RetryPolicy,
    ) -> Self {
        Self {
            entities,
            clock,
            retry_policy,
        }
    }

    pub async fn apply_resolution_targets(
        &self,
        pages: &[ResolutionTargetPage],
    ) -> Result<(), ResolveError> {
        self.entities.apply_resolution_targets(pages).await
    }

    pub async fn complete_resolutions(
        &self,
        relationship_id: &Arc<str>,
        items: &[ResolutionWorkItem],
        covered_through_by_entity: &[(EntityRef, Timestamp)],
    ) -> Result<SettledResolutions, ResolveError> {
        let mut by_entity_ts = BTreeMap::new();
        for (entity, ts) in covered_through_by_entity {
            by_entity_ts.insert(entity, *ts);
        }

        let mut completions = Vec::with_capacity(items.len());
        let mut completed_entities = Vec::with_capacity(items.len());
        for item in items {
            if let Some(&covered_through) = by_entity_ts.get(&item.entity) {
                completions.push(ResolutionCompletion {
                    entity: item.entity.clone(),
                    captured_generation: item.captured_generation.clone(),
                    relationship_id: relationship_id.clone(),
                    continuations: item.continuations.keys().cloned().collect(),
                    covered_through,
                });
                completed_entities.push(item.entity.clone());
            }
        }

        let outcomes = self.entities.settle_resolutions(&completions).await?;
        let mut by_entity = BTreeMap::new();
        for (entity, outcome) in completed_entities.into_iter().zip(outcomes.iter().copied()) {
            by_entity.insert(entity, outcome);
        }
        Ok(SettledResolutions {
            outcomes,
            by_entity,
        })
    }

    pub async fn fail_resolutions(
        &self,
        relationship_id: &Arc<str>,
        items: &[ResolutionWorkItem],
        failures: &[LeaseFailure<EntityRef>],
    ) -> Result<FailedResolutions, ResolveError> {
        let mut failure_by_entity = BTreeMap::new();
        for f in failures {
            failure_by_entity.insert(&f.entity, f.last_error.clone());
        }

        let mut requests = Vec::new();
        for item in items {
            if let Some(last_error) = failure_by_entity.get(&item.entity) {
                let next_failures = item.consecutive_failures.saturating_add(1);
                let retry_after = self
                    .retry_policy
                    .next_retry_after(self.clock.as_ref(), next_failures);
                requests.push(ResolutionFailure {
                    entity: item.entity.clone(),
                    captured_generation: item.captured_generation.clone(),
                    relationship_id: relationship_id.clone(),
                    retry_after,
                    last_error: last_error.clone(),
                });
            }
        }

        let outcomes = self.entities.record_resolution_failures(&requests).await?;
        let mut by_entity = BTreeMap::new();
        for (req, outcome) in requests.into_iter().zip(outcomes.iter().copied()) {
            by_entity.insert(req.entity, outcome);
        }
        Ok(FailedResolutions {
            outcomes,
            by_entity,
        })
    }

    pub async fn complete_refreshes(
        &self,
        items: &[RefreshWorkItem],
        covered_through_by_entity: &[(ViewEntityRef, Timestamp)],
    ) -> Result<SettledRefreshes, RefreshError> {
        let mut by_entity_ts = BTreeMap::new();
        for (entity, ts) in covered_through_by_entity {
            by_entity_ts.insert(entity, *ts);
        }

        let mut completions = Vec::with_capacity(items.len());
        let mut completed_entities = Vec::with_capacity(items.len());
        for item in items {
            if let Some(&covered_through) = by_entity_ts.get(&item.entity) {
                completions.push(ViewRefreshCompletion {
                    entity: item.entity.clone(),
                    captured_generation: item.captured_generation.clone(),
                    covered_through,
                });
                completed_entities.push(item.entity.clone());
            }
        }

        let outcomes = self.entities.settle_view_refreshes(&completions).await?;
        let mut by_entity = BTreeMap::new();
        for (entity, outcome) in completed_entities.into_iter().zip(outcomes.iter().copied()) {
            by_entity.insert(entity, outcome);
        }
        Ok(SettledRefreshes {
            outcomes,
            by_entity,
        })
    }

    pub async fn fail_refreshes(
        &self,
        items: &[RefreshWorkItem],
        failures: &[LeaseFailure<ViewEntityRef>],
    ) -> Result<FailedRefreshes, RefreshError> {
        let mut failure_by_entity = BTreeMap::new();
        for f in failures {
            failure_by_entity.insert(&f.entity, f.last_error.clone());
        }

        let mut requests = Vec::new();
        for item in items {
            if let Some(last_error) = failure_by_entity.get(&item.entity) {
                let next_failures = item.consecutive_failures.saturating_add(1);
                let retry_after = self
                    .retry_policy
                    .next_retry_after(self.clock.as_ref(), next_failures);
                requests.push(ViewRefreshFailure {
                    entity: item.entity.clone(),
                    captured_generation: item.captured_generation.clone(),
                    retry_after,
                    last_error: last_error.clone(),
                });
            }
        }

        let outcomes = self
            .entities
            .record_view_refresh_failures(&requests)
            .await?;
        let mut by_entity = BTreeMap::new();
        for (req, outcome) in requests.into_iter().zip(outcomes.iter().copied()) {
            by_entity.insert(req.entity, outcome);
        }
        Ok(FailedRefreshes {
            outcomes,
            by_entity,
        })
    }
}
