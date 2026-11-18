//! Source demand merging and guarded coverage settlement.
//!
//! External changes, propagated targets and guarded source settlement share one
//! entity mutation executor. Demand writes also share source invalidation. Task
//! lifecycle ordering remains the caller's responsibility; this component never
//! changes task state or writes a journal.
use crate::{
    CasOutcome, CasWrite, CoordinationStore, Error, MAX_CAS_BATCH_BYTES, MAX_CAS_BATCH_ITEMS,
    Result, model::*, source_tracking::SourceTracker,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use uuid::Uuid;

const MAX_METADATA_BYTES: usize = 1024 * 1024;
const MUTATION_ATTEMPTS: usize = 3;

pub(crate) enum Mutation {
    Demand {
        bounds: Bounds,
        metadata: Metadata,
        subscriptions: Option<Arc<BTreeSet<String>>>,
    },
    Reconcile {
        lifetime: String,
        kind: WorkKind,
        outcome: Outcome,
    },
}

pub(crate) struct MutationGroup {
    pub(crate) entity: EntityRef,
    pub(crate) mutations: Vec<Mutation>,
    pub(crate) inputs: BTreeSet<usize>,
}

enum MutationStatus {
    Pending(Option<Error>),
    Done,
    Failed(Error),
}

#[derive(Clone)]
pub(crate) struct IngestionController {
    store: Arc<dyn CoordinationStore>,
    configuration: Configuration,
    fence: Arc<AtomicBool>,
    source_tracker: Option<Arc<SourceTracker>>,
}

#[derive(Clone, Copy)]
struct MutationOptions {
    // None preserves ingestion's unbounded conflict retry contract.
    attempts: Option<usize>,
    retry_unknown: bool,
    // Ingress preserves the point-CAS adapter path; result groups use batch CAS.
    single: bool,
}

impl IngestionController {
    pub(crate) fn new(
        store: Arc<dyn CoordinationStore>,
        configuration: Configuration,
        fence: Arc<AtomicBool>,
    ) -> Self {
        Self {
            store,
            configuration,
            fence,
            source_tracker: None,
        }
    }

    pub(crate) fn set_store(&mut self, store: Arc<dyn CoordinationStore>) {
        self.store = store;
    }

    pub(crate) fn set_source_tracker(&mut self, tracker: Option<Arc<SourceTracker>>) {
        self.source_tracker = tracker;
    }

    fn ready(&self) -> Result<()> {
        if self.fence.load(Ordering::SeqCst) {
            invalid("engine requires reopen after interrupted or failed journal append")
        } else {
            Ok(())
        }
    }

    fn project(&self, entity: &EntityRef) -> Result<&Project> {
        self.configuration
            .projects
            .iter()
            .find(|project| {
                project.id == entity.project_id && project.incarnation_id == entity.incarnation_id
            })
            .ok_or_else(|| Error::Invalid("unknown project or incarnation".into()))
    }

    pub(crate) async fn ingest(&self, change: Change) -> Result<()> {
        self.ready()?;
        self.project(&change.entity)?;
        validate_metadata(&change.metadata)?;
        let groups = [MutationGroup {
            entity: change.entity,
            mutations: vec![Mutation::Demand {
                bounds: Bounds::at(change.changed_at),
                metadata: change.metadata,
                subscriptions: None,
            }],
            inputs: BTreeSet::new(),
        }];
        let mut outcomes = self
            .apply_mutations_inner(
                &groups,
                MutationOptions {
                    attempts: None,
                    retry_unknown: false,
                    single: true,
                },
            )
            .await?;
        match outcomes.remove(0) {
            None => Ok(()),
            Some(error) => Err(error),
        }
    }

    /// Independent entity outcomes in group order. The caller retains each
    /// group's input indices to attribute partial failures to worker answers.
    pub(crate) async fn apply_mutations(
        &self,
        groups: &[MutationGroup],
        retry_unknown: bool,
    ) -> Result<Vec<Option<Error>>> {
        self.apply_mutations_inner(
            groups,
            MutationOptions {
                attempts: Some(MUTATION_ATTEMPTS),
                retry_unknown,
                single: false,
            },
        )
        .await
    }

    async fn apply_mutations_inner(
        &self,
        groups: &[MutationGroup],
        options: MutationOptions,
    ) -> Result<Vec<Option<Error>>> {
        let mut statuses: Vec<_> = groups
            .iter()
            .map(|_| MutationStatus::Pending(None))
            .collect();
        let mut attempts = 0;
        loop {
            attempts += 1;
            self.ready()?;
            let mut writes = Vec::new();
            let mut indices = Vec::new();
            let mut bytes = 0usize;
            for (index, group) in groups.iter().enumerate() {
                if !matches!(statuses[index], MutationStatus::Pending(_)) {
                    continue;
                }
                let previous = match self.store.get(&group.entity).await {
                    Ok(state) => state,
                    Err(error) => {
                        statuses[index] = MutationStatus::Failed(error);
                        continue;
                    }
                };
                self.ready()?;
                let write = match self.build_mutation(group, previous) {
                    Ok(Some(write)) => write,
                    Ok(None) => {
                        statuses[index] = MutationStatus::Done;
                        continue;
                    }
                    Err(error) => {
                        statuses[index] = MutationStatus::Failed(error);
                        continue;
                    }
                };
                // Point-CAS ingress does not need a batch byte accounting pass.
                let size = if options.single {
                    0
                } else {
                    serde_json::to_vec(&write)?.len()
                };
                if !options.single && size > MAX_CAS_BATCH_BYTES {
                    statuses[index] = MutationStatus::Failed(Error::Invalid(
                        "single conditional write exceeds 8 MiB".into(),
                    ));
                    continue;
                }
                if writes.len() == MAX_CAS_BATCH_ITEMS
                    || bytes.saturating_add(size) > MAX_CAS_BATCH_BYTES
                {
                    self.flush_mutations(&writes, &indices, &mut statuses, options, groups)
                        .await?;
                    writes.clear();
                    indices.clear();
                    bytes = 0;
                }
                writes.push(write);
                indices.push(index);
                bytes += size;
            }
            self.flush_mutations(&writes, &indices, &mut statuses, options, groups)
                .await?;
            if !statuses
                .iter()
                .any(|status| matches!(status, MutationStatus::Pending(_)))
            {
                break;
            }
            if options.attempts.is_some_and(|maximum| attempts >= maximum) {
                break;
            }
        }
        Ok(statuses
            .into_iter()
            .map(|status| match status {
                MutationStatus::Done => None,
                MutationStatus::Pending(error) => Some(error.unwrap_or_else(|| {
                    Error::Backend("conditional write retry budget exhausted".into())
                })),
                MutationStatus::Failed(error) => Some(error),
            })
            .collect())
    }

    async fn flush_mutations(
        &self,
        writes: &[CasWrite],
        indices: &[usize],
        statuses: &mut [MutationStatus],
        options: MutationOptions,
        groups: &[MutationGroup],
    ) -> Result<()> {
        if writes.is_empty() {
            return Ok(());
        }
        self.ready()?;
        let outcomes = if options.single {
            debug_assert_eq!(writes.len(), 1);
            let write = &writes[0];
            vec![match self
                .store
                .compare_and_set(write.expected.as_ref(), &write.replacement)
                .await
            {
                Ok(true) => CasOutcome::Applied,
                Ok(false) => CasOutcome::Conflict,
                Err(error) => CasOutcome::Unknown(error),
            }]
        } else {
            self.store.compare_and_set_batch(writes).await
        };
        if let Some(tracker) = &self.source_tracker {
            for index in indices {
                if groups[*index]
                    .mutations
                    .iter()
                    .any(|mutation| matches!(mutation, Mutation::Demand { .. }))
                {
                    // Even a malformed acknowledgement can follow committed
                    // effects. Invalidate attempted demand writes before trusting
                    // the result shape or releasing their mutation scope.
                    tracker.invalidate(&groups[*index].entity);
                }
            }
        }
        self.ready()?;
        if outcomes.len() != writes.len() {
            return invalid("backend returned the wrong number of CAS outcomes");
        }
        for (index, outcome) in indices.iter().copied().zip(outcomes) {
            statuses[index] = match outcome {
                CasOutcome::Applied => MutationStatus::Done,
                CasOutcome::Conflict => MutationStatus::Pending(Some(Error::Backend(
                    "conditional write conflict; retry budget exhausted".into(),
                ))),
                CasOutcome::Unknown(error) if options.retry_unknown => {
                    MutationStatus::Pending(Some(error))
                }
                CasOutcome::Unknown(error) => MutationStatus::Failed(error),
            };
        }
        Ok(())
    }

    fn build_mutation(
        &self,
        group: &MutationGroup,
        previous: Option<EntityState>,
    ) -> Result<Option<CasWrite>> {
        let mut state = previous.clone();
        for mutation in &group.mutations {
            match mutation {
                Mutation::Demand {
                    bounds,
                    metadata,
                    subscriptions,
                } => {
                    if state.is_none() {
                        state = Some(new_state(&group.entity));
                    }
                    let current = state.as_mut().expect("target state");
                    self.merge_into(current, *bounds, metadata, subscriptions.as_deref())?;
                    if previous.is_none() && !current.has_pending() {
                        state = None;
                    }
                }
                Mutation::Reconcile {
                    lifetime,
                    kind,
                    outcome,
                } => {
                    if let Some(current) = state.as_mut()
                        && &current.version.lifetime == lifetime
                    {
                        reconcile_into(current, kind, outcome)?;
                    }
                }
            }
        }
        if state == previous {
            return Ok(None);
        }
        let Some(mut replacement) = state else {
            return Ok(None);
        };
        let expected = previous.map(|record| record.version);
        replacement.version.sequence = next(
            expected.as_ref().map_or(0, |version| version.sequence),
            "storage version",
        )?;
        Ok(Some(CasWrite {
            expected,
            replacement,
        }))
    }

    fn merge_into(
        &self,
        state: &mut EntityState,
        bounds: Bounds,
        metadata: &Metadata,
        captured_subscriptions: Option<&BTreeSet<String>>,
    ) -> Result<()> {
        validate_metadata(metadata)?;
        let project = self.project(&state.entity)?;
        let selected: Vec<_> = project
            .subscriptions
            .iter()
            .filter(|subscription| {
                captured_subscriptions.is_none_or(|ids| ids.contains(&subscription.id))
            })
            .collect();
        let mut scopes = BTreeMap::<String, BTreeSet<String>>::new();
        let mut direct = Vec::new();
        for subscription in selected {
            if subscription.view.entity_type == state.entity.entity_type {
                direct.push(subscription.id.clone());
            }
            let reachable =
                reverse_reachable(&self.configuration.rules, &subscription.view.entity_type);
            for rule in &self.configuration.rules {
                if rule.source_type == state.entity.entity_type
                    && reachable.contains(&rule.target_type)
                {
                    scopes
                        .entry(rule.id.clone())
                        .or_default()
                        .insert(subscription.id.clone());
                }
            }
        }
        if scopes.is_empty() && direct.is_empty() {
            return Ok(());
        }
        let old_metadata = state.metadata.clone();
        for (key, values) in metadata {
            state
                .metadata
                .entry(key.clone())
                .or_default()
                .extend(values.iter().cloned());
        }
        validate_metadata(&state.metadata)?;
        let metadata_changed = state.metadata != old_metadata;
        for (rule, subscriptions) in &scopes {
            let demand = state
                .impacts
                .entry(rule.clone())
                .or_insert_with(|| ImpactDemand {
                    revision: 0,
                    bounds: None,
                    subscriptions: BTreeSet::new(),
                });
            let merged = demand
                .bounds
                .map_or(bounds, |current| current.merge(bounds));
            let old_subscriptions = demand.subscriptions.clone();
            demand.subscriptions.extend(subscriptions.iter().cloned());
            if demand.bounds != Some(merged)
                || old_subscriptions != demand.subscriptions
                || metadata_changed
            {
                demand.revision = next(demand.revision, "pending revision")?;
            }
            demand.bounds = Some(merged);
        }
        for subscription in &direct {
            let demand = state
                .refreshes
                .entry(subscription.clone())
                .or_insert(RefreshDemand {
                    bounds: None,
                    covered_through: None,
                });
            if demand
                .covered_through
                .is_none_or(|coverage| coverage <= bounds.latest)
            {
                let mut merged = demand
                    .bounds
                    .map_or(bounds, |current| current.merge(bounds));
                if let Some(coverage) = demand.covered_through {
                    merged.earliest = merged.earliest.max(coverage);
                }
                demand.bounds = Some(merged);
            }
        }
        if metadata_changed {
            for (rule, demand) in &mut state.impacts {
                if !scopes.contains_key(rule) && demand.bounds.is_some() {
                    demand.revision = next(demand.revision, "pending revision")?;
                }
            }
        }
        Ok(())
    }
}

fn new_state(entity: &EntityRef) -> EntityState {
    EntityState {
        entity: entity.clone(),
        version: Version {
            lifetime: Uuid::new_v4().to_string(),
            sequence: 0,
        },
        metadata: Metadata::new(),
        impacts: BTreeMap::new(),
        refreshes: BTreeMap::new(),
    }
}

fn reconcile_into(state: &mut EntityState, kind: &WorkKind, outcome: &Outcome) -> Result<()> {
    match (kind, outcome) {
        (
            WorkKind::Resolve {
                rule,
                revision,
                subscriptions,
            },
            Outcome::Resolved,
        ) => {
            if let Some(demand) = state.impacts.get_mut(&rule.id)
                && demand.revision == *revision
                && &demand.subscriptions == subscriptions
            {
                demand.bounds = None;
                demand.subscriptions.clear();
            }
        }
        (WorkKind::Refresh { subscription }, Outcome::Refreshed { covered_through }) => {
            if let Some(demand) = state.refreshes.get_mut(&subscription.id) {
                let coverage = demand.covered_through.unwrap_or(0).max(*covered_through);
                demand.covered_through = Some(coverage);
                if let Some(bounds) = demand.bounds {
                    demand.bounds = if coverage > bounds.latest {
                        None
                    } else {
                        Some(Bounds {
                            earliest: bounds.earliest.max(coverage),
                            latest: bounds.latest,
                        })
                    };
                }
            }
        }
        _ => return invalid("outcome does not match frozen work"),
    }
    Ok(())
}

fn reverse_reachable(rules: &[Rule], target: &str) -> BTreeSet<String> {
    let mut reachable = BTreeSet::from([target.to_string()]);
    loop {
        let before = reachable.len();
        for rule in rules {
            if reachable.contains(&rule.target_type) {
                reachable.insert(rule.source_type.clone());
            }
        }
        if reachable.len() == before {
            return reachable;
        }
    }
}

pub(crate) fn validate_metadata(metadata: &Metadata) -> Result<()> {
    if serde_json::to_vec(metadata)?.len() > MAX_METADATA_BYTES {
        return invalid("routing metadata exceeds 1 MiB limit");
    }
    Ok(())
}

pub(crate) fn validate_configuration(configuration: &Configuration) -> Result<()> {
    let mut rules = BTreeSet::new();
    for rule in &configuration.rules {
        if rule.id.is_empty()
            || rule.contract.is_empty()
            || rule.source_type.is_empty()
            || rule.target_type.is_empty()
            || !rules.insert(&rule.id)
        {
            return invalid("rules need unique IDs and nonempty contracts/types");
        }
    }
    let mut projects = BTreeSet::new();
    for project in &configuration.projects {
        if project.id.is_empty()
            || project.incarnation_id.is_empty()
            || !projects.insert(&project.id)
        {
            return invalid("projects need unique IDs and nonempty incarnations");
        }
        let mut subscriptions = BTreeSet::new();
        let mut views = BTreeSet::new();
        for subscription in &project.subscriptions {
            if subscription.id.is_empty()
                || !subscriptions.insert(&subscription.id)
                || subscription.view.id.is_empty()
                || !views.insert(&subscription.view.id)
                || subscription.view.version == 0
                || subscription.view.contract.is_empty()
                || subscription.view.entity_type.is_empty()
            {
                return invalid("invalid or duplicate subscription/view contract");
            }
        }
    }
    Ok(())
}

fn next(value: u64, label: &str) -> Result<u64> {
    value
        .checked_add(1)
        .ok_or_else(|| Error::Invalid(format!("{label} exhausted")))
}

fn invalid<T>(message: &str) -> Result<T> {
    Err(Error::Invalid(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        scenario::{commerce_configuration, commerce_entity},
        storage::SqliteStore,
    };

    async fn propagate(
        ingestion: &IngestionController,
        entity: EntityRef,
        metadata: Metadata,
        subscriptions: Arc<BTreeSet<String>>,
    ) {
        let outcomes = ingestion
            .apply_mutations(
                &[MutationGroup {
                    entity,
                    mutations: vec![Mutation::Demand {
                        bounds: Bounds::at(10),
                        metadata,
                        subscriptions: Some(subscriptions),
                    }],
                    inputs: BTreeSet::from([0]),
                }],
                true,
            )
            .await
            .unwrap();
        assert!(outcomes[0].is_none());
    }

    #[tokio::test]
    async fn ingress_and_propagation_share_merges_without_expanding_captured_scope() {
        let configuration = commerce_configuration();
        let store = Arc::new(SqliteStore::memory().await.unwrap());
        store.initialize(&configuration).await.unwrap();
        let ingestion = IngestionController::new(
            store.clone(),
            configuration.clone(),
            Arc::new(AtomicBool::new(false)),
        );
        let external = commerce_entity("Price", "external");
        let propagated = commerce_entity("Price", "propagated");
        let all: Arc<BTreeSet<_>> = Arc::new(
            configuration.projects[0]
                .subscriptions
                .iter()
                .map(|subscription| subscription.id.clone())
                .collect(),
        );

        for route in ["old", "old", "new"] {
            let metadata = Metadata::from([("route".into(), BTreeSet::from([route.into()]))]);
            ingestion
                .ingest(Change {
                    entity: external.clone(),
                    changed_at: 10,
                    metadata: metadata.clone(),
                })
                .await
                .unwrap();
            propagate(&ingestion, propagated.clone(), metadata, all.clone()).await;
            let left = store.get(&external).await.unwrap().unwrap();
            let right = store.get(&propagated).await.unwrap().unwrap();
            assert_eq!(left.impacts, right.impacts);
            assert_eq!(left.refreshes, right.refreshes);
            assert_eq!(left.metadata, right.metadata);
            assert_eq!(left.version.sequence, right.version.sequence);
        }
        let state = store.get(&external).await.unwrap().unwrap();
        assert_eq!(
            state.version.sequence, 2,
            "duplicate demand must not write or advance revisions"
        );

        let restricted = commerce_entity("Price", "restricted");
        propagate(
            &ingestion,
            restricted.clone(),
            Metadata::new(),
            Arc::new(BTreeSet::from(["s-product".into()])),
        )
        .await;
        let state = store.get(&restricted).await.unwrap().unwrap();
        assert!(
            state.refreshes.is_empty(),
            "propagation must not acquire the uncaptured price subscription"
        );
        assert_eq!(
            state.impacts["price-variant"].subscriptions,
            BTreeSet::from(["s-product".into()])
        );
    }
}
