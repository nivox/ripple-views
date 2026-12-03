use super::{
    Result, invalid,
    workload::{Key, KeySet, Kind, Operation, Plan, Role},
};
use ripple_views::{
    model::{
        Bounds, ChangeMetadata, EntityRef, ImpactContinuation, ImpactDemand, Metadata,
        RefreshDemand, RefreshTiming, SourceEntityState, ViewEntityRef, ViewEntityState,
        ViewStatus,
    },
    store::{ConditionalWrite, EntityStateStore, Versioned, WriteOutcome},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Instant,
};
use tokio::sync::Barrier;

pub(super) struct Batch {
    pub operations: Vec<Operation>,
    pub role: Role,
}

impl Batch {
    pub fn kind(&self) -> Kind {
        self.operations[0].kind
    }
}

pub(super) struct Observation {
    pub op: Operation,
    pub started: Instant,
    pub finished: Instant,
    pub counter: Option<u64>,
    pub attempts: usize,
    pub conflicts: usize,
    pub forced_conflict: bool,
}

impl Observation {
    fn new(op: Operation, started: Instant) -> Self {
        Self {
            op,
            started,
            finished: started,
            counter: None,
            attempts: 0,
            conflicts: 0,
            forced_conflict: false,
        }
    }
}

#[derive(Default)]
pub(super) struct Fixtures {
    pub source: BTreeMap<Key, SourceEntityState>,
    pub view: BTreeMap<Key, ViewEntityState>,
}

impl Fixtures {
    pub fn prepare(plan: &Plan) -> Self {
        let mut fixtures = Self::default();
        for op in plan.phases.iter().flat_map(|phase| &phase.operations) {
            if op.kind != Kind::Create && !op.key.missing {
                continue;
            }
            let id = op.key.entity_id(&plan.sets);
            match plan.sets[op.key.set].role {
                Role::Source => {
                    fixtures.source.entry(op.key).or_insert_with(|| source(id));
                }
                Role::View => {
                    fixtures.view.entry(op.key).or_insert_with(|| view(id));
                }
            }
        }
        fixtures
    }
}

fn source(id: String) -> SourceEntityState {
    SourceEntityState {
        entity: EntityRef {
            project_id: "benchmark".into(),
            entity_type: "Product".into(),
            entity_id: id,
        },
        generation: "initial".into(),
        metadata: initial_metadata(),
        impacts: BTreeMap::from([(
            "product-variants".into(),
            ImpactDemand {
                pending: BTreeMap::from([(
                    ImpactContinuation {
                        view_id: "products".into(),
                        view_dependency_id: "variants".into(),
                    },
                    Bounds::at(1),
                )]),
                covered: BTreeMap::new(),
                failure: None,
            },
        )]),
        settled_at: None,
    }
}

fn view(id: String) -> ViewEntityState {
    ViewEntityState {
        entity: ViewEntityRef {
            project_id: "benchmark".into(),
            view_id: "products".into(),
            instance_id: "main".into(),
            incarnation: "incarnation-1".into(),
            entity_id: id,
        },
        generation: "initial".into(),
        status: ViewStatus::Pending {
            demand: RefreshDemand::new(
                Bounds::at(1),
                initial_metadata(),
                &RefreshTiming {
                    stability_period: 0,
                    max_latency: 0,
                },
            ),
            coverage: None,
        },
    }
}

const COUNTER: &str = "benchmark_counter";

fn initial_metadata() -> Metadata {
    Metadata::from_change(1, ChangeMetadata::from([(COUNTER.into(), 0u64.into())]))
}

pub(super) trait Fixture: Clone + Eq + Send + Sync {
    type Key: Clone + Ord + Send + Sync;

    fn key(&self) -> &Self::Key;
    fn metadata(&self) -> &Metadata;
    fn metadata_mut(&mut self) -> &mut Metadata;

    fn counter(&self) -> Result<u64> {
        self.metadata()
            .get(COUNTER)
            .and_then(|entries| entries.last())
            .and_then(|entry| entry.value.as_u64())
            .ok_or_else(|| invalid("stored benchmark counter is missing or invalid"))
    }

    fn set_counter(&mut self, counter: u64) {
        *self.metadata_mut() =
            Metadata::from_change(1, ChangeMetadata::from([(COUNTER.into(), counter.into())]));
    }
}

impl Fixture for SourceEntityState {
    type Key = EntityRef;

    fn key(&self) -> &Self::Key {
        &self.entity
    }
    fn metadata(&self) -> &Metadata {
        &self.metadata
    }
    fn metadata_mut(&mut self) -> &mut Metadata {
        &mut self.metadata
    }
}

impl Fixture for ViewEntityState {
    type Key = ViewEntityRef;

    fn key(&self) -> &Self::Key {
        &self.entity
    }
    fn metadata(&self) -> &Metadata {
        match &self.status {
            ViewStatus::Pending { demand, .. } => &demand.metadata,
            ViewStatus::Settled { .. } => unreachable!("benchmark view fixture is pending"),
        }
    }
    fn metadata_mut(&mut self) -> &mut Metadata {
        match &mut self.status {
            ViewStatus::Pending { demand, .. } => &mut demand.metadata,
            ViewStatus::Settled { .. } => unreachable!("benchmark view fixture is pending"),
        }
    }
}

pub(super) async fn execute<E: Fixture>(
    store: &dyn EntityStateStore<E::Key, E>,
    fixtures: &BTreeMap<Key, E>,
    batch: Batch,
    bulk: bool,
    max_attempts: usize,
    barrier: Option<&Barrier>,
) -> Result<Vec<Observation>> {
    let kind = batch.kind();
    let started = Instant::now();
    let mut observations = batch
        .operations
        .into_iter()
        .map(|op| Observation::new(op, started))
        .collect::<Vec<_>>();

    match kind {
        Kind::Read => {
            let entries = observations
                .iter()
                .map(|item| &fixtures[&item.op.key])
                .collect::<Vec<_>>();
            let records = read(store, &entries, bulk).await?;
            let finished = Instant::now();
            for ((item, expected), record) in observations.iter_mut().zip(entries).zip(records) {
                item.finished = finished;
                if let Some(record) = record {
                    let counter = record.state.counter()?;
                    let mut expected = expected.clone();
                    expected.set_counter(counter);
                    if record.state != expected {
                        return Err(invalid("read returned an unexpected state"));
                    }
                    item.counter = Some(counter);
                }
            }
        }
        Kind::Create => {
            let requests = observations
                .iter()
                .map(|item| ConditionalWrite::Put {
                    expected: None,
                    state: fixtures[&item.op.key].clone(),
                })
                .collect::<Vec<_>>();
            let outcomes = write(store, &requests, bulk).await?;
            let finished = Instant::now();
            for (item, outcome) in observations.iter_mut().zip(outcomes) {
                if !outcome.is_success() {
                    return Err(invalid("distinct create unexpectedly conflicted"));
                }
                item.attempts = 1;
                item.finished = finished;
            }
        }
        Kind::Increment => {
            let mut pending = (0..observations.len()).collect::<Vec<_>>();
            while !pending.is_empty() {
                let entries = pending
                    .iter()
                    .map(|&index| &fixtures[&observations[index].op.key])
                    .collect::<Vec<_>>();
                let records = read(store, &entries, bulk).await?;
                let requests = records
                    .into_iter()
                    .map(|record| {
                        let mut current =
                            record.ok_or_else(|| invalid("increment key is absent"))?;
                        let counter = current
                            .state
                            .counter()?
                            .checked_add(1)
                            .ok_or_else(|| invalid("counter overflow"))?;
                        current.state.set_counter(counter);
                        Ok(ConditionalWrite::Put {
                            expected: Some(current.revision),
                            state: current.state,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;

                if let Some(barrier) = barrier
                    && observations[pending[0]].attempts == 0
                {
                    barrier.wait().await;
                }

                let outcomes = write(store, &requests, bulk).await?;
                let finished = Instant::now();
                let mut retry = Vec::new();
                for (index, outcome) in pending.into_iter().zip(outcomes) {
                    let item = &mut observations[index];
                    item.attempts += 1;
                    match outcome {
                        WriteOutcome::Success(_) => item.finished = finished,
                        WriteOutcome::Conflict => {
                            item.conflicts += 1;
                            item.forced_conflict =
                                item.forced_conflict || (barrier.is_some() && item.attempts == 1);
                            if item.attempts == max_attempts {
                                return Err(invalid(format!(
                                    "CAS retry limit reached for {:?}",
                                    item.op.key
                                )));
                            }
                            retry.push(index);
                        }
                    }
                }
                pending = retry;
            }
        }
    }

    Ok(observations)
}

async fn read<E: Fixture>(
    store: &dyn EntityStateStore<E::Key, E>,
    entries: &[&E],
    bulk: bool,
) -> Result<Vec<Option<Versioned<E>>>> {
    if !bulk {
        return Ok(vec![store.read(entries[0].key()).await?]);
    }

    let keys = entries
        .iter()
        .map(|entry| entry.key().clone())
        .collect::<Vec<_>>();
    let mut by_key: BTreeMap<_, VecDeque<_>> = BTreeMap::new();
    for (key, record) in store.read_many(&keys).await? {
        by_key.entry(key).or_default().push_back(record);
    }
    let records = keys
        .iter()
        .map(|key| {
            by_key
                .get_mut(key)
                .and_then(VecDeque::pop_front)
                .ok_or_else(|| invalid("bulk read omitted a requested key"))
        })
        .collect::<Result<Vec<_>>>()?;
    if by_key.values().any(|records| !records.is_empty()) {
        return Err(invalid("bulk read returned extra keys"));
    }
    Ok(records)
}

async fn write<E: Fixture>(
    store: &dyn EntityStateStore<E::Key, E>,
    requests: &[ConditionalWrite<E::Key, E>],
    bulk: bool,
) -> Result<Vec<WriteOutcome>> {
    if !bulk {
        return Ok(vec![store.write(&requests[0]).await?]);
    }

    let result = store.write_many(requests).await?;
    if let Some((_, error)) = result.store_errors.into_iter().next() {
        return Err(error.into());
    }
    let mut by_key = BTreeMap::new();
    for (keys, outcome) in [
        (
            result
                .successes
                .into_iter()
                .map(|(k, _)| k)
                .collect::<Vec<_>>(),
            WriteOutcome::Success(ripple_views::store::StoreRevision::new(Vec::new())),
        ),
        (result.conflicts, WriteOutcome::Conflict),
    ] {
        for key in keys {
            if by_key.insert(key, outcome.clone()).is_some() {
                return Err(invalid("bulk write returned a duplicate key"));
            }
        }
    }
    let ordered = requests
        .iter()
        .map(|request| {
            let ConditionalWrite::Put { state, .. } = request else {
                unreachable!("benchmark write is a put");
            };
            by_key
                .remove(state.key())
                .ok_or_else(|| invalid("bulk write omitted a requested key"))
        })
        .collect::<Result<Vec<_>>>()?;
    if !by_key.is_empty() {
        return Err(invalid("bulk write returned extra keys"));
    }
    Ok(ordered)
}

pub(super) async fn verify<E: Fixture>(
    store: &dyn EntityStateStore<E::Key, E>,
    sets: &[KeySet],
    fixtures: &BTreeMap<Key, E>,
    counters: &BTreeMap<Key, u64>,
) -> Result<()> {
    let entries = fixtures
        .iter()
        .filter(|(key, _)| !key.missing)
        .collect::<Vec<_>>();
    for chunk in entries.chunks(256) {
        let states = chunk.iter().map(|(_, state)| *state).collect::<Vec<_>>();
        let records = read(store, &states, true).await?;
        for ((key, fixture), record) in chunk.iter().zip(records) {
            let mut expected = (*fixture).clone();
            expected.set_counter(counters[key]);
            if record.is_none_or(|record| record.state != expected) {
                return Err(invalid(format!(
                    "incorrect final state for {}",
                    key.entity_id(sets)
                )));
            }
        }
    }
    Ok(())
}
