mod dispatch;
mod execute;
mod prepare;

use super::{
    BatchLimits,
    pipeline::{LaneHandle, spawn_pipeline},
    trace::{BatchSpan, BatchTracer},
};
use crate::store::{
    BulkWriteOutcome, ConditionalWrite, EntityStateStore, StoreError, WriteOutcome,
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::oneshot;

pub(super) type WriteLane<K, E> = LaneHandle<WriteJob<K, E>>;

pub(super) enum WriteJob<K, E> {
    Point {
        request: ConditionalWrite<K, E>,
        reply: oneshot::Sender<Result<WriteOutcome, StoreError>>,
    },
    Bulk {
        requests: Vec<ConditionalWrite<K, E>>,
        reply: oneshot::Sender<Result<BulkWriteOutcome<K>, StoreError>>,
    },
}

impl<K, E> WriteJob<K, E> {
    fn len(&self) -> usize {
        match self {
            Self::Point { .. } => 1,
            Self::Bulk { requests, .. } => requests.len(),
        }
    }
}

pub(super) enum WriteCaller<K> {
    Point(oneshot::Sender<Result<WriteOutcome, StoreError>>),
    Bulk(oneshot::Sender<Result<BulkWriteOutcome<K>, StoreError>>),
}

pub(super) struct WriteRouting<K> {
    owners: BTreeMap<K, usize>,
    callers: Vec<WriteCaller<K>>,
}

pub(super) struct PreparedWrite<K, E> {
    request: NativeWrite<K, E>,
    span: BatchSpan,
}

pub(super) enum NativeWrite<K, E> {
    Point {
        request: ConditionalWrite<K, E>,
        reply: oneshot::Sender<Result<WriteOutcome, StoreError>>,
    },
    Bulk {
        requests: Vec<ConditionalWrite<K, E>>,
        routing: WriteRouting<K>,
    },
}

pub(super) struct CompletedWrite<K> {
    result: CompletedResult<K>,
    span: BatchSpan,
}

pub(super) enum CompletedResult<K> {
    Point {
        reply: oneshot::Sender<Result<WriteOutcome, StoreError>>,
        result: Result<WriteOutcome, StoreError>,
    },
    Bulk {
        routing: WriteRouting<K>,
        result: Result<BulkWriteOutcome<K>, StoreError>,
    },
}

pub(super) fn key_of<K, E>(request: &ConditionalWrite<K, E>, state_key: fn(&E) -> &K) -> &K {
    match request {
        ConditionalWrite::Put { state, .. } => state_key(state),
        ConditionalWrite::Delete { entity, .. } => entity,
    }
}

pub(super) fn start<K, E>(
    inner: Arc<dyn EntityStateStore<K, E>>,
    limits: BatchLimits,
    state_key: fn(&E) -> &K,
    tracer: BatchTracer,
) -> WriteLane<K, E>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    spawn_pipeline(
        limits.queue_capacity,
        limits.max_items,
        limits.max_in_flight,
        move |inbox, demand| {
            prepare::run(
                inbox,
                demand,
                limits.max_items,
                limits.max_deferred,
                state_key,
                tracer,
            )
        },
        move |prepared| {
            let inner = inner.clone();
            async move { execute::run_one(inner.as_ref(), prepared).await }
        },
        dispatch::dispatch,
    )
}

pub(super) fn failed_outcome<'a, K: Clone + 'a>(
    keys: impl IntoIterator<Item = &'a K>,
    error: Arc<StoreError>,
) -> BulkWriteOutcome<K> {
    BulkWriteOutcome {
        store_errors: keys
            .into_iter()
            .map(|key| (key.clone(), StoreError::new(error.clone())))
            .collect(),
        ..empty_outcome()
    }
}

pub(super) fn empty_outcome<K>() -> BulkWriteOutcome<K> {
    BulkWriteOutcome {
        successes: Vec::new(),
        conflicts: Vec::new(),
        store_errors: Vec::new(),
    }
}
