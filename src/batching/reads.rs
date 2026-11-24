mod dispatch;
mod execute;
mod prepare;

use super::{
    ReadBatchLimits,
    pipeline::{LaneHandle, spawn_pipeline},
    trace::{BatchSpan, BatchTracer},
};
use crate::store::{EntityStateStore, ReadManyOutcome, StoreError, Versioned};
use std::sync::Arc;
use tokio::sync::oneshot;

pub(super) type ReadLane<K, E> = LaneHandle<ReadJob<K, E>>;

pub(super) enum ReadJob<K, E> {
    Point {
        key: K,
        reply: oneshot::Sender<Result<Option<Versioned<E>>, StoreError>>,
    },
    Bulk {
        keys: Vec<K>,
        reply: oneshot::Sender<Result<ReadManyOutcome<K, E>, StoreError>>,
    },
}

impl<K, E> ReadJob<K, E> {
    fn len(&self) -> usize {
        match self {
            Self::Point { .. } => 1,
            Self::Bulk { keys, .. } => keys.len(),
        }
    }
}

pub(super) enum ReadCaller<K, E> {
    Point {
        key: K,
        reply: oneshot::Sender<Result<Option<Versioned<E>>, StoreError>>,
    },
    Bulk {
        keys: Vec<K>,
        reply: oneshot::Sender<Result<ReadManyOutcome<K, E>, StoreError>>,
    },
}

pub(super) struct PreparedRead<K, E> {
    request: NativeRead<K, E>,
    span: BatchSpan,
}

pub(super) enum NativeRead<K, E> {
    Point {
        key: K,
        reply: oneshot::Sender<Result<Option<Versioned<E>>, StoreError>>,
    },
    Bulk {
        keys: Vec<K>,
        callers: Vec<ReadCaller<K, E>>,
    },
}

pub(super) struct CompletedRead<K, E> {
    result: CompletedReadResult<K, E>,
    span: BatchSpan,
}

pub(super) enum CompletedReadResult<K, E> {
    Point {
        key: K,
        reply: oneshot::Sender<Result<Option<Versioned<E>>, StoreError>>,
        result: Result<Option<Versioned<E>>, StoreError>,
    },
    Bulk {
        expected_unique: usize,
        callers: Vec<ReadCaller<K, E>>,
        result: Result<ReadManyOutcome<K, E>, StoreError>,
    },
    Split(Vec<CompletedReadResult<K, E>>),
}

pub(super) fn start<K, E>(
    inner: Arc<dyn EntityStateStore<K, E>>,
    read_limits: ReadBatchLimits,
    state_key: fn(&E) -> &K,
    tracer: BatchTracer,
) -> ReadLane<K, E>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    spawn_pipeline(
        read_limits.queue_capacity,
        read_limits.direct_threshold,
        read_limits.max_in_flight,
        move |inbox, demand| {
            prepare::run(
                inbox,
                demand,
                read_limits.max_items,
                read_limits.max_deferred,
                tracer,
            )
        },
        move |prepared| {
            let inner = inner.clone();
            async move { execute::run_one(inner.as_ref(), prepared).await }
        },
        move |completed| dispatch::dispatch(completed, state_key),
    )
}
