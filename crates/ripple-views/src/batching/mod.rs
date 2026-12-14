//! Optional opportunistic batching for the entity state stores.

mod pipeline;
mod reads;
mod trace;
mod writes;

use self::{
    pipeline::LaneHandle,
    reads::{ReadJob, ReadLane},
    trace::{BatchKind, BatchTracer},
    writes::{WriteJob, WriteLane},
};
use crate::{
    model::{EntityRef, SourceEntityState, ViewEntityRef, ViewEntityState, WallTime},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use async_trait::async_trait;
#[cfg(feature = "opentelemetry")]
use opentelemetry::global::BoxedTracer;
use std::{collections::BTreeSet, sync::Arc};
use tokio::sync::{RwLock, RwLockReadGuard, Semaphore, oneshot};

/// Limits for one enabled batching lane.
///
/// For writes, an explicit `write_many` request larger than `max_items`
/// bypasses the batching pipeline and goes directly to the backend.
#[derive(Clone, Copy, Debug)]
pub struct BatchLimits {
    pub queue_capacity: usize,
    pub max_items: usize,
    pub max_in_flight: usize,
    pub max_deferred: usize,
}

impl BatchLimits {
    pub const DEFAULT_MAX_IN_FLIGHT: usize = 1;

    /// Create limits with `max_in_flight = 1` and `max_deferred = 2 * queue_capacity`.
    pub fn new(queue_capacity: usize, max_items: usize) -> Self {
        Self {
            queue_capacity,
            max_items,
            max_in_flight: Self::DEFAULT_MAX_IN_FLIGHT,
            max_deferred: queue_capacity.saturating_mul(2),
        }
    }

    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    pub fn with_max_deferred(mut self, max_deferred: usize) -> Self {
        self.max_deferred = max_deferred;
        self
    }
}

/// Limits for the read batching lane.
///
/// Explicit `read_many` requests larger than `direct_threshold` bypass the
/// batching pipeline and go directly to the backend.
#[derive(Clone, Copy, Debug)]
pub struct ReadBatchLimits {
    pub queue_capacity: usize,
    pub max_items: usize,
    pub max_in_flight: usize,
    pub max_deferred: usize,
    pub direct_threshold: usize,
}

impl ReadBatchLimits {
    pub const DEFAULT_MAX_IN_FLIGHT: usize = 4;

    /// Create read limits with `max_in_flight = 4`, `max_deferred = 2 * queue_capacity`,
    /// and `direct_threshold = max_items`.
    pub fn new(queue_capacity: usize, max_items: usize) -> Self {
        Self {
            queue_capacity,
            max_items,
            max_in_flight: Self::DEFAULT_MAX_IN_FLIGHT,
            max_deferred: queue_capacity.saturating_mul(2),
            direct_threshold: max_items,
        }
    }

    pub fn with_direct_threshold(mut self, direct_threshold: usize) -> Self {
        self.direct_threshold = direct_threshold;
        self
    }

    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    pub fn with_max_deferred(mut self, max_deferred: usize) -> Self {
        self.max_deferred = max_deferred;
        self
    }
}

/// Enable combining independently for reads and writes.
#[derive(Clone, Copy, Debug, Default)]
pub struct BatchingOptions {
    pub reads: Option<ReadBatchLimits>,
    pub writes: Option<BatchLimits>,
}

pub type BatchedSourceEntityStore =
    BatchedEntityStore<EntityRef, SourceEntityState, dyn SourceEntityStore>;
pub type BatchedViewEntityStore =
    BatchedEntityStore<ViewEntityRef, ViewEntityState, dyn ViewEntityStore>;

/// Use the source or view alias to construct a wrapper for that role.
pub struct BatchedEntityStore<K, E, S: ?Sized = dyn EntityStateStore<K, E>> {
    inner: Arc<S>,
    reads: Option<ReadLane<K, E>>,
    writes: Option<WriteLane<K, E>>,
    state_key: fn(&E) -> &K,
    direct_closed: RwLock<bool>,
}

impl BatchedSourceEntityStore {
    pub fn new(
        inner: Arc<dyn SourceEntityStore>,
        options: BatchingOptions,
    ) -> Result<Self, StoreError> {
        let base: Arc<dyn EntityStateStore<EntityRef, SourceEntityState>> = inner.clone();
        Self::wrap(
            inner,
            base,
            options,
            |state| &state.entity,
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "source"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        )
    }

    /// Trace native calls made by the optional source read and write pipelines.
    #[cfg(feature = "opentelemetry")]
    pub fn new_with_tracer(
        inner: Arc<dyn SourceEntityStore>,
        options: BatchingOptions,
        tracer: BoxedTracer,
    ) -> Result<Self, StoreError> {
        let base: Arc<dyn EntityStateStore<EntityRef, SourceEntityState>> = inner.clone();
        Self::wrap(
            inner,
            base,
            options,
            |state| &state.entity,
            BatchTracer::new(Some(tracer), "source"),
        )
    }
}

impl BatchedViewEntityStore {
    pub fn new(
        inner: Arc<dyn ViewEntityStore>,
        options: BatchingOptions,
    ) -> Result<Self, StoreError> {
        let base: Arc<dyn EntityStateStore<ViewEntityRef, ViewEntityState>> = inner.clone();
        Self::wrap(
            inner,
            base,
            options,
            |state| &state.entity,
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "view"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        )
    }

    /// Trace native calls made by the optional view read and write pipelines.
    #[cfg(feature = "opentelemetry")]
    pub fn new_with_tracer(
        inner: Arc<dyn ViewEntityStore>,
        options: BatchingOptions,
        tracer: BoxedTracer,
    ) -> Result<Self, StoreError> {
        let base: Arc<dyn EntityStateStore<ViewEntityRef, ViewEntityState>> = inner.clone();
        Self::wrap(
            inner,
            base,
            options,
            |state| &state.entity,
            BatchTracer::new(Some(tracer), "view"),
        )
    }
}

#[async_trait]
impl SourceEntityStore for BatchedSourceEntityStore {
    async fn delete_project_batch(
        &self,
        project_id: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        let _guard = self.direct().await?;
        self.inner.delete_project_batch(project_id, limit).await
    }

    async fn scan_failed(
        &self,
        project_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<EntityRef>>, StoreError> {
        let _guard = self.direct().await?;
        self.inner.scan_failed(project_id, limit).await
    }
}

#[async_trait]
impl ViewEntityStore for BatchedViewEntityStore {
    async fn delete_incarnation_batch(
        &self,
        project_id: &str,
        view_id: &str,
        instance_id: &str,
        incarnation: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        let _guard = self.direct().await?;
        self.inner
            .delete_incarnation_batch(project_id, view_id, instance_id, incarnation, limit)
            .await
    }

    async fn delete_project_batch(
        &self,
        project_id: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        let _guard = self.direct().await?;
        self.inner.delete_project_batch(project_id, limit).await
    }

    async fn scan_failed(
        &self,
        project_id: Option<&str>,
        view_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        let _guard = self.direct().await?;
        self.inner.scan_failed(project_id, view_id, limit).await
    }
}

impl<K, E, S> BatchedEntityStore<K, E, S>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
    S: EntityStateStore<K, E> + ?Sized + 'static,
{
    fn wrap(
        inner: Arc<S>,
        base: Arc<dyn EntityStateStore<K, E>>,
        options: BatchingOptions,
        state_key: fn(&E) -> &K,
        tracer: BatchTracer,
    ) -> Result<Self, StoreError> {
        for limits in [
            options.reads.map(|r| BatchLimits {
                queue_capacity: r.queue_capacity,
                max_items: r.max_items,
                max_in_flight: r.max_in_flight,
                max_deferred: r.max_deferred,
            }),
            options.writes,
        ]
        .into_iter()
        .flatten()
        {
            if !(1..=Semaphore::MAX_PERMITS).contains(&limits.queue_capacity)
                || limits.max_items == 0
                || !(1..=Semaphore::MAX_PERMITS).contains(&limits.max_in_flight)
                || limits.max_deferred == 0
            {
                return Err(StoreError::new("invalid entity store batching limits"));
            }
        }
        if let Some(read_limits) = options.reads
            && read_limits.direct_threshold > read_limits.max_items
        {
            return Err(StoreError::new("invalid entity store batching limits"));
        }
        if options.reads.is_some() || options.writes.is_some() {
            tokio::runtime::Handle::try_current().map_err(StoreError::new)?;
        }

        let reads = options.reads.map(|limits| {
            reads::start(
                base.clone(),
                limits,
                state_key,
                tracer.for_kind(BatchKind::Read),
            )
        });
        let writes = options.writes.map(|limits| {
            writes::start(base, limits, state_key, tracer.for_kind(BatchKind::Write))
        });

        Ok(Self {
            inner,
            reads,
            writes,
            state_key,
            direct_closed: RwLock::new(false),
        })
    }

    /// Close intake and wait for all queues and direct calls to finish.
    pub async fn shutdown(&self) -> Result<(), StoreError> {
        let close_direct = async { *self.direct_closed.write().await = true };
        let (_, reads, writes) = tokio::join!(
            close_direct,
            shutdown_lane(&self.reads),
            shutdown_lane(&self.writes)
        );
        reads.and(writes)
    }

    async fn direct(&self) -> Result<RwLockReadGuard<'_, bool>, StoreError> {
        let closed = self.direct_closed.read().await;
        if *closed {
            Err(closed_error())
        } else {
            Ok(closed)
        }
    }
}

#[async_trait]
impl<K, E, S> EntityStateStore<K, E> for BatchedEntityStore<K, E, S>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
    S: EntityStateStore<K, E> + ?Sized + 'static,
{
    async fn read(&self, key: &K) -> Result<Option<Versioned<E>>, StoreError> {
        let Some(lane) = &self.reads else {
            let _guard = self.direct().await?;
            return self.inner.read(key).await;
        };
        let (reply, response) = oneshot::channel();
        lane.submit(|| ReadJob::Point {
            key: key.clone(),
            reply,
        })
        .await?;
        response.await.map_err(StoreError::new)?
    }

    async fn read_many(&self, keys: &[K]) -> Result<ReadManyOutcome<K, E>, StoreError> {
        let Some(lane) = &self.reads else {
            let _guard = self.direct().await?;
            return self.inner.read_many(keys).await;
        };
        if keys.is_empty() {
            lane.check_open()?;
            return Ok(Vec::new());
        }
        if keys.len() > lane.direct_threshold() {
            let _guard = self.direct().await?;
            return self.inner.read_many(keys).await;
        }
        let (reply, response) = oneshot::channel();
        lane.submit(|| ReadJob::Bulk {
            keys: keys.to_vec(),
            reply,
        })
        .await?;
        response.await.map_err(StoreError::new)?
    }

    async fn write(&self, request: &ConditionalWrite<K, E>) -> Result<WriteOutcome, StoreError> {
        let Some(lane) = &self.writes else {
            let _guard = self.direct().await?;
            return self.inner.write(request).await;
        };
        let (reply, response) = oneshot::channel();
        lane.submit(|| WriteJob::Point {
            request: request.clone(),
            reply,
        })
        .await?;
        response.await.map_err(StoreError::new)?
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<K, E>],
    ) -> Result<BulkWriteOutcome<K>, StoreError> {
        let Some(lane) = &self.writes else {
            let _guard = self.direct().await?;
            return self.inner.write_many(requests).await;
        };
        if requests.is_empty() {
            lane.check_open()?;
            return Ok(writes::empty_outcome());
        }
        let mut keys = BTreeSet::new();
        for request in requests {
            if !keys.insert(writes::key_of(request, self.state_key)) {
                return Err(StoreError::new("bulk write repeats an entity key"));
            }
        }
        if requests.len() > lane.direct_threshold() {
            let _guard = self.direct().await?;
            return self.inner.write_many(requests).await;
        }

        let (reply, response) = oneshot::channel();
        lane.submit(|| WriteJob::Bulk {
            requests: requests.to_vec(),
            reply,
        })
        .await?;
        match response.await {
            Ok(outcome) => outcome,
            Err(error) => Ok(writes::failed_outcome(
                requests
                    .iter()
                    .map(|request| writes::key_of(request, self.state_key)),
                Arc::new(StoreError::new(error)),
            )),
        }
    }

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(K, StoreRevision)>, StoreError> {
        let _guard = self.direct().await?;
        self.inner.scan_settled(cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<K>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<K>>, StoreError> {
        let _guard = self.direct().await?;
        self.inner.scan_pending(after, limit).await
    }
}

async fn shutdown_lane<J>(lane: &Option<LaneHandle<J>>) -> Result<(), StoreError> {
    match lane {
        Some(lane) => lane.shutdown().await,
        None => Ok(()),
    }
}

fn closed_error() -> StoreError {
    StoreError::new("entity store batching is closed")
}
