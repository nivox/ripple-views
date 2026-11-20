//! Optional opportunistic batching for the entity state stores.

mod reads;
mod writes;

use crate::{
    model::{EntityRef, SourceEntityState, ViewEntityRef, ViewEntityState},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, SourceEntityStore,
        StoreError, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use async_trait::async_trait;
use std::{collections::BTreeSet, future::Future, sync::Arc};
use tokio::{
    sync::{Mutex, RwLock, RwLockReadGuard, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
};

/// Limits for one enabled queue. An explicit request larger than
/// `max_items` runs on its own.
#[derive(Clone, Copy, Debug)]
pub struct BatchLimits {
    pub queue_capacity: usize,
    pub max_items: usize,
}

/// Enable combining independently for reads and writes.
#[derive(Clone, Copy, Debug, Default)]
pub struct BatchingOptions {
    pub reads: Option<BatchLimits>,
    pub writes: Option<BatchLimits>,
}

pub type BatchedSourceEntityStore = BatchedEntityStore<EntityRef, SourceEntityState>;
pub type BatchedViewEntityStore = BatchedEntityStore<ViewEntityRef, ViewEntityState>;

type ReadLane<K, E> = Lane<K, ReadManyOutcome<K, E>>;
type WriteLane<K, E> = Lane<ConditionalWrite<K, E>, BulkWriteOutcome<K>>;

/// Use the source or view alias to construct a wrapper for that role.
pub struct BatchedEntityStore<K, E> {
    inner: Arc<dyn EntityStateStore<K, E>>,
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
        Self::wrap(inner, options, |state| &state.entity)
    }
}

impl BatchedViewEntityStore {
    pub fn new(
        inner: Arc<dyn ViewEntityStore>,
        options: BatchingOptions,
    ) -> Result<Self, StoreError> {
        Self::wrap(inner, options, |state| &state.entity)
    }
}

impl SourceEntityStore for BatchedSourceEntityStore {}
impl ViewEntityStore for BatchedViewEntityStore {}

impl<K, E> BatchedEntityStore<K, E>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    fn wrap(
        inner: Arc<dyn EntityStateStore<K, E>>,
        options: BatchingOptions,
        state_key: fn(&E) -> &K,
    ) -> Result<Self, StoreError> {
        for limits in [options.reads, options.writes].into_iter().flatten() {
            if !(1..=Semaphore::MAX_PERMITS).contains(&limits.queue_capacity)
                || limits.max_items == 0
            {
                return Err(StoreError::new("invalid entity store batching limits"));
            }
        }
        if options.reads.is_some() || options.writes.is_some() {
            tokio::runtime::Handle::try_current().map_err(StoreError::new)?;
        }

        let reads = options.reads.map(|limits| {
            let inner = inner.clone();
            Lane::start(limits, |inbox| {
                reads::run(inner, inbox, limits.max_items, state_key)
            })
        });
        let writes = options.writes.map(|limits| {
            let inner = inner.clone();
            Lane::start(limits, |inbox| {
                writes::run(inner, inbox, limits.max_items, state_key)
            })
        });
        Ok(Self {
            inner,
            reads,
            writes,
            state_key,
            direct_closed: RwLock::new(false),
        })
    }

    /// Close intake and wait for both queues to finish accepted requests.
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
impl<K, E> EntityStateStore<K, E> for BatchedEntityStore<K, E>
where
    K: Clone + Ord + Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    async fn read(&self, key: &K) -> Result<Option<Versioned<E>>, StoreError> {
        let Some(lane) = &self.reads else {
            let _guard = self.direct().await?;
            return self.inner.read(key).await;
        };
        let mut rows = lane
            .submit(std::slice::from_ref(key), true)
            .await?
            .await
            .map_err(StoreError::new)??;
        rows.pop()
            .map(|(_, record)| record)
            .ok_or_else(|| StoreError::new("missing point read outcome"))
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
        lane.submit(keys, false)
            .await?
            .await
            .map_err(StoreError::new)?
    }

    async fn write(&self, request: &ConditionalWrite<K, E>) -> Result<WriteOutcome, StoreError> {
        let Some(lane) = &self.writes else {
            let _guard = self.direct().await?;
            return self.inner.write(request).await;
        };
        let mut outcome = lane
            .submit(std::slice::from_ref(request), true)
            .await?
            .await
            .map_err(StoreError::new)??;
        if let Some((_, error)) = outcome.store_errors.pop() {
            return Err(error);
        }
        if outcome.has_conflicts() {
            return Ok(WriteOutcome::Conflict);
        }
        Ok(WriteOutcome::Success)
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

        match lane.submit(requests, false).await?.await {
            Ok(outcome) => outcome,
            Err(error) => Ok(writes::failed_outcome(
                requests
                    .iter()
                    .map(|request| writes::key_of(request, self.state_key)),
                Arc::new(StoreError::new(error)),
            )),
        }
    }
}

type Reply<O> = oneshot::Sender<Result<O, StoreError>>;

struct Job<I, O> {
    items: Vec<I>,
    point: bool,
    reply: Reply<O>,
}

struct Lane<I, O> {
    sender: mpsc::Sender<Job<I, O>>,
    close: watch::Sender<bool>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl<I, O> Lane<I, O> {
    fn check_open(&self) -> Result<(), StoreError> {
        if *self.close.borrow() || self.sender.is_closed() {
            Err(closed_error())
        } else {
            Ok(())
        }
    }

    async fn shutdown(&self) -> Result<(), StoreError> {
        self.close.send_replace(true);
        let mut worker = self.worker.lock().await;
        if let Some(join) = worker.as_mut() {
            let result = join.await;
            *worker = None;
            result.map_err(StoreError::new)?;
        }
        Ok(())
    }
}

impl<I: Clone, O> Lane<I, O> {
    fn start<F>(limits: BatchLimits, run: impl FnOnce(Inbox<I, O>) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (sender, receiver) = mpsc::channel(limits.queue_capacity);
        let (close, closing) = watch::channel(false);
        let task = tokio::spawn(run(Inbox {
            receiver,
            closing,
            carry: None,
        }));
        Self {
            sender,
            close,
            worker: Mutex::new(Some(task)),
        }
    }

    async fn submit(
        &self,
        items: &[I],
        point: bool,
    ) -> Result<oneshot::Receiver<Result<O, StoreError>>, StoreError> {
        self.check_open()?;
        let permit = self.sender.reserve().await.map_err(|_| closed_error())?;
        let items = items.to_vec();
        let closing = self.close.borrow();
        if *closing {
            return Err(closed_error());
        }
        let (reply, response) = oneshot::channel();
        permit.send(Job {
            items,
            point,
            reply,
        });
        Ok(response)
    }
}

struct Inbox<I, O> {
    receiver: mpsc::Receiver<Job<I, O>>,
    closing: watch::Receiver<bool>,
    carry: Option<Job<I, O>>,
}

impl<I, O> Inbox<I, O> {
    async fn next(&mut self) -> Option<Job<I, O>> {
        if *self.closing.borrow() {
            self.receiver.close();
        }
        if let Some(job) = self.carry.take() {
            return Some(job);
        }
        if self.receiver.is_closed() {
            return self.receiver.recv().await;
        }
        tokio::select! {
            biased;
            _ = self.closing.changed() => {
                self.receiver.close();
                self.receiver.recv().await
            }
            job = self.receiver.recv() => job,
        }
    }

    fn try_next(&mut self) -> Option<Job<I, O>> {
        self.receiver.try_recv().ok()
    }
}

async fn shutdown_lane<I, O>(lane: &Option<Lane<I, O>>) -> Result<(), StoreError> {
    match lane {
        Some(lane) => lane.shutdown().await,
        None => Ok(()),
    }
}

fn closed_error() -> StoreError {
    StoreError::new("entity store batching is closed")
}
