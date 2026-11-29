use super::{Layout, Mode, Result, RunConfig, workload::Role};
use crate::trace::TraceRecorder;
use async_trait::async_trait;
use ripple_views::{
    batching::{
        BatchLimits, BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions,
        ReadBatchLimits,
    },
    model::WallTime,
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

pub(super) struct Stores {
    pub source: Option<Arc<dyn SourceEntityStore>>,
    pub view: Option<Arc<dyn ViewEntityStore>>,
    source_calls: Arc<Calls>,
    view_calls: Arc<Calls>,
    batched_source: Option<Arc<BatchedSourceEntityStore>>,
    batched_view: Option<Arc<BatchedViewEntityStore>>,
}

impl Stores {
    pub async fn open(
        config: &RunConfig,
        roles: &BTreeSet<Role>,
        dir: &Path,
        recorder: Option<&TraceRecorder>,
    ) -> Result<Self> {
        let read_pool_size = config
            .read_concurrency
            .unwrap_or(SqliteEntityStore::DEFAULT_READ_POOL_SIZE);
        let shared = match config.layout {
            Layout::SharedFile => Some(
                SqliteEntityStore::open_with_read_pool_size(
                    dir.join("state.sqlite"),
                    read_pool_size,
                )
                .await?,
            ),
            Layout::Memory => Some(SqliteEntityStore::memory().await?),
            Layout::SplitFile | Layout::SplitMemory => None,
        };
        let options = match config.mode {
            Mode::Batched {
                reads,
                writes,
                queue_capacity,
                max_items,
            } => Some(BatchingOptions {
                reads: reads.then(|| {
                    let mut limits = ReadBatchLimits::new(queue_capacity, max_items);
                    if let Some(n) = config.read_concurrency {
                        limits = limits.with_max_in_flight(n);
                    }
                    limits
                }),
                writes: writes.then(|| BatchLimits::new(queue_capacity, max_items)),
            }),
            Mode::Point | Mode::Bulk { .. } => None,
        };
        let mut stores = Self {
            source: None,
            view: None,
            source_calls: Arc::new(Calls::default()),
            view_calls: Arc::new(Calls::default()),
            batched_source: None,
            batched_view: None,
        };

        if roles.contains(&Role::Source) {
            let db =
                open_role(config.layout, &shared, dir, "source.sqlite", read_pool_size).await?;
            let inner = Arc::new(Metered {
                inner: db.source_builder().build().await?,
                calls: stores.source_calls.clone(),
            });
            match options {
                Some(options) => {
                    let batched = Arc::new(match recorder {
                        Some(recorder) => BatchedSourceEntityStore::new_with_tracer(
                            inner,
                            options,
                            recorder.tracer("ripple_views.store"),
                        )?,
                        None => BatchedSourceEntityStore::new(inner, options)?,
                    });
                    stores.source = Some(batched.clone());
                    stores.batched_source = Some(batched);
                }
                None => stores.source = Some(inner),
            }
        }
        if roles.contains(&Role::View) {
            let db = open_role(config.layout, &shared, dir, "view.sqlite", read_pool_size).await?;
            let inner = Arc::new(Metered {
                inner: db.view_builder().build().await?,
                calls: stores.view_calls.clone(),
            });
            match options {
                Some(options) => {
                    let batched = Arc::new(match recorder {
                        Some(recorder) => BatchedViewEntityStore::new_with_tracer(
                            inner,
                            options,
                            recorder.tracer("ripple_views.store"),
                        )?,
                        None => BatchedViewEntityStore::new(inner, options)?,
                    });
                    stores.view = Some(batched.clone());
                    stores.batched_view = Some(batched);
                }
                None => stores.view = Some(inner),
            }
        }

        Ok(stores)
    }

    pub fn calls(&self) -> RoleCalls {
        RoleCalls {
            source: self.source_calls.snapshot(),
            view: self.view_calls.snapshot(),
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        let (source, view) = tokio::join!(
            async {
                if let Some(store) = &self.batched_source {
                    store.shutdown().await?;
                }
                Ok::<_, StoreError>(())
            },
            async {
                if let Some(store) = &self.batched_view {
                    store.shutdown().await?;
                }
                Ok::<_, StoreError>(())
            },
        );
        source?;
        view?;
        Ok(())
    }
}

async fn open_role(
    layout: Layout,
    shared: &Option<SqliteEntityStore>,
    dir: &Path,
    file: &str,
    read_pool_size: usize,
) -> Result<SqliteEntityStore> {
    if let Some(db) = shared {
        return Ok(db.clone());
    }
    Ok(match layout {
        Layout::SplitFile => {
            SqliteEntityStore::open_with_read_pool_size(dir.join(file), read_pool_size).await?
        }
        Layout::SplitMemory => SqliteEntityStore::memory().await?,
        Layout::Memory | Layout::SharedFile => unreachable!("shared database already opened"),
    })
}

#[derive(Default)]
struct Calls {
    read: AtomicU64,
    read_many: AtomicU64,
    read_items: AtomicU64,
    write: AtomicU64,
    write_many: AtomicU64,
    write_items: AtomicU64,
}

#[derive(Clone, Copy, Serialize)]
pub struct NativeCalls {
    pub read: u64,
    pub read_many: u64,
    pub read_items: u64,
    pub write: u64,
    pub write_many: u64,
    pub write_items: u64,
}

#[derive(Serialize)]
pub struct RoleCalls {
    pub source: NativeCalls,
    pub view: NativeCalls,
}

impl RoleCalls {
    pub(super) fn since(self, before: Self) -> Self {
        Self {
            source: self.source.since(before.source),
            view: self.view.since(before.view),
        }
    }
}

impl NativeCalls {
    fn since(self, before: Self) -> Self {
        Self {
            read: self.read - before.read,
            read_many: self.read_many - before.read_many,
            read_items: self.read_items - before.read_items,
            write: self.write - before.write,
            write_many: self.write_many - before.write_many,
            write_items: self.write_items - before.write_items,
        }
    }
}

impl Calls {
    fn snapshot(&self) -> NativeCalls {
        NativeCalls {
            read: self.read.load(Relaxed),
            read_many: self.read_many.load(Relaxed),
            read_items: self.read_items.load(Relaxed),
            write: self.write.load(Relaxed),
            write_many: self.write_many.load(Relaxed),
            write_items: self.write_items.load(Relaxed),
        }
    }
}

struct Metered<S> {
    inner: S,
    calls: Arc<Calls>,
}

#[async_trait]
impl<K, E, S> EntityStateStore<K, E> for Metered<S>
where
    K: Sync,
    E: Sync,
    S: EntityStateStore<K, E>,
{
    async fn read(&self, key: &K) -> std::result::Result<Option<Versioned<E>>, StoreError> {
        self.calls.read.fetch_add(1, Relaxed);
        self.calls.read_items.fetch_add(1, Relaxed);
        self.inner.read(key).await
    }

    async fn read_many(
        &self,
        keys: &[K],
    ) -> std::result::Result<ReadManyOutcome<K, E>, StoreError> {
        self.calls.read_many.fetch_add(1, Relaxed);
        self.calls.read_items.fetch_add(keys.len() as u64, Relaxed);
        self.inner.read_many(keys).await
    }

    async fn write(
        &self,
        request: &ConditionalWrite<K, E>,
    ) -> std::result::Result<WriteOutcome, StoreError> {
        self.calls.write.fetch_add(1, Relaxed);
        self.calls.write_items.fetch_add(1, Relaxed);
        self.inner.write(request).await
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<K, E>],
    ) -> std::result::Result<BulkWriteOutcome<K>, StoreError> {
        self.calls.write_many.fetch_add(1, Relaxed);
        self.calls
            .write_items
            .fetch_add(requests.len() as u64, Relaxed);
        self.inner.write_many(requests).await
    }

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> std::result::Result<Vec<(K, StoreRevision)>, StoreError> {
        self.inner.scan_settled(cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<K>>,
        limit: usize,
    ) -> std::result::Result<Vec<PendingEntry<K>>, StoreError> {
        self.inner.scan_pending(after, limit).await
    }
}

impl<S: SourceEntityStore> SourceEntityStore for Metered<S> {}
impl<S: ViewEntityStore> ViewEntityStore for Metered<S> {}
