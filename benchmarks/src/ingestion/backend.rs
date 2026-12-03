use super::{Result, RunConfig, StoreMode};
use crate::{store::Layout, trace::TraceRecorder};
use async_trait::async_trait;
use ripple_views::{
    batching::{
        BatchLimits, BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions,
        ReadBatchLimits,
    },
    config::{ConfigStoreError, InMemoryProjectStore, ProjectStore, ProjectViewError},
    entities::{
        DemandObserver, EntityDiagnostic, EntityDiagnosticReporter, SourceDemandUpdate,
        ViewDemandUpdate,
    },
    model::{Project, WallTime},
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use serde::Serialize;
use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

pub(super) struct IngestionStores {
    pub source: Arc<dyn SourceEntityStore>,
    pub view: Arc<dyn ViewEntityStore>,
    source_calls: Arc<Calls>,
    view_calls: Arc<Calls>,
    batched_source: Option<Arc<BatchedSourceEntityStore>>,
    batched_view: Option<Arc<BatchedViewEntityStore>>,
}

impl IngestionStores {
    pub async fn open(
        config: &RunConfig,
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
        let options = match config.store_mode {
            StoreMode::Batched {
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
            StoreMode::Direct => None,
        };

        let source_calls = Arc::new(Calls::default());
        let view_calls = Arc::new(Calls::default());

        let src_db =
            open_role(config.layout, &shared, dir, "source.sqlite", read_pool_size).await?;
        let src_inner = Arc::new(Metered {
            inner: src_db.source_builder().build().await?,
            calls: source_calls.clone(),
        });

        let view_db = open_role(config.layout, &shared, dir, "view.sqlite", read_pool_size).await?;
        let view_inner = Arc::new(Metered {
            inner: view_db.view_builder().build().await?,
            calls: view_calls.clone(),
        });

        let (source, batched_source): (
            Arc<dyn SourceEntityStore>,
            Option<Arc<BatchedSourceEntityStore>>,
        ) = match options {
            Some(opts) => {
                let batched = Arc::new(match recorder {
                    Some(rec) => BatchedSourceEntityStore::new_with_tracer(
                        src_inner,
                        opts,
                        rec.tracer("ripple_views.store"),
                    )?,
                    None => BatchedSourceEntityStore::new(src_inner, opts)?,
                });
                (batched.clone(), Some(batched))
            }
            None => (src_inner, None),
        };

        let (view, batched_view): (
            Arc<dyn ViewEntityStore>,
            Option<Arc<BatchedViewEntityStore>>,
        ) = match options {
            Some(opts) => {
                let batched = Arc::new(match recorder {
                    Some(rec) => BatchedViewEntityStore::new_with_tracer(
                        view_inner,
                        opts,
                        rec.tracer("ripple_views.store"),
                    )?,
                    None => BatchedViewEntityStore::new(view_inner, opts)?,
                });
                (batched.clone(), Some(batched))
            }
            None => (view_inner, None),
        };

        Ok(Self {
            source,
            view,
            source_calls,
            view_calls,
            batched_source,
            batched_view,
        })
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
    write_successes: AtomicU64,
    write_conflicts: AtomicU64,
}

#[derive(Clone, Copy, Serialize)]
pub struct NativeCalls {
    pub read: u64,
    pub read_many: u64,
    pub read_items: u64,
    pub write: u64,
    pub write_many: u64,
    pub write_items: u64,
    pub write_successes: u64,
    pub write_conflicts: u64,
}

#[derive(Clone, Copy, Serialize)]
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
            write_successes: self.write_successes - before.write_successes,
            write_conflicts: self.write_conflicts - before.write_conflicts,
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
            write_successes: self.write_successes.load(Relaxed),
            write_conflicts: self.write_conflicts.load(Relaxed),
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
        let outcome = self.inner.write(request).await?;
        match &outcome {
            WriteOutcome::Success(_) => {
                self.calls.write_successes.fetch_add(1, Relaxed);
            }
            WriteOutcome::Conflict => {
                self.calls.write_conflicts.fetch_add(1, Relaxed);
            }
        }
        Ok(outcome)
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<K, E>],
    ) -> std::result::Result<BulkWriteOutcome<K>, StoreError> {
        self.calls.write_many.fetch_add(1, Relaxed);
        self.calls
            .write_items
            .fetch_add(requests.len() as u64, Relaxed);
        let outcome = self.inner.write_many(requests).await?;
        self.calls
            .write_successes
            .fetch_add(outcome.successes.len() as u64, Relaxed);
        self.calls
            .write_conflicts
            .fetch_add(outcome.conflicts.len() as u64, Relaxed);
        Ok(outcome)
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

pub(super) struct MeteredProjectStore {
    inner: InMemoryProjectStore,
    calls: AtomicU64,
}

impl MeteredProjectStore {
    pub fn new(inner: InMemoryProjectStore) -> Self {
        Self {
            inner,
            calls: AtomicU64::new(0),
        }
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Relaxed)
    }
}

#[async_trait]
impl ProjectStore for MeteredProjectStore {
    async fn get_project(
        &self,
        project_id: &str,
    ) -> std::result::Result<Option<Project>, ConfigStoreError> {
        self.calls.fetch_add(1, Relaxed);
        self.inner.get_project(project_id).await
    }

    async fn get_projects(
        &self,
        project_ids: &[&str],
    ) -> std::result::Result<HashMap<Arc<str>, Project>, ConfigStoreError> {
        self.calls.fetch_add(1, Relaxed);
        self.inner.get_projects(project_ids).await
    }
}

#[derive(Default)]
pub(super) struct CountingDemandObserver {
    source_updates: AtomicU64,
    view_updates: AtomicU64,
}

impl CountingDemandObserver {
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.source_updates.load(Relaxed),
            self.view_updates.load(Relaxed),
        )
    }
}

impl DemandObserver for CountingDemandObserver {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]) {
        self.source_updates.fetch_add(updates.len() as u64, Relaxed);
    }

    fn on_views_updated(&self, updates: &[ViewDemandUpdate]) {
        self.view_updates.fetch_add(updates.len() as u64, Relaxed);
    }
}

#[derive(Default)]
pub(super) struct ErrorRecordingProjectObserver {
    errors: Mutex<Vec<ProjectViewError>>,
}

impl ErrorRecordingProjectObserver {
    pub fn take_errors(&self) -> Vec<ProjectViewError> {
        std::mem::take(&mut *self.errors.lock().expect("project error lock"))
    }
}

impl EntityDiagnosticReporter for ErrorRecordingProjectObserver {
    fn report(&self, diagnostics: &[EntityDiagnostic]) {
        let mut guard = self.errors.lock().expect("project error lock");
        for diag in diagnostics {
            if let EntityDiagnostic::ProjectView(err) = diag {
                guard.push(err.clone());
            }
        }
    }
}
