use super::{Result, RunConfig, workload::Plan};
use crate::{ingestion::StoreMode, store::Layout, trace::TraceRecorder};
use async_trait::async_trait;
use ripple_views::{
    batching::{
        BatchLimits, BatchedSourceEntityStore, BatchedViewEntityStore, BatchingOptions,
        ReadBatchLimits,
    },
    config::{
        CatalogManager, CatalogStores, InMemoryProjectStore, InMemoryRelationshipStore,
        InMemorySourceTypeStore, InMemoryViewDefinitionStore,
    },
    model::{
        Project, ProjectViewConfig, SourceEntityType, SourceRelationship, ViewDefinition,
        ViewDependencyBuilder, ViewInstanceState, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

pub(super) struct PipelineStores {
    pub source: Arc<dyn SourceEntityStore>,
    pub view: Arc<dyn ViewEntityStore>,
    source_calls: Arc<Calls>,
    view_calls: Arc<Calls>,
    batched_source: Option<Arc<BatchedSourceEntityStore>>,
    batched_view: Option<Arc<BatchedViewEntityStore>>,
}

impl PipelineStores {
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

pub(super) async fn build_catalog_and_projects(
    plan: &Plan,
) -> Result<(CatalogManager, Arc<InMemoryProjectStore>)> {
    let source_types: Vec<SourceEntityType> = plan
        .entity_types
        .iter()
        .map(|et| SourceEntityType {
            id: et.name.clone(),
        })
        .collect();

    let mut relationships = Vec::new();
    for et in &plan.entity_types {
        if let Some(p_idx) = et.parent {
            for rel in &et.relationships {
                relationships.push(SourceRelationship {
                    id: rel.id.clone(),
                    owner_type: plan.entity_types[p_idx].name.clone(),
                    related_type: et.name.clone(),
                    recursive: false,
                });
            }
        }
    }

    let mut view_defs = Vec::with_capacity(plan.views.len());
    for view in &plan.views {
        let mut builder = ViewDependencyBuilder::new(view.root_type.clone(), &relationships)?;
        for (t_idx, et) in plan.entity_types.iter().enumerate() {
            if t_idx == view.root_type_idx {
                continue;
            }
            let paths = collect_paths(&plan.entity_types, t_idx, view.root_type_idx);
            let single = paths.len() == 1;
            for (path_idx, path) in paths.into_iter().enumerate() {
                let dep_id = if single {
                    format!("{}-from-{}", view.id, et.name)
                } else {
                    format!("{}-from-{}-{}", view.id, et.name, path_idx)
                };
                builder = builder.depends_on(et.name.clone(), dep_id, path)?;
            }
        }
        view_defs.push(ViewDefinition {
            id: view.id.clone(),
            root_entity_type: view.root_type.clone(),
            // MicrosSourceClock uses microseconds
            stability_period: view.stability_period_ms.saturating_mul(1_000),
            max_latency: view.max_latency_ms.saturating_mul(1_000),
            dependencies: builder.build(),
        });
    }

    let catalog = CatalogManager::new(CatalogStores {
        source_types: Arc::new(InMemorySourceTypeStore::new(source_types)),
        relationships: Arc::new(InMemoryRelationshipStore::new(relationships)),
        views: Arc::new(InMemoryViewDefinitionStore::new(view_defs)),
    })
    .await?;

    let mut projects = Vec::with_capacity(plan.projects.len());
    for proj_id in &plan.projects {
        let mut view_cfgs = BTreeMap::new();
        for view in &plan.views {
            let mut instances = BTreeMap::new();
            for inst_id in &view.instances {
                instances.insert(
                    inst_id.clone(),
                    ViewInstanceState::Active {
                        current: ripple_views::model::IncarnationState {
                            incarnation: view.incarnation.clone(),
                            phase: ripple_views::model::IncarnationPhase::Ready {
                                destination: format!("dest-{}", view.incarnation).into(),
                            },
                        },
                    },
                );
            }
            view_cfgs.insert(view.id.clone(), ProjectViewConfig { instances });
        }
        projects.push(Project {
            id: proj_id.clone(),
            status: ripple_views::model::ProjectStatus::Active,
            views: view_cfgs,
        });
    }

    Ok((catalog, Arc::new(InMemoryProjectStore::new(projects))))
}

fn collect_paths(
    entity_types: &[super::workload::CompiledEntityType],
    cur_idx: usize,
    root_idx: usize,
) -> Vec<Vec<Arc<str>>> {
    if cur_idx == root_idx {
        return vec![Vec::new()];
    }
    let Some(p_idx) = entity_types[cur_idx].parent else {
        return Vec::new();
    };
    let tail_paths = collect_paths(entity_types, p_idx, root_idx);
    if tail_paths.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for rel in &entity_types[cur_idx].relationships {
        for tail in &tail_paths {
            let mut full = Vec::with_capacity(1 + tail.len());
            full.push(rel.id.clone());
            full.extend(tail.iter().cloned());
            out.push(full);
        }
    }
    out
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
    scan_pending: AtomicU64,
    scan_pending_items: AtomicU64,
    scan_settled: AtomicU64,
    scan_settled_items: AtomicU64,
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
    pub scan_pending: u64,
    pub scan_pending_items: u64,
    pub scan_settled: u64,
    pub scan_settled_items: u64,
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
            scan_pending: self.scan_pending - before.scan_pending,
            scan_pending_items: self.scan_pending_items - before.scan_pending_items,
            scan_settled: self.scan_settled - before.scan_settled,
            scan_settled_items: self.scan_settled_items - before.scan_settled_items,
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
            scan_pending: self.scan_pending.load(Relaxed),
            scan_pending_items: self.scan_pending_items.load(Relaxed),
            scan_settled: self.scan_settled.load(Relaxed),
            scan_settled_items: self.scan_settled_items.load(Relaxed),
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
        match outcome {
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
        self.calls.scan_settled.fetch_add(1, Relaxed);
        let res = self.inner.scan_settled(cutoff, limit).await?;
        self.calls
            .scan_settled_items
            .fetch_add(res.len() as u64, Relaxed);
        Ok(res)
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<K>>,
        limit: usize,
    ) -> std::result::Result<Vec<PendingEntry<K>>, StoreError> {
        self.calls.scan_pending.fetch_add(1, Relaxed);
        let res = self.inner.scan_pending(after, limit).await?;
        self.calls
            .scan_pending_items
            .fetch_add(res.len() as u64, Relaxed);
        Ok(res)
    }
}

impl<S: SourceEntityStore> SourceEntityStore for Metered<S> {}
impl<S: ViewEntityStore> ViewEntityStore for Metered<S> {}
