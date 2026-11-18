//! These tests terminate a separate process without running destructors. They
//! qualify committed-state process restart, not power loss or lost host storage.
use async_trait::async_trait;
use ripple_views::{scenario::*, *};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

struct CrashJournal {
    inner: Arc<dyn Journal>,
    stage: String,
}

// A helper fork briefly inherits other threads' locked file descriptors until
// exec closes them. Do not overlap a fork with another matrix's journal reopen.
static PROCESS_RECOVERY_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[async_trait]
impl Journal for CrashJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        if self.stage == "reconciled" && matches!(entry.event, JournalEvent::Reconciled { .. }) {
            // The preceding entity CAS has committed; its journal marker has not.
            std::process::exit(77);
        }
        let position = self.inner.append(entry).await?;
        if self.stage == "completed" && matches!(entry.event, JournalEvent::InputCompleted { .. }) {
            std::process::exit(77);
        }
        Ok(position)
    }
    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        self.inner.replay().await
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }

    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

// The default batch implementation commits each target independently, allowing
// termination after a durable prefix without acknowledging the page.
struct CrashStore {
    inner: Arc<dyn CoordinationStore>,
    stage: String,
    armed: AtomicBool,
}

#[async_trait]
impl CoordinationStore for CrashStore {
    async fn initialize(&self, configuration: &Configuration) -> Result<String> {
        self.inner.initialize(configuration).await
    }
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        self.inner.get(entity).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        let applied = self.inner.compare_and_set(expected, state).await?;
        if applied
            && self.armed.load(Ordering::SeqCst)
            && (self.stage == "partial-target"
                || (self.stage == "source-cas"
                    && state
                        .refreshes
                        .values()
                        .any(|d| d.covered_through.is_some())))
        {
            std::process::exit(77);
        }
        Ok(applied)
    }
    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        self.inner.delete(entity, expected).await
    }
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(after, limit).await
    }
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(after, limit).await
    }
}

#[derive(Serialize, Deserialize)]
struct StoredOutput {
    key: OutputKey,
    document: PublishedDocument,
}

struct DurableMaterializer {
    workers: Arc<FixtureWorkers>,
    directory: PathBuf,
    crash_after_publish: bool,
}

#[async_trait]
impl Materializer for DurableMaterializer {
    async fn materialize(&self, task: &Task) -> Result<Timestamp> {
        self.workers.materialize(task).await?;
        let WorkKind::Refresh { subscription } = &task.kind else {
            unreachable!()
        };
        let document = self
            .workers
            .output(&task.entity, &subscription.id)
            .await
            .unwrap();
        let output = StoredOutput {
            key: OutputKey {
                entity: task.entity.clone(),
                subscription_id: subscription.id.clone(),
                view_id: subscription.view.id.clone(),
                definition_version: subscription.view.version,
            },
            document,
        };
        let path = self.directory.join(format!(
            "output-{}-{}.json",
            subscription.id, task.entity.entity_id
        ));
        let coverage = tokio::task::spawn_blocking(move || -> Result<Timestamp> {
            let mut selected = output;
            match std::fs::read(&path) {
                Ok(bytes) => {
                    let previous: StoredOutput = serde_json::from_slice(&bytes)?;
                    if previous.document.covered_through >= selected.document.covered_through {
                        selected = previous;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            let temporary = path.with_extension("tmp");
            let mut file = std::fs::File::create(&temporary)?;
            std::io::Write::write_all(&mut file, &serde_json::to_vec(&selected)?)?;
            file.sync_all()?;
            std::fs::rename(temporary, &path)?;
            std::fs::File::open(path.parent().unwrap())?.sync_all()?;
            Ok(selected.document.covered_through)
        })
        .await??;
        if self.crash_after_publish {
            std::process::exit(77);
        }
        Ok(coverage)
    }
}

fn scenario() -> Scenario {
    let mut scenario = commerce_scenario(2);
    scenario.page_size = 1;
    // Extra edge exercises repeating a committed nonfinal page after memory loss.
    scenario
        .relationships
        .get_mut(&(
            "price-variant".into(),
            commerce_entity("Price", "price-00000000"),
        ))
        .unwrap()
        .push(Target {
            entity: commerce_entity("Variant", "variant-00000001"),
            metadata: Metadata::new(),
        });
    scenario
}

async fn drive(
    engine: &mut Engine,
    resolver: &dyn ImpactResolver,
    materializer: &dyn Materializer,
) {
    for _ in 0..100 {
        engine.schedule(100, 128).await.unwrap();
        for task in engine.tasks() {
            match task.kind {
                WorkKind::Resolve { .. } => {
                    let page = resolver
                        .resolve(&task, engine.continuation(&task.id).as_deref())
                        .await
                        .unwrap();
                    engine.apply_resolution_page(&task.id, page).await.unwrap();
                }
                WorkKind::Refresh { .. } => {
                    let coverage = materializer.materialize(&task).await.unwrap();
                    engine.complete_refresh(&task.id, coverage).await.unwrap();
                }
            }
        }
        if engine.is_idle().await.unwrap() {
            return;
        }
    }
    panic!("recovered scenario did not converge");
}

#[tokio::test]
#[ignore = "subprocess helper invoked by committed_state_survives_process_termination"]
async fn crash_child() {
    let Ok(directory) = std::env::var("RIPPLE_CRASH_DIR") else {
        return;
    };
    let stage = std::env::var("RIPPLE_CRASH_STAGE").unwrap();
    let mut scenario = scenario();
    // Source facts are stored by the parent, independently of the killed owner.
    let sources: Vec<(EntityRef, serde_json::Value, Timestamp)> =
        serde_json::from_slice(&std::fs::read(Path::new(&directory).join("sources.json")).unwrap())
            .unwrap();
    scenario.sources = sources
        .into_iter()
        .map(|(entity, value, fresh_through)| {
            (
                entity,
                SourceDocument {
                    value,
                    fresh_through,
                },
            )
        })
        .collect();
    let ephemeral = std::env::var("RIPPLE_CRASH_MODE").as_deref() == Ok("ephemeral");
    let handles = SqliteFileBackend::new(&directory).open().await.unwrap();
    let journal = Arc::new(CrashJournal {
        inner: handles.journal,
        stage: stage.clone(),
    });
    let store = Arc::new(CrashStore {
        inner: handles.store,
        stage: stage.clone(),
        armed: AtomicBool::new(false),
    });
    let mut engine = if ephemeral {
        Engine::open_ephemeral(store.clone(), scenario.configuration.clone()).await
    } else {
        Engine::open_checkpointed(store.clone(), journal, scenario.configuration.clone()).await
    }
    .unwrap();
    for change in scenario.changes.clone() {
        engine.ingest(change).await.unwrap();
    }
    if stage == "ingested" {
        std::process::exit(77);
    }
    engine.schedule(100, 128).await.unwrap();
    std::fs::write(
        Path::new(&directory).join("tasks.json"),
        serde_json::to_vec(&engine.tasks()).unwrap(),
    )
    .unwrap();
    store.armed.store(true, Ordering::SeqCst);
    if stage == "partial-target" {
        let task = engine
            .tasks()
            .into_iter()
            .find(|t| {
                matches!(t.kind, WorkKind::Resolve { .. }) && t.entity.entity_id == "price-00000000"
            })
            .unwrap();
        let workers = FixtureWorkers::new(scenario.clone());
        let mut page = workers.resolve(&task, None).await.unwrap();
        // Two targets in one page; die after the first durable target mutation.
        page.targets.extend(
            workers
                .resolve(&task, page.continuation.as_deref())
                .await
                .unwrap()
                .targets,
        );
        page.continuation = None;
        engine.apply_resolution_page(&task.id, page).await.unwrap();
        panic!("partial-target crash hook did not fire");
    }
    if stage == "created" {
        std::process::exit(77);
    }
    let workers = Arc::new(FixtureWorkers::new(scenario));
    if stage == "page" {
        let task = engine
            .tasks()
            .into_iter()
            .find(|t| {
                matches!(t.kind, WorkKind::Resolve { .. }) && t.entity.entity_id == "price-00000000"
            })
            .unwrap();
        let page = workers.resolve(&task, None).await.unwrap();
        assert!(page.continuation.is_some());
        engine.apply_resolution_page(&task.id, page).await.unwrap();
        std::process::exit(77);
    }
    let materializer = DurableMaterializer {
        workers: workers.clone(),
        directory: directory.into(),
        crash_after_publish: stage == "published",
    };
    drive(&mut engine, workers.as_ref(), &materializer).await;
    panic!("expected requested crash stage to be reached");
}

#[tokio::test]
async fn committed_state_survives_process_termination() {
    recovery_matrix(false).await;
}

#[tokio::test]
async fn ephemeral_demand_survives_process_termination() {
    recovery_matrix(true).await;
}

async fn recovery_matrix(ephemeral: bool) {
    let _process_guard = PROCESS_RECOVERY_LOCK.lock().await;
    let stages: &[&str] = if ephemeral {
        &["partial-target", "published", "source-cas"]
    } else {
        &[
            "ingested",
            "created",
            "page",
            "published",
            "completed",
            "reconciled",
        ]
    };
    for &stage in stages {
        let directory = tempfile::tempdir().unwrap();
        let fixture = scenario();
        let sources: Vec<_> = fixture
            .sources
            .iter()
            .map(|(entity, source)| (entity, &source.value, source.fresh_through))
            .collect();
        std::fs::write(
            directory.path().join("sources.json"),
            serde_json::to_vec(&sources).unwrap(),
        )
        .unwrap();
        let path = directory.path().to_owned();
        let status = tokio::task::spawn_blocking(move || {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "crash_child", "--ignored", "--nocapture"])
                .env("RIPPLE_CRASH_DIR", &path)
                .env("RIPPLE_CRASH_STAGE", stage)
                .env(
                    "RIPPLE_CRASH_MODE",
                    if ephemeral {
                        "ephemeral"
                    } else {
                        "checkpointed"
                    },
                )
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(
            status.status.code(),
            Some(77),
            "stage={stage}: {} {}",
            String::from_utf8_lossy(&status.stdout),
            String::from_utf8_lossy(&status.stderr)
        );
        let fixture = scenario();
        let handles = SqliteFileBackend::new(directory.path())
            .open()
            .await
            .unwrap();
        if ephemeral {
            assert_eq!(handles.journal.len().await.unwrap(), 0);
            if stage == "published" || stage == "source-cas" {
                let published = read_outputs(directory.path());
                assert!(!published.is_empty(), "publication hook was not reached");
                let mut settled = false;
                for output in published {
                    let state = handles
                        .store
                        .get(&output.key.entity)
                        .await
                        .unwrap()
                        .unwrap();
                    settled |= state.refreshes[&output.key.subscription_id]
                        .covered_through
                        .is_some();
                }
                assert_eq!(settled, stage == "source-cas");
            }
        }
        let mut engine = if ephemeral {
            Engine::open_ephemeral(handles.store.clone(), fixture.configuration.clone()).await
        } else {
            Engine::open_checkpointed(
                handles.store.clone(),
                handles.journal.clone(),
                fixture.configuration.clone(),
            )
            .await
        }
        .unwrap();
        if ephemeral {
            assert!(engine.tasks().is_empty());
            let old_tasks: Vec<Task> = serde_json::from_slice(
                &std::fs::read(directory.path().join("tasks.json")).unwrap(),
            )
            .unwrap();
            let fresh = engine.schedule(100, 128).await.unwrap();
            for old in old_tasks {
                assert!(fresh.iter().all(|task| task.id != old.id));
                let response = match old.kind {
                    WorkKind::Resolve { .. } => {
                        engine
                            .apply_resolution_page(
                                &old.id,
                                ResolutionPage {
                                    targets: vec![],
                                    continuation: None,
                                },
                            )
                            .await
                    }
                    WorkKind::Refresh { .. } => engine.complete_refresh(&old.id, 100).await,
                };
                assert!(response.is_err(), "stale response accepted at {stage}");
            }
        }
        let workers = Arc::new(FixtureWorkers::new(fixture));
        let materializer = DurableMaterializer {
            workers: workers.clone(),
            directory: directory.path().into(),
            crash_after_publish: false,
        };
        drive(&mut engine, workers.as_ref(), &materializer).await;
        let outputs = read_outputs(directory.path());
        assert_eq!(outputs.len(), 4, "stage={stage}");
        for output in outputs {
            assert_eq!(output.document.covered_through, 100);
            let index: usize = output
                .key
                .entity
                .entity_id
                .rsplit('-')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let expected = match output.key.subscription_id.as_str() {
                "s-price" => serde_json::json!([{ "centAmount": index + 100 }]),
                "s-product" => serde_json::json!([
                    { "name": format!("Product {index}") }, { "sku": format!("sku-{index}") }, { "centAmount": index + 100 }
                ]),
                unexpected => panic!("unexpected subscription {unexpected}"),
            };
            assert_eq!(output.document.value, expected, "stage={stage}");
        }
        // Replay must be quiescent on a second independent process-style reopen.
        drop(engine);
        drop(materializer);
        drop(handles);
        let handles = SqliteFileBackend::new(directory.path())
            .open()
            .await
            .unwrap();
        let mut engine = if ephemeral {
            Engine::open_ephemeral(handles.store, scenario().configuration).await
        } else {
            Engine::open_checkpointed(handles.store, handles.journal, scenario().configuration)
                .await
        }
        .unwrap();
        assert!(engine.is_idle().await.unwrap());
    }
}

fn read_outputs(directory: &Path) -> Vec<StoredOutput> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("output-")
                && path.extension().is_some_and(|ext| ext == "json")
        })
        .map(|path| serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap())
        .collect()
}
