//! SQLite coordination storage. Blocking SQLite calls run on Tokio's blocking pool.
use crate::{CasOutcome, CasWrite, CoordinationStore, Error, Result, model::*, validate_cas_batch};
use async_trait::async_trait;
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

const MIGRATION_PAGE_SIZE: i64 = 128;
const PENDING_SCAN_SQL: &str = "SELECT payload FROM entities
    WHERE pending=1 AND entity_key > ?1
    ORDER BY entity_key COLLATE BINARY LIMIT ?2";
const CREATE_CAS_SQL: &str =
    "INSERT INTO entities(entity_key, lifetime, sequence, payload, pending)
    VALUES(?1, ?2, ?3, ?4, ?5) ON CONFLICT(entity_key) DO NOTHING";
const UPDATE_CAS_SQL: &str = "UPDATE entities SET sequence=?1, payload=?2, pending=?6
    WHERE entity_key=?3 AND lifetime=?4 AND sequence=?5";

/// Known committed CAS writes and commits containing them. These counters
/// exclude configuration, migration, deletion, and uncertain commit outcomes;
/// they count logical commits, not filesystem synchronization operations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SqliteWriteMetrics {
    pub applied_writes: u64,
    pub durable_write_commits: u64,
}

#[derive(Default)]
struct WriteCounters {
    applied_writes: AtomicU64,
    durable_write_commits: AtomicU64,
}

impl WriteCounters {
    fn committed(&self, writes: u64) {
        if writes > 0 {
            self.applied_writes.fetch_add(writes, Ordering::Relaxed);
            self.durable_write_commits.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct PreparedWrite {
    key: String,
    lifetime: String,
    sequence: String,
    payload: String,
    pending: bool,
    expected: Option<Version>,
}

impl PreparedWrite {
    fn new(expected: Option<&Version>, state: &EntityState, payload: String) -> Self {
        Self {
            key: state.entity.key(),
            lifetime: state.version.lifetime.clone(),
            sequence: state.version.sequence.to_string(),
            payload,
            pending: state.has_pending(),
            expected: expected.cloned(),
        }
    }

    fn execute(&self, connection: &Connection) -> Result<bool> {
        let changed = match &self.expected {
            None => connection.prepare_cached(CREATE_CAS_SQL)?.execute(params![
                self.key,
                self.lifetime,
                self.sequence,
                self.payload,
                self.pending
            ])?,
            Some(expected) => connection.prepare_cached(UPDATE_CAS_SQL)?.execute(params![
                self.sequence,
                self.payload,
                self.key,
                expected.lifetime,
                expected.sequence.to_string(),
                self.pending
            ])?,
        };
        Ok(changed == 1)
    }
}

fn validate_cas(expected: Option<&Version>, state: &EntityState) -> Result<()> {
    if state.version.lifetime.is_empty() {
        return Err(Error::Invalid("record lifetime must not be empty".into()));
    }
    match expected {
        None if state.version.sequence != 1 => {
            Err(Error::Invalid("new records require sequence 1".into()))
        }
        Some(expected)
            if expected.lifetime != state.version.lifetime
                || expected.sequence.checked_add(1) != Some(state.version.sequence) =>
        {
            Err(Error::Invalid(
                "CAS must preserve lifetime and increment sequence exactly once".into(),
            ))
        }
        _ => Ok(()),
    }
}

fn reject_batch(count: usize, message: &str) -> Vec<CasOutcome> {
    (0..count)
        .map(|_| CasOutcome::Unknown(Error::Invalid(message.into())))
        .collect()
}

/// Disjoint executor wait and connection-lock wait; operation time includes
/// JSON work and SQL while holding the connection, including commit time.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct SqliteTimingSnapshot {
    pub executor_wait: crate::telemetry::OperationSnapshot,
    pub connection_wait: crate::telemetry::OperationSnapshot,
    pub connection_operation: crate::telemetry::OperationSnapshot,
    pub batch_commit: crate::telemetry::OperationSnapshot,
    pub by_lane: std::collections::BTreeMap<String, SqliteLaneTimingSnapshot>,
}

impl SqliteTimingSnapshot {
    pub fn delta(&self, before: &Self) -> Self {
        Self {
            executor_wait: self.executor_wait.delta(&before.executor_wait),
            connection_wait: self.connection_wait.delta(&before.connection_wait),
            connection_operation: self
                .connection_operation
                .delta(&before.connection_operation),
            batch_commit: self.batch_commit.delta(&before.batch_commit),
            by_lane: self
                .by_lane
                .iter()
                .map(|(name, lane)| {
                    (
                        name.clone(),
                        lane.delta(&before.by_lane.get(name).cloned().unwrap_or_default()),
                    )
                })
                .collect(),
        }
    }
}

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct SqliteLaneTimingSnapshot {
    pub executor_wait: crate::telemetry::OperationSnapshot,
    pub connection_wait: crate::telemetry::OperationSnapshot,
    pub connection_operation: crate::telemetry::OperationSnapshot,
}
impl SqliteLaneTimingSnapshot {
    fn delta(&self, before: &Self) -> Self {
        Self {
            executor_wait: self.executor_wait.delta(&before.executor_wait),
            connection_wait: self.connection_wait.delta(&before.connection_wait),
            connection_operation: self
                .connection_operation
                .delta(&before.connection_operation),
        }
    }
}
#[derive(Default)]
struct LaneTimings {
    executor_wait: crate::telemetry::OperationCounters,
    connection_wait: crate::telemetry::OperationCounters,
    connection_operation: crate::telemetry::OperationCounters,
}
#[derive(Clone, Copy)]
enum Lane {
    Write,
    PointRead,
    Scan,
}

#[derive(Default)]
struct SqliteTimings {
    lanes: [LaneTimings; 3],
    enabled: AtomicBool,
    executor_wait: crate::telemetry::OperationCounters,
    connection_wait: crate::telemetry::OperationCounters,
    connection_operation: crate::telemetry::OperationCounters,
    batch_commit: crate::telemetry::OperationCounters,
}

/// File profiles use independent serialized write, point-read and scan lanes.
/// Memory profiles alias all three lanes to one private in-memory database.
/// Clones share their lane connections; a connection is never used concurrently.
#[derive(Clone)]
pub struct SqliteStore {
    connection: Arc<Mutex<Connection>>,
    point_reads: Arc<Mutex<Connection>>,
    scans: Arc<Mutex<Connection>>,
    write_counters: Arc<WriteCounters>,
    timings: Arc<SqliteTimings>,
}

impl SqliteStore {
    pub fn enable_timings(&self, enabled: bool) {
        self.timings.enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn timing_snapshot(&self) -> Option<SqliteTimingSnapshot> {
        self.timings
            .enabled
            .load(Ordering::Relaxed)
            .then(|| SqliteTimingSnapshot {
                executor_wait: self.timings.executor_wait.snapshot(),
                connection_wait: self.timings.connection_wait.snapshot(),
                connection_operation: self.timings.connection_operation.snapshot(),
                batch_commit: self.timings.batch_commit.snapshot(),
                by_lane: ["write", "point-read", "scan"]
                    .into_iter()
                    .enumerate()
                    .map(|(index, name)| {
                        let lane = &self.timings.lanes[index];
                        (
                            name.into(),
                            SqliteLaneTimingSnapshot {
                                executor_wait: lane.executor_wait.snapshot(),
                                connection_wait: lane.connection_wait.snapshot(),
                                connection_operation: lane.connection_operation.snapshot(),
                            },
                        )
                    })
                    .collect(),
            })
    }

    /// Shared across store clones. Read after pending operations settle for a
    /// consistent benchmark snapshot; concurrent updates may be observed apart.
    pub fn write_metrics(&self) -> SqliteWriteMetrics {
        SqliteWriteMetrics {
            applied_writes: self.write_counters.applied_writes.load(Ordering::Relaxed),
            durable_write_commits: self
                .write_counters
                .durable_write_commits
                .load(Ordering::Relaxed),
        }
    }

    /// Open a local file with WAL and FULL synchronous durability.
    /// Parent directories must already exist.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || {
            // Schema/migrations commit before auxiliary connections can read.
            let mut store = Self::configure(Connection::open(&path)?, false)?;
            let open_reader = || -> Result<Arc<Mutex<Connection>>> {
                let reader = Connection::open_with_flags(
                    &path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY
                        | OpenFlags::SQLITE_OPEN_URI
                        | OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )?;
                reader.busy_timeout(Duration::from_secs(5))?;
                reader.pragma_update(None, "query_only", true)?;
                let mode: String = reader.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
                if !mode.eq_ignore_ascii_case("wal") {
                    return Err(Error::Invalid("read lanes require WAL".into()));
                }
                Ok(Arc::new(Mutex::new(reader)))
            };
            store.point_reads = open_reader()?;
            store.scans = open_reader()?;
            Ok(store)
        })
        .await?
    }

    /// An ephemeral database retained by one shared connection.
    pub async fn memory() -> Result<Self> {
        tokio::task::spawn_blocking(|| Self::configure(Connection::open_in_memory()?, true)).await?
    }

    fn configure(mut connection: Connection, memory: bool) -> Result<Self> {
        connection.busy_timeout(Duration::from_secs(5))?;
        let journal_mode: String = connection.query_row(
            if memory {
                "PRAGMA journal_mode=MEMORY"
            } else {
                "PRAGMA journal_mode=WAL"
            },
            [],
            |row| row.get(0),
        )?;
        let expected_mode = if memory { "memory" } else { "wal" };
        if !journal_mode.eq_ignore_ascii_case(expected_mode) {
            return Err(Error::Invalid(format!(
                "SQLite requires {expected_mode} journal mode, got {journal_mode}"
            )));
        }
        connection.pragma_update(None, "synchronous", "FULL")?;
        let synchronous: i64 =
            connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
        if synchronous != 2 {
            return Err(Error::Invalid(
                "SQLite synchronous=FULL was not established".into(),
            ));
        }
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let schema_version: i64 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if !(0..=2).contains(&schema_version) {
            return Err(Error::Invalid(format!(
                "unsupported SQLite schema version {schema_version}"
            )));
        }
        if schema_version == 0 {
            transaction.execute_batch(
                "CREATE TABLE IF NOT EXISTS configuration (
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                storage_id TEXT NOT NULL,
                configuration TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS entities (
                entity_key TEXT PRIMARY KEY COLLATE BINARY,
                lifetime TEXT NOT NULL,
                sequence TEXT NOT NULL,
                payload TEXT NOT NULL,
                pending INTEGER NOT NULL CHECK(pending IN (0, 1))
            );",
            )?;
        } else if schema_version == 1 {
            transaction.execute_batch(
                "ALTER TABLE entities ADD COLUMN pending INTEGER NOT NULL DEFAULT 0
                 CHECK(pending IN (0, 1));",
            )?;
            // The migration is atomic, but its working set is one bounded
            // keyset page. Historical JSON payloads are never retained together.
            let mut after = String::new();
            loop {
                let page = {
                    let mut statement = transaction.prepare(
                        "SELECT entity_key, payload FROM entities WHERE entity_key > ?1
                         ORDER BY entity_key COLLATE BINARY LIMIT ?2",
                    )?;
                    statement
                        .query_map(params![after, MIGRATION_PAGE_SIZE], |row| {
                            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                };
                if page.is_empty() {
                    break;
                }
                after = page.last().expect("nonempty migration page").0.clone();
                for (key, payload) in page {
                    let state: EntityState = serde_json::from_str(&payload)?;
                    transaction.execute(
                        "UPDATE entities SET pending=?1 WHERE entity_key=?2",
                        params![state.has_pending(), key],
                    )?;
                }
            }
        }
        transaction.execute_batch(
            "CREATE INDEX IF NOT EXISTS pending_entities_by_key
             ON entities(entity_key) WHERE pending=1;
             PRAGMA user_version=2;",
        )?;
        transaction.commit()?;
        let connection = Arc::new(Mutex::new(connection));
        Ok(Self {
            point_reads: connection.clone(),
            scans: connection.clone(),
            connection,
            write_counters: Arc::new(WriteCounters::default()),
            timings: Arc::new(SqliteTimings::default()),
        })
    }

    async fn with_connection<T, F>(&self, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        self.with_selected_connection(self.connection.clone(), Lane::Write, operation)
            .await
    }

    async fn with_selected_connection<T, F>(
        &self,
        connection: Arc<Mutex<Connection>>,
        lane: Lane,
        operation: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        let timings = self.timings.clone();
        let enabled = timings.enabled.load(Ordering::Relaxed);
        let submitted = Instant::now();
        let context = crate::observations::context();
        let lane_name = ["write", "point-read", "scan"][lane as usize];
        tokio::task::spawn_blocking(move || {
            let executor_started=Instant::now();
            let lane = &timings.lanes[lane as usize];
            if enabled {
                timings.executor_wait.record_elapsed(submitted, false);
                lane.executor_wait.record_elapsed(submitted, false);
            }
            let mut lock_timer = enabled.then(|| timings.connection_wait.measure(1));
            let mut lane_lock_timer = enabled.then(|| lane.connection_wait.measure(1));
            let mut guard = connection
                .lock()
                .map_err(|_| Error::Backend("SQLite connection mutex poisoned".into()))?;
            let lock_acquired=Instant::now();
            if let Some(timer) = &mut lock_timer {
                timer.failed = false;
            }
            if let Some(timer) = &mut lane_lock_timer {
                timer.failed = false;
            }
            drop(lane_lock_timer);
            drop(lock_timer);
            let mut operation_timer = enabled.then(|| timings.connection_operation.measure(1));
            let mut lane_operation_timer = enabled.then(|| lane.connection_operation.measure(1));
            // An exceptional COMMIT/ROLLBACK failure must never let a later
            // primitive mistake a write inside an unresolved transaction for
            // a durable autocommit, or expose its uncommitted reads as current.
            if !guard.is_autocommit() {
                return Err(Error::Backend(
                    "SQLite connection has an unresolved transaction; reopen required".into(),
                ));
            }
            let result = operation(&mut guard);
            if let Some(o) = crate::observations::active() {
                let duration=lock_acquired.elapsed().as_nanos();
                o.event("sqlite_operation",context.sampled || o.sampled(context.write_batch.max(context.refill).max(context.operation)) || duration>=50_000_000,||serde_json::json!({
                    "context":context,"lane":lane_name,
                    "submitted_ns":o.at(submitted),"executor_started_ns":o.at(executor_started),"lock_acquired_ns":o.at(lock_acquired),
                    "end_ns":o.now(),"failed":result.is_err()}));
            }
            if let Some(timer) = &mut lane_operation_timer {
                timer.failed = result.is_err();
            }
            if let Some(timer) = &mut operation_timer {
                timer.failed = result.is_err();
            }
            result
        })
        .await?
    }
}

#[async_trait]
impl CoordinationStore for SqliteStore {
    async fn initialize(&self, configuration: &Configuration) -> Result<String> {
        let configuration = serde_json::to_string(configuration)?;
        self.with_connection(move |connection| {
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let existing: Option<(String, String)> = transaction.query_row(
                "SELECT storage_id, configuration FROM configuration WHERE singleton=1", [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            let storage_id = match existing {
                Some((storage_id, stored_configuration)) => {
                    if stored_configuration != configuration {
                        return Err(Error::Invalid("configuration changed; migration is required".into()));
                    }
                    storage_id
                }
                None => {
                    let storage_id = Uuid::new_v4().to_string();
                    transaction.execute(
                        "INSERT INTO configuration(singleton, storage_id, configuration) VALUES(1, ?1, ?2)",
                        params![storage_id, configuration],
                    )?;
                    storage_id
                }
            };
            transaction.commit()?;
            Ok(storage_id)
        }).await
    }

    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        let key = entity.key();
        self.with_selected_connection(
            self.point_reads.clone(),
            Lane::PointRead,
            move |connection| {
                let payload: Option<String> = connection
                    .query_row(
                        "SELECT payload FROM entities WHERE entity_key=?1",
                        [key],
                        |row| row.get(0),
                    )
                    .optional()?;
                payload
                    .map(|payload| serde_json::from_str(&payload).map_err(Error::from))
                    .transpose()
            },
        )
        .await
    }

    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        crate::validate_multi_get(entities)?;
        if entities.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<_> = entities.iter().map(EntityRef::key).collect();
        self.with_selected_connection(
            self.point_reads.clone(),
            Lane::PointRead,
            move |connection| {
                let mut statement = connection
                    .prepare_cached("SELECT payload FROM entities WHERE entity_key=?1")?;
                let mut bytes = 0usize;
                let mut records = Vec::with_capacity(keys.len());
                for key in keys {
                    let payload: Option<String> =
                        statement.query_row([key], |row| row.get(0)).optional()?;
                    if let Some(payload) = &payload {
                        bytes = bytes.saturating_add(payload.len());
                        if bytes > crate::MAX_GET_BATCH_BYTES {
                            return Err(Error::ReadBatchTooLarge);
                        }
                    }
                    records.push(
                        payload
                            .map(|payload| serde_json::from_str(&payload).map_err(Error::from))
                            .transpose()?,
                    );
                }
                Ok(records)
            },
        )
        .await
    }

    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        validate_cas(expected, state)?;
        let write = PreparedWrite::new(expected, state, serde_json::to_string(state)?);
        let counters = self.write_counters.clone();
        self.with_connection(move |connection| {
            let applied = write.execute(connection)?;
            counters.committed(u64::from(applied));
            Ok(applied)
        })
        .await
    }

    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        if writes.is_empty() {
            return Vec::new();
        }
        // Native and fallback adapters share exactly the same envelope bounds.
        if let Err(error) = validate_cas_batch(writes) {
            return reject_batch(writes.len(), &error.to_string());
        }
        let prepared: Vec<Result<PreparedWrite>> = writes
            .iter()
            .map(|write| {
                validate_cas(write.expected.as_ref(), &write.replacement)?;
                Ok(PreparedWrite::new(
                    write.expected.as_ref(),
                    &write.replacement,
                    serde_json::to_string(&write.replacement)?,
                ))
            })
            .collect();
        if prepared.iter().all(Result::is_err) {
            return prepared
                .into_iter()
                .map(|write| CasOutcome::Unknown(write.err().expect("all inputs invalid")))
                .collect();
        }
        let counters = self.write_counters.clone();
        let timings = self.timings.clone();
        let context = crate::observations::context();
        let result = self
            .with_connection(move |connection| {
                let transaction_start = crate::observations::active().map_or(0,|o|o.now());
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let mut outcomes = Vec::with_capacity(prepared.len());
                let mut applied = 0;
                for write in prepared {
                    let outcome = match write {
                        Err(error) => CasOutcome::Unknown(error),
                        Ok(write) => match write.execute(&transaction) {
                            Ok(true) => {
                                applied += 1;
                                CasOutcome::Applied
                            }
                            Ok(false) => CasOutcome::Conflict,
                            Err(error) => {
                                // Some SQLite errors abort the entire transaction.
                                // Do not execute later siblings in autocommit mode.
                                if transaction.is_autocommit() {
                                    return Err(error);
                                }
                                CasOutcome::Unknown(error)
                            }
                        },
                    };
                    outcomes.push(outcome);
                }
                let mut timer = timings
                    .enabled
                    .load(Ordering::Relaxed)
                    .then(|| timings.batch_commit.measure(1));
                let commit_start = crate::observations::active().map_or(0,|o|o.now());
                let commit = transaction.commit();
                if let Some(o) = crate::observations::active() {
                    let end=o.now();
                    o.span("native_commit_ns",end-commit_start);
                    if end-commit_start>=crate::observations::COMMIT_THRESHOLD_NS {o.count("slow_commits",1);}
                    o.event("sqlite_commit",context.sampled || o.sampled(context.write_batch)||end-commit_start>=crate::observations::COMMIT_THRESHOLD_NS,||serde_json::json!({
                        "context":context,"lane":"write","transaction_start_ns":transaction_start,
                        "commit_start_ns":commit_start,"end_ns":end,"items":outcomes.len(),"applied":applied,"failed":commit.is_err()}));
                }
                if let Some(timer) = &mut timer {
                    timer.failed = commit.is_err();
                }
                drop(timer);
                commit?;
                counters.committed(applied);
                Ok(outcomes)
            })
            .await;
        match result {
            Ok(outcomes) => outcomes,
            Err(error) => {
                let message = format!("SQLite CAS batch could not confirm commit: {error}");
                (0..writes.len())
                    .map(|_| CasOutcome::Unknown(Error::Backend(message.clone())))
                    .collect()
            }
        }
    }

    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        let key = entity.key();
        let expected = expected.clone();
        self.with_connection(move |connection| {
            Ok(connection.execute(
                "DELETE FROM entities WHERE entity_key=?1 AND lifetime=?2 AND sequence=?3",
                params![key, expected.lifetime, expected.sequence.to_string()],
            )? == 1)
        })
        .await
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit)
            .map_err(|_| Error::Invalid("scan limit exceeds SQLite range".into()))?;
        // Every serialized entity key is nonempty. An empty lower bound lets
        // both initial and subsequent pages use the primary-key range index.
        let after = after.unwrap_or_default().to_owned();
        self.with_selected_connection(self.scans.clone(), Lane::Scan, move |connection| {
            let mut statement = connection.prepare(
                "SELECT payload FROM entities WHERE entity_key > ?1
                 ORDER BY entity_key COLLATE BINARY LIMIT ?2",
            )?;
            let payloads =
                statement.query_map(params![after, limit], |row| row.get::<_, String>(0))?;
            let mut records = Vec::new();
            for payload in payloads {
                records.push(serde_json::from_str(&payload?)?);
            }
            Ok(records)
        })
        .await
    }

    async fn pending_scan_upper_bound(&self) -> Result<Option<String>> {
        self.with_selected_connection(self.scans.clone(), Lane::Scan, |connection| {
            Ok(connection.query_row(
                "SELECT MAX(entity_key) FROM entities WHERE pending=1",
                [],
                |row| row.get(0),
            )?)
        })
        .await
    }

    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        self.with_selected_connection(self.scans.clone(), Lane::Scan, |connection| {
            Ok(connection
                .query_row("SELECT MAX(entity_key) FROM entities", [], |row| row.get(0))?)
        })
        .await
    }

    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit)
            .map_err(|_| Error::Invalid("scan limit exceeds SQLite range".into()))?;
        let after = after.unwrap_or_default().to_owned();
        self.with_selected_connection(self.scans.clone(), Lane::Scan, move |connection| {
            let mut statement = connection.prepare(PENDING_SCAN_SQL)?;
            let payloads =
                statement.query_map(params![after, limit], |row| row.get::<_, String>(0))?;
            let mut records = Vec::new();
            for payload in payloads {
                records.push(serde_json::from_str(&payload?)?);
            }
            Ok(records)
        })
        .await
    }
}

#[cfg(test)]
mod lane_tests {
    use super::*;
    fn record() -> EntityState {
        EntityState {
            entity: crate::scenario::commerce_entity("Product", "lane"),
            version: Version {
                lifetime: "life".into(),
                sequence: 1,
            },
            metadata: Metadata::new(),
            impacts: Default::default(),
            refreshes: [(
                "s-product".into(),
                RefreshDemand {
                    bounds: Some(Bounds::at(10)),
                    covered_through: None,
                },
            )]
            .into(),
        }
    }
    #[tokio::test]
    async fn read_and_scan_lanes_see_committed_state_while_writer_transaction_is_open() {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(directory.path().join("state.sqlite"))
            .await
            .unwrap();
        let initial = record();
        store.compare_and_set(None, &initial).await.unwrap();
        let mut replacement = initial.clone();
        replacement.version.sequence = 2;
        replacement.refreshes.get_mut("s-product").unwrap().bounds = None;
        replacement
            .refreshes
            .get_mut("s-product")
            .unwrap()
            .covered_through = Some(20);
        let write = PreparedWrite::new(
            Some(&initial.version),
            &replacement,
            serde_json::to_string(&replacement).unwrap(),
        );
        let connection = store.connection.clone();
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let writer = tokio::task::spawn_blocking(move || {
            let mut guard = connection.lock().unwrap();
            let transaction = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            assert!(write.execute(&transaction).unwrap());
            entered.send(()).unwrap();
            release_rx.recv().unwrap();
            transaction.commit().unwrap();
        });
        entered_rx.await.unwrap();
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            let read = store.get(&initial.entity).await.unwrap();
            let bulk = store
                .multi_get(std::slice::from_ref(&initial.entity))
                .await
                .unwrap();
            let scan = store.scan(None, 10).await.unwrap();
            let pending = store.scan_pending(None, 10).await.unwrap();
            (read, bulk, scan, pending)
        })
        .await;
        release.send(()).unwrap();
        writer.await.unwrap();
        let (read, bulk, scan, pending) =
            observed.expect("reads must not wait for writer mutex/commit");
        assert_eq!(read, Some(initial.clone()));
        assert_eq!(bulk, vec![Some(initial.clone())]);
        assert_eq!(scan, vec![initial.clone()]);
        assert_eq!(pending, vec![initial]);
        assert_eq!(
            store.get(&replacement.entity).await.unwrap(),
            Some(replacement)
        );
        assert!(store.scan_pending(None, 10).await.unwrap().is_empty());
    }
    #[tokio::test]
    async fn a_blocked_scan_lane_does_not_block_point_reads_or_writes() {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(directory.path().join("state.sqlite"))
            .await
            .unwrap();
        let connection = store.scans.clone();
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let scan = tokio::task::spawn_blocking(move || {
            let _guard = connection.lock().unwrap();
            entered.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        entered_rx.await.unwrap();
        let state = record();
        let observed = tokio::time::timeout(Duration::from_secs(5), async {
            assert!(store.compare_and_set(None, &state).await.unwrap());
            assert_eq!(store.get(&state.entity).await.unwrap(), Some(state.clone()));
        })
        .await;
        release.send(()).unwrap();
        scan.await.unwrap();
        observed.expect("scan must not monopolize other lanes");
        assert!(!Arc::ptr_eq(&store.connection, &store.point_reads));
        assert!(!Arc::ptr_eq(&store.scans, &store.point_reads));
        let memory = SqliteStore::memory().await.unwrap();
        assert!(Arc::ptr_eq(&memory.connection, &memory.point_reads));
        assert!(Arc::ptr_eq(&memory.connection, &memory.scans));
    }
    #[tokio::test]
    async fn auxiliary_connections_are_read_only_and_record_lane_timings() {
        let directory = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(directory.path().join("state.sqlite"))
            .await
            .unwrap();
        store.enable_timings(true);
        let state = record();
        assert!(store.compare_and_set(None, &state).await.unwrap());
        assert_eq!(store.get(&state.entity).await.unwrap(), Some(state));
        assert_eq!(store.scan_pending(None, 10).await.unwrap().len(), 1);
        let snapshot = store.timing_snapshot().unwrap();
        assert_eq!(snapshot.by_lane["write"].connection_operation.calls, 1);
        assert_eq!(snapshot.by_lane["point-read"].connection_operation.calls, 1);
        assert_eq!(snapshot.by_lane["scan"].connection_operation.calls, 1);
        for connection in [&store.point_reads, &store.scans] {
            assert!(
                connection
                    .lock()
                    .unwrap()
                    .execute("DELETE FROM entities", [])
                    .is_err()
            );
        }
    }
}
