//! SQLite entity state stores with independently selectable database targets.

mod source;
mod view;

pub use source::{SqliteSourceEntityStore, SqliteSourceStoreBuilder};
pub use view::{SqliteViewEntityStore, SqliteViewStoreBuilder};

use crate::{
    model::Timestamp,
    store::{
        BulkWriteOutcome, ConditionalWrite, ReadManyOutcome, StoreError, StoreRevision, Versioned,
        WriteOutcome,
    },
};
use rusqlite::{Connection, OpenFlags, Row, TransactionBehavior, params, params_from_iter};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    task::JoinError,
};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const READ_CHUNK_SIZE: usize = 256;

type ConnectionLane = Arc<Mutex<Connection>>;

#[derive(Clone)]
enum ReaderTarget {
    Pool {
        connections: Arc<std::sync::Mutex<Vec<Connection>>>,
        available: Arc<Semaphore>,
        size: usize,
    },
    Shared(ConnectionLane),
}

impl ReaderTarget {
    fn size(&self) -> usize {
        match self {
            Self::Pool { size, .. } => *size,
            Self::Shared(_) => 1,
        }
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<Result<T, StoreError>, JoinError> {
        match self {
            Self::Shared(lane) => run(lane, work).await,
            Self::Pool {
                connections,
                available,
                ..
            } => {
                let permit = available
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("SQLite read pool semaphore closed");
                let conn = connections
                    .lock()
                    .expect("SQLite read pool mutex poisoned")
                    .pop()
                    .expect("SQLite read pool connection available under permit");
                let pool = connections.clone();
                tokio::task::spawn_blocking(move || {
                    let mut guard = ReturnGuard {
                        conn: Some(conn),
                        pool,
                        _permit: permit,
                    };
                    let conn = guard.conn.as_mut().expect("connection present");
                    if !conn.is_autocommit() {
                        return Err(StoreError::new(
                            "SQLite connection has an unresolved transaction",
                        ));
                    }
                    work(conn)
                })
                .await
            }
        }
    }
}

struct ReturnGuard {
    conn: Option<Connection>,
    pool: Arc<std::sync::Mutex<Vec<Connection>>>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ReturnGuard {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take()
            && let Ok(mut pool) = self.pool.lock()
        {
            pool.push(conn);
        }
    }
}

/// A database handle shared by the role stores built from it.
///
/// File targets use a WAL writer and a configurable pool of read-only
/// connections. A memory target uses one private connection for both lanes.
#[derive(Clone)]
pub struct SqliteEntityStore {
    reader: ReaderTarget,
    writer: ConnectionLane,
}

impl SqliteEntityStore {
    pub const DEFAULT_READ_POOL_SIZE: usize = 4;

    /// Open or create a file-backed database with `DEFAULT_READ_POOL_SIZE`
    /// read-only connections. Its parent directory must exist.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_with_read_pool_size(path, Self::DEFAULT_READ_POOL_SIZE).await
    }

    /// Open or create a file-backed database with `read_pool_size` read-only
    /// connections and a dedicated WAL writer connection.
    pub async fn open_with_read_pool_size(
        path: impl AsRef<Path>,
        read_pool_size: usize,
    ) -> Result<Self, StoreError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&read_pool_size) {
            return Err(StoreError::new("invalid SQLite read pool size"));
        }
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || {
            let writer = Connection::open_with_flags(
                &path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
            )
            .map_err(StoreError::new)?;
            writer.busy_timeout(BUSY_TIMEOUT).map_err(StoreError::new)?;
            let mode: String = writer
                .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
                .map_err(StoreError::new)?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(StoreError::new(format!("SQLite requires WAL, got {mode}")));
            }
            writer
                .pragma_update(None, "synchronous", "FULL")
                .map_err(StoreError::new)?;

            let mut readers = Vec::with_capacity(read_pool_size);
            for _ in 0..read_pool_size {
                let reader = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .map_err(StoreError::new)?;
                reader.busy_timeout(BUSY_TIMEOUT).map_err(StoreError::new)?;
                readers.push(reader);
            }
            Ok(Self {
                reader: ReaderTarget::Pool {
                    connections: Arc::new(std::sync::Mutex::new(readers)),
                    available: Arc::new(Semaphore::new(read_pool_size)),
                    size: read_pool_size,
                },
                writer: Arc::new(Mutex::new(writer)),
            })
        })
        .await
        .map_err(StoreError::new)?
    }

    /// Open a private in-memory database retained by this handle and its clones.
    pub async fn memory() -> Result<Self, StoreError> {
        tokio::task::spawn_blocking(|| {
            let connection = Connection::open_in_memory().map_err(StoreError::new)?;
            let connection = Arc::new(Mutex::new(connection));
            Ok(Self {
                reader: ReaderTarget::Shared(connection.clone()),
                writer: connection,
            })
        })
        .await
        .map_err(StoreError::new)?
    }

    /// Number of read connections backing this store handle.
    pub fn read_pool_size(&self) -> usize {
        self.reader.size()
    }

    pub fn source_builder(&self) -> SqliteSourceStoreBuilder {
        SqliteSourceStoreBuilder { db: self.clone() }
    }

    pub fn view_builder(&self) -> SqliteViewStoreBuilder {
        SqliteViewStoreBuilder { db: self.clone() }
    }

    async fn initialize<K: 'static, E: 'static>(
        &self,
        table: &'static EntityTableSpec<K, E>,
    ) -> Result<(), StoreError> {
        run(&self.writer, move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::new)?;
            tx.execute_batch(table.init_sql).map_err(StoreError::new)?;
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS entity_store_revisions (
                    entity_table TEXT PRIMARY KEY NOT NULL,
                    sequence INTEGER NOT NULL
                )",
            )
            .map_err(StoreError::new)?;
            tx.execute(
                "INSERT INTO entity_store_revisions (entity_table, sequence) VALUES (?1, 0)
                 ON CONFLICT (entity_table) DO NOTHING",
                [table.name],
            )
            .map_err(StoreError::new)?;
            tx.commit().map_err(StoreError::new)
        })
        .await
        .map_err(StoreError::new)?
    }

    async fn read<K, E>(
        &self,
        table: &'static EntityTableSpec<K, E>,
        key: &K,
    ) -> Result<Option<Versioned<E>>, StoreError>
    where
        K: Clone + Send + 'static,
        E: DeserializeOwned + Send + 'static,
    {
        let key = key.clone();
        self.reader
            .run(move |conn| {
                let sql = format!(
                    "SELECT {}, {} FROM {} WHERE {}",
                    table.revision_column,
                    table.payload_column,
                    table.name,
                    table.key_predicate(),
                );
                let mut stmt = conn.prepare_cached(&sql).map_err(StoreError::new)?;
                let mut rows = stmt
                    .query((table.key_parts)(&key))
                    .map_err(StoreError::new)?;
                match rows.next().map_err(StoreError::new)? {
                    Some(row) => decode_record(row, 0),
                    None => Ok(None),
                }
            })
            .await
            .map_err(StoreError::new)?
    }

    async fn read_many<K, E>(
        &self,
        table: &'static EntityTableSpec<K, E>,
        keys: &[K],
    ) -> Result<ReadManyOutcome<K, E>, StoreError>
    where
        K: Clone + Send + 'static,
        E: DeserializeOwned + Send + 'static,
    {
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let mut keys = keys.iter().cloned().map(Some).collect::<Vec<_>>();
        self.reader
            .run(move |conn| {
                let mut results = Vec::with_capacity(keys.len());
                if keys.len() > READ_CHUNK_SIZE {
                    let tx = conn
                        .transaction_with_behavior(TransactionBehavior::Deferred)
                        .map_err(StoreError::new)?;
                    read_many_chunks(&tx, table, &mut keys, &mut results)?;
                    tx.finish().map_err(StoreError::new)?;
                } else {
                    read_many_chunks(conn, table, &mut keys, &mut results)?;
                }
                Ok(results)
            })
            .await
            .map_err(StoreError::new)?
    }

    async fn write<K, E>(
        &self,
        table: &'static EntityTableSpec<K, E>,
        request: &ConditionalWrite<K, E>,
    ) -> Result<WriteOutcome, StoreError>
    where
        K: Clone + Send + 'static,
        E: Clone + Serialize + Send + 'static,
    {
        let request = request.clone();
        run(&self.writer, move |conn| {
            let sql = WriteSql::new(table);
            if matches!(request, ConditionalWrite::Delete { .. }) {
                return sql.execute(conn, table, &request, 0);
            }

            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::new)?;
            let revision = reserve_revisions(&tx, table.name, 1)? + 1;
            let outcome = sql.execute(&tx, table, &request, revision)?;
            match outcome {
                WriteOutcome::Success => tx.commit(),
                WriteOutcome::Conflict => tx.rollback(),
            }
            .map_err(StoreError::new)?;
            Ok(outcome)
        })
        .await
        .map_err(StoreError::new)?
    }

    async fn write_many<K, E>(
        &self,
        table: &'static EntityTableSpec<K, E>,
        requests: &[ConditionalWrite<K, E>],
    ) -> Result<BulkWriteOutcome<K>, StoreError>
    where
        K: Clone + Ord + Send + 'static,
        E: Clone + Serialize + Send + 'static,
    {
        if requests.is_empty() {
            return Ok(empty_outcome());
        }
        let mut keys = BTreeSet::new();
        for request in requests {
            if !keys.insert(table.request_key(request)) {
                return Err(StoreError::new("SQLite bulk write repeats an entity key"));
            }
        }

        let owned = requests.to_vec();
        match run(&self.writer, move |conn| write_batch(conn, table, owned)).await {
            Ok(outcome) => outcome,
            Err(error) => {
                let mut outcome = empty_outcome();
                record_unresolved(
                    &mut outcome,
                    requests
                        .iter()
                        .map(|request| table.request_key(request).clone()),
                    StoreError::new(error),
                );
                Ok(outcome)
            }
        }
    }
}

async fn run<T: Send + 'static>(
    lane: &ConnectionLane,
    work: impl FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
) -> Result<Result<T, StoreError>, JoinError> {
    let mut connection = lane.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        if !connection.is_autocommit() {
            return Err(StoreError::new(
                "SQLite connection has an unresolved transaction",
            ));
        }
        work(&mut connection)
    })
    .await
}

fn read_many_chunks<K, E: DeserializeOwned>(
    conn: &Connection,
    table: &EntityTableSpec<K, E>,
    keys: &mut [Option<K>],
    results: &mut ReadManyOutcome<K, E>,
) -> Result<(), StoreError> {
    for chunk in keys.chunks_mut(READ_CHUNK_SIZE) {
        let sql = table.bulk_read_sql(chunk.len());
        let mut stmt = conn.prepare_cached(&sql).map_err(StoreError::new)?;
        let params = chunk
            .iter()
            .flat_map(|key| (table.key_parts)(key.as_ref().expect("unread key")));
        let mut rows = stmt
            .query(params_from_iter(params))
            .map_err(StoreError::new)?;
        while let Some(row) = rows.next().map_err(StoreError::new)? {
            let slot: u16 = row.get(0).map_err(StoreError::new)?;
            let record = decode_record(row, 1)?;
            let key = chunk[usize::from(slot)]
                .take()
                .expect("one result per request slot");
            results.push((key, record));
        }
    }
    Ok(())
}

fn decode_record<E: DeserializeOwned>(
    row: &Row<'_>,
    revision_column: usize,
) -> Result<Option<Versioned<E>>, StoreError> {
    let revision: Option<Vec<u8>> = row.get(revision_column).map_err(StoreError::new)?;
    revision
        .map(|bytes| {
            let payload: String = row.get(revision_column + 1).map_err(StoreError::new)?;
            Ok(Versioned {
                revision: StoreRevision::new(bytes),
                state: serde_json::from_str(&payload).map_err(StoreError::corrupt_record)?,
            })
        })
        .transpose()
}

struct EntityTableSpec<K, E> {
    name: &'static str,
    key_columns: [&'static str; 3],
    revision_column: &'static str,
    payload_column: &'static str,
    pending_since_column: &'static str,
    init_sql: &'static str,
    key_parts: fn(&K) -> [&str; 3],
    state_key: fn(&E) -> &K,
    pending_since: fn(&E) -> Option<Timestamp>,
}

impl<K, E> EntityTableSpec<K, E> {
    fn request_key<'a>(&self, request: &'a ConditionalWrite<K, E>) -> &'a K {
        match request {
            ConditionalWrite::Put { state, .. } => (self.state_key)(state),
            ConditionalWrite::Delete { entity, .. } => entity,
        }
    }

    fn key_predicate(&self) -> String {
        let [key0, key1, key2] = self.key_columns;
        format!("{key0} = ? AND {key1} = ? AND {key2} = ?")
    }

    fn bulk_read_sql(&self, count: usize) -> String {
        let values = (0..count)
            .map(|slot| format!("({slot}, ?, ?, ?)"))
            .collect::<Vec<_>>()
            .join(", ");
        let [key0, key1, key2] = self.key_columns;
        format!(
            "WITH requested(slot, k0, k1, k2) AS (VALUES {values})
             SELECT r.slot, e.{revision}, e.{payload}
             FROM requested AS r LEFT JOIN {name} AS e
               ON e.{key0} = r.k0 AND e.{key1} = r.k1 AND e.{key2} = r.k2",
            revision = self.revision_column,
            payload = self.payload_column,
            name = self.name,
        )
    }
}

struct WriteSql {
    insert: String,
    update: String,
    delete: String,
}

impl WriteSql {
    fn new<K, E>(table: &EntityTableSpec<K, E>) -> Self {
        let name = table.name;
        let columns = table.key_columns.join(", ");
        let predicate = table.key_predicate();
        let revision = table.revision_column;
        let payload = table.payload_column;
        let pending_since = table.pending_since_column;
        Self {
            insert: format!(
                "INSERT INTO {name} ({columns}, {revision}, {payload}, {pending_since})
                 VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT ({columns}) DO NOTHING"
            ),
            update: format!(
                "UPDATE {name} SET {revision} = ?, {payload} = ?, {pending_since} = ?
                 WHERE {predicate} AND {revision} = ?"
            ),
            delete: format!("DELETE FROM {name} WHERE {predicate} AND {revision} = ?"),
        }
    }

    fn execute<K, E: Serialize>(
        &self,
        conn: &Connection,
        table: &EntityTableSpec<K, E>,
        request: &ConditionalWrite<K, E>,
        revision: i64,
    ) -> Result<WriteOutcome, StoreError> {
        let [key0, key1, key2] = (table.key_parts)(table.request_key(request));
        let changed = match request {
            ConditionalWrite::Put { expected, state } => {
                let payload = serde_json::to_string(state).map_err(StoreError::new)?;
                let pending_since = (table.pending_since)(state).map(u64::to_be_bytes);
                let pending_since = pending_since.as_ref().map(|bytes| bytes.as_slice());
                let revision = revision.to_be_bytes();
                match expected {
                    None => conn.prepare_cached(&self.insert).and_then(|mut stmt| {
                        stmt.execute(params![
                            key0,
                            key1,
                            key2,
                            &revision[..],
                            payload,
                            pending_since
                        ])
                    }),
                    Some(expected) => conn.prepare_cached(&self.update).and_then(|mut stmt| {
                        stmt.execute(params![
                            &revision[..],
                            payload,
                            pending_since,
                            key0,
                            key1,
                            key2,
                            expected.as_bytes(),
                        ])
                    }),
                }
            }
            ConditionalWrite::Delete { expected, .. } => conn
                .prepare_cached(&self.delete)
                .and_then(|mut stmt| stmt.execute(params![key0, key1, key2, expected.as_bytes()])),
        }
        .map_err(StoreError::new)?;
        Ok(if changed == 0 {
            WriteOutcome::Conflict
        } else {
            WriteOutcome::Success
        })
    }
}

/// Reserve a range once per transaction and return its exclusive lower bound.
/// Readers can only obtain tokens from committed records.
fn reserve_revisions(conn: &Connection, table: &str, count: i64) -> Result<i64, StoreError> {
    conn.query_row(
        "UPDATE entity_store_revisions SET sequence = sequence + ?1
         WHERE entity_table = ?2 AND sequence <= ?3
         RETURNING sequence",
        params![count, table, i64::MAX - count],
        |row| row.get::<_, i64>(0),
    )
    .map(|end| end - count)
    .map_err(StoreError::new)
}

fn empty_outcome<K>() -> BulkWriteOutcome<K> {
    BulkWriteOutcome {
        successes: Vec::new(),
        conflicts: Vec::new(),
        store_errors: Vec::new(),
    }
}

fn record_unresolved<K>(
    outcome: &mut BulkWriteOutcome<K>,
    skipped: impl IntoIterator<Item = K>,
    error: StoreError,
) {
    let error = Arc::new(error);
    outcome.store_errors.extend(
        outcome
            .successes
            .drain(..)
            .chain(skipped)
            .map(|key| (key, StoreError::new(error.clone()))),
    );
}

fn write_batch<K: Clone, E: Serialize>(
    conn: &mut Connection,
    table: &EntityTableSpec<K, E>,
    requests: Vec<ConditionalWrite<K, E>>,
) -> Result<BulkWriteOutcome<K>, StoreError> {
    let sql = WriteSql::new(table);
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::new)?;
    let puts = requests
        .iter()
        .filter(|request| matches!(request, ConditionalWrite::Put { .. }))
        .count();
    let mut revision = if puts == 0 {
        0
    } else {
        reserve_revisions(
            &tx,
            table.name,
            i64::try_from(puts).map_err(StoreError::new)?,
        )?
    };
    let mut outcome = empty_outcome();
    let mut requests = requests.into_iter();
    while let Some(request) = requests.next() {
        let key = table.request_key(&request).clone();
        if matches!(request, ConditionalWrite::Put { .. }) {
            revision += 1;
        }
        match sql.execute(&tx, table, &request, revision) {
            Ok(WriteOutcome::Success) => outcome.successes.push(key),
            Ok(WriteOutcome::Conflict) => outcome.conflicts.push(key),
            Err(error) if tx.is_autocommit() => {
                record_unresolved(
                    &mut outcome,
                    std::iter::once(key)
                        .chain(requests.map(|request| table.request_key(&request).clone())),
                    error,
                );
                return Ok(outcome);
            }
            Err(error) => outcome.store_errors.push((key, error)),
        }
    }
    if let Err(error) = tx.commit() {
        record_unresolved(&mut outcome, [], StoreError::new(error));
    }
    Ok(outcome)
}
