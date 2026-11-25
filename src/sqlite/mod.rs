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
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params, params_from_iter};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    task::JoinError,
};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const READ_CHUNK_SIZE: usize = 256;
const PADDED_READ_SHAPES: usize = 9; // 2^0 ..= 2^8 (1 ..= 256)

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// Encode an unsigned `Timestamp` as an order-preserving signed SQLite `INTEGER`.
fn encode_ts(ts: Timestamp) -> i64 {
    (ts ^ (1u64 << 63)) as i64
}

type ConnectionLane = Arc<Mutex<Connection>>;
type RawRecord = (Vec<u8>, String);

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
        tokio::task::spawn_blocking(move || {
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
        let raw: Option<RawRecord> = self
            .reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached(&table.sql().point_read)
                    .map_err(StoreError::new)?;
                let mut rows = stmt
                    .query((table.key_parts)(&key))
                    .map_err(StoreError::new)?;
                match rows.next().map_err(StoreError::new)? {
                    Some(row) => {
                        let revision: Vec<u8> = row.get(0).map_err(StoreError::new)?;
                        let payload: String = row.get(1).map_err(StoreError::new)?;
                        Ok(Some((revision, payload)))
                    }
                    None => Ok(None),
                }
            })
            .await
            .map_err(StoreError::new)??;

        raw.map(decode_raw_record).transpose()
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
        let raw_results: Vec<(K, Option<RawRecord>)> = self
            .reader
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
            .map_err(StoreError::new)??;

        let mut decoded = Vec::with_capacity(raw_results.len());
        for (key, raw) in raw_results {
            decoded.push((key, raw.map(decode_raw_record).transpose()?));
        }
        Ok(decoded)
    }

    async fn write<K, E>(
        &self,
        table: &'static EntityTableSpec<K, E>,
        request: &ConditionalWrite<K, E>,
    ) -> Result<WriteOutcome, StoreError>
    where
        K: Clone + Send + 'static,
        E: Serialize + Send + 'static,
    {
        let prepared = prepare_write(table, request)?;
        if matches!(prepared.kind, PreparedWriteKind::Conflict) {
            return Ok(WriteOutcome::Conflict);
        }
        run(&self.writer, move |conn| prepared.execute(conn, table))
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
        E: Serialize + Send + 'static,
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

        let mut prepared = Vec::with_capacity(requests.len());
        for request in requests {
            prepared.push(prepare_write(table, request)?);
        }

        match run(&self.writer, move |conn| write_batch(conn, table, prepared)).await {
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

fn read_many_chunks<K, E>(
    conn: &Connection,
    table: &EntityTableSpec<K, E>,
    keys: &mut [Option<K>],
    results: &mut Vec<(K, Option<RawRecord>)>,
) -> Result<(), StoreError> {
    for chunk in keys.chunks_mut(READ_CHUNK_SIZE) {
        let padded = chunk.len().next_power_of_two();
        let shape_idx = padded.trailing_zeros() as usize;
        let mut stmt = conn
            .prepare_cached(&table.sql().padded_bulk_reads[shape_idx])
            .map_err(StoreError::new)?;
        let pad_params = (padded - chunk.len()) * 3;
        let params = chunk
            .iter()
            .flat_map(|key| {
                (table.key_parts)(key.as_ref().expect("unread key"))
                    .into_iter()
                    .map(Some)
            })
            .chain(std::iter::repeat_n(None, pad_params));
        let mut rows = stmt
            .query(params_from_iter(params))
            .map_err(StoreError::new)?;
        collect_raw_rows(&mut rows, chunk, results)?;
    }
    Ok(())
}

fn collect_raw_rows<K>(
    rows: &mut rusqlite::Rows<'_>,
    chunk: &mut [Option<K>],
    results: &mut Vec<(K, Option<RawRecord>)>,
) -> Result<(), StoreError> {
    while let Some(row) = rows.next().map_err(StoreError::new)? {
        let slot: u16 = row.get(0).map_err(StoreError::new)?;
        let revision: Option<Vec<u8>> = row.get(1).map_err(StoreError::new)?;
        let raw = revision
            .map(|bytes| {
                let payload: String = row.get(2).map_err(StoreError::new)?;
                Ok::<_, StoreError>((bytes, payload))
            })
            .transpose()?;
        let key = chunk[usize::from(slot)]
            .take()
            .expect("one result per request slot");
        results.push((key, raw));
    }
    Ok(())
}

fn decode_raw_record<E: DeserializeOwned>(
    (bytes, payload): RawRecord,
) -> Result<Versioned<E>, StoreError> {
    Ok(Versioned {
        revision: StoreRevision::new(bytes),
        state: serde_json::from_str(&payload).map_err(StoreError::corrupt_record)?,
    })
}

struct TableSql {
    point_read: String,
    insert: String,
    update: String,
    delete: String,
    padded_bulk_reads: [String; PADDED_READ_SHAPES],
}

struct EntityTableSpec<K, E> {
    name: &'static str,
    key_columns: [&'static str; 3],
    revision_column: &'static str,
    payload_column: &'static str,
    pending_since_column: &'static str,
    eligible_at_column: Option<&'static str>,
    init_sql: &'static str,
    key_parts: fn(&K) -> [&str; 3],
    state_key: fn(&E) -> &K,
    pending_since: fn(&E) -> Option<Timestamp>,
    eligible_at: Option<fn(&E) -> Option<Timestamp>>,
    sql: OnceLock<TableSql>,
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

    fn sql(&self) -> &TableSql {
        self.sql.get_or_init(|| {
            let name = self.name;
            let columns = self.key_columns.join(", ");
            let predicate = self.key_predicate();
            let revision = self.revision_column;
            let payload = self.payload_column;
            let pending_since = self.pending_since_column;

            let (insert, update) = match self.eligible_at_column {
                Some(eligible_at) => (
                    format!(
                        "INSERT INTO {name} ({columns}, {revision}, {payload}, {pending_since}, {eligible_at})
                         VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT ({columns}) DO NOTHING"
                    ),
                    format!(
                        "UPDATE {name} SET {revision} = ?, {payload} = ?, {pending_since} = ?, {eligible_at} = ?
                         WHERE {predicate} AND {revision} = ?"
                    ),
                ),
                None => (
                    format!(
                        "INSERT INTO {name} ({columns}, {revision}, {payload}, {pending_since})
                         VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT ({columns}) DO NOTHING"
                    ),
                    format!(
                        "UPDATE {name} SET {revision} = ?, {payload} = ?, {pending_since} = ?
                         WHERE {predicate} AND {revision} = ?"
                    ),
                ),
            };

            let padded_bulk_reads = std::array::from_fn(|idx| {
                let count = 1usize << idx;
                self.padded_bulk_read_sql(count)
            });

            TableSql {
                point_read: format!(
                    "SELECT {revision}, {payload} FROM {name} WHERE {predicate}"
                ),
                insert,
                update,
                delete: format!("DELETE FROM {name} WHERE {predicate} AND {revision} = ?"),
                padded_bulk_reads,
            }
        })
    }

    fn padded_bulk_read_sql(&self, count: usize) -> String {
        let values = (0..count)
            .map(|slot| format!("({slot}, ?, ?, ?)"))
            .collect::<Vec<_>>()
            .join(", ");
        let [key0, key1, key2] = self.key_columns;
        format!(
            "WITH requested(slot, k0, k1, k2) AS (VALUES {values})
             SELECT r.slot, e.{revision}, e.{payload}
             FROM requested AS r LEFT JOIN {name} AS e
               ON e.{key0} = r.k0 AND e.{key1} = r.k1 AND e.{key2} = r.k2
             WHERE r.k0 IS NOT NULL",
            revision = self.revision_column,
            payload = self.payload_column,
            name = self.name,
        )
    }
}

struct PreparedWrite<K> {
    key: K,
    kind: PreparedWriteKind,
}

enum PreparedWriteKind {
    Insert {
        revision: [u8; 8],
        payload: String,
        pending_since: Option<i64>,
        eligible_at: Option<i64>,
    },
    Update {
        expected: StoreRevision,
        revision: [u8; 8],
        payload: String,
        pending_since: Option<i64>,
        eligible_at: Option<i64>,
    },
    Delete {
        expected: StoreRevision,
    },
    Conflict,
}

fn prepare_write<K: Clone, E: Serialize>(
    table: &EntityTableSpec<K, E>,
    request: &ConditionalWrite<K, E>,
) -> Result<PreparedWrite<K>, StoreError> {
    let key = table.request_key(request).clone();
    let kind = match request {
        ConditionalWrite::Put { expected, state } => match expected {
            None => PreparedWriteKind::Insert {
                revision: now_nanos().to_be_bytes(),
                payload: serde_json::to_string(state).map_err(StoreError::new)?,
                pending_since: (table.pending_since)(state).map(encode_ts),
                eligible_at: table.eligible_at.and_then(|f| f(state)).map(encode_ts),
            },
            Some(expected) => match <[u8; 8]>::try_from(expected.as_bytes()) {
                Ok(bytes) => {
                    let next = u64::from_be_bytes(bytes)
                        .checked_add(1)
                        .ok_or_else(|| StoreError::new("SQLite revision overflow"))?;
                    PreparedWriteKind::Update {
                        expected: expected.clone(),
                        revision: next.to_be_bytes(),
                        payload: serde_json::to_string(state).map_err(StoreError::new)?,
                        pending_since: (table.pending_since)(state).map(encode_ts),
                        eligible_at: table.eligible_at.and_then(|f| f(state)).map(encode_ts),
                    }
                }
                Err(_) => PreparedWriteKind::Conflict,
            },
        },
        ConditionalWrite::Delete { expected, .. } => PreparedWriteKind::Delete {
            expected: expected.clone(),
        },
    };
    Ok(PreparedWrite { key, kind })
}

impl<K> PreparedWrite<K> {
    fn execute<E>(
        &self,
        conn: &Connection,
        table: &EntityTableSpec<K, E>,
    ) -> Result<WriteOutcome, StoreError> {
        let [key0, key1, key2] = (table.key_parts)(&self.key);
        let sql = table.sql();
        let has_eligible_at = table.eligible_at_column.is_some();
        let changed = match &self.kind {
            PreparedWriteKind::Insert {
                revision,
                payload,
                pending_since,
                eligible_at,
            } => conn.prepare_cached(&sql.insert).and_then(|mut stmt| {
                if has_eligible_at {
                    stmt.execute(params![
                        key0,
                        key1,
                        key2,
                        &revision[..],
                        payload,
                        pending_since,
                        eligible_at
                    ])
                } else {
                    stmt.execute(params![
                        key0,
                        key1,
                        key2,
                        &revision[..],
                        payload,
                        pending_since
                    ])
                }
            }),
            PreparedWriteKind::Update {
                expected,
                revision,
                payload,
                pending_since,
                eligible_at,
            } => conn.prepare_cached(&sql.update).and_then(|mut stmt| {
                if has_eligible_at {
                    stmt.execute(params![
                        &revision[..],
                        payload,
                        pending_since,
                        eligible_at,
                        key0,
                        key1,
                        key2,
                        expected.as_bytes(),
                    ])
                } else {
                    stmt.execute(params![
                        &revision[..],
                        payload,
                        pending_since,
                        key0,
                        key1,
                        key2,
                        expected.as_bytes(),
                    ])
                }
            }),
            PreparedWriteKind::Delete { expected } => conn
                .prepare_cached(&sql.delete)
                .and_then(|mut stmt| stmt.execute(params![key0, key1, key2, expected.as_bytes()])),
            PreparedWriteKind::Conflict => return Ok(WriteOutcome::Conflict),
        }
        .map_err(StoreError::new)?;
        Ok(if changed == 0 {
            WriteOutcome::Conflict
        } else {
            WriteOutcome::Success
        })
    }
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

fn write_batch<K: Clone, E>(
    conn: &mut Connection,
    table: &EntityTableSpec<K, E>,
    prepared: Vec<PreparedWrite<K>>,
) -> Result<BulkWriteOutcome<K>, StoreError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::new)?;
    let mut outcome = empty_outcome();
    let mut items = prepared.into_iter();
    while let Some(item) = items.next() {
        match item.execute(&tx, table) {
            Ok(WriteOutcome::Success) => outcome.successes.push(item.key),
            Ok(WriteOutcome::Conflict) => outcome.conflicts.push(item.key),
            Err(error) if tx.is_autocommit() => {
                record_unresolved(
                    &mut outcome,
                    std::iter::once(item.key).chain(items.map(|item| item.key)),
                    error,
                );
                return Ok(outcome);
            }
            Err(error) => outcome.store_errors.push((item.key, error)),
        }
    }
    if let Err(error) = tx.commit() {
        record_unresolved(&mut outcome, [], StoreError::new(error));
    }
    Ok(outcome)
}
