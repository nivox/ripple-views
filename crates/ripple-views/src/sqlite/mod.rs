//! SQLite entity state stores with independently selectable database targets.

mod lifecycle;
mod project;
mod source;
mod view;

pub use lifecycle::{SqliteLifecycleStoreBuilder, SqliteLifecycleTaskStore};
pub use project::{SqliteProjectStore, SqliteProjectStoreBuilder};
pub use source::{SqliteSourceEntityStore, SqliteSourceStoreBuilder};
pub use view::{SqliteViewEntityStore, SqliteViewStoreBuilder};

use crate::{
    model::{Timestamp, WallTime},
    store::{
        BulkWriteOutcome, ConditionalWrite, PendingEntry, ReadManyOutcome, StoreError,
        StoreRevision, Versioned, WriteOutcome,
    },
};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params_from_iter, types::ValueRef};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    task::JoinError,
};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const READ_CHUNK_SIZE: usize = 256;
const PADDED_READ_SHAPES: usize = 9; // 2^0 ..= 2^8 (1 ..= 256)

/// Encode an unsigned `Timestamp` as an order-preserving signed SQLite `INTEGER`.
fn encode_ts(ts: Timestamp) -> i64 {
    (ts ^ (1u64 << 63)) as i64
}

/// Decode an order-preserving signed SQLite `INTEGER` back into an unsigned `Timestamp`.
fn decode_ts(encoded: i64) -> Timestamp {
    (encoded as u64) ^ (1u64 << 63)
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

    pub fn lifecycle_builder(&self) -> SqliteLifecycleStoreBuilder {
        SqliteLifecycleStoreBuilder { db: self.clone() }
    }

    pub fn project_builder(&self) -> SqliteProjectStoreBuilder {
        SqliteProjectStoreBuilder { db: self.clone() }
    }

    async fn initialize<K: 'static, E: 'static, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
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

    async fn read<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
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
                    .query(params_from_iter((table.key_parts)(&key)))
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

    async fn read_many<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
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

    async fn write<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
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

    async fn write_many<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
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

    async fn scan_settled<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(K, StoreRevision)>, StoreError>
    where
        K: Send + 'static,
    {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let encoded_cutoff = encode_ts(cutoff.0);
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached(&table.sql().scan_settled)
                    .map_err(StoreError::new)?;
                let mut rows = stmt
                    .query(rusqlite::params![encoded_cutoff, limit_i64])
                    .map_err(StoreError::new)?;
                let mut results = Vec::new();
                while let Some(row) = rows.next().map_err(StoreError::new)? {
                    let key = (table.decode_key)(row).map_err(StoreError::new)?;
                    let revision: Vec<u8> = row.get(N).map_err(StoreError::new)?;
                    results.push((key, StoreRevision::new(revision)));
                }
                Ok(results)
            })
            .await
            .map_err(StoreError::new)?
    }

    async fn scan_pending<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
        after: Option<&PendingEntry<K>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<K>>, StoreError>
    where
        K: Clone + Send + 'static,
    {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let after = after.cloned();
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.reader
            .run(move |conn| {
                let mut results = Vec::new();
                match after {
                    None => {
                        let mut stmt = conn
                            .prepare_cached(&table.sql().scan_pending_head)
                            .map_err(StoreError::new)?;
                        let mut rows = stmt
                            .query(rusqlite::params![limit_i64])
                            .map_err(StoreError::new)?;
                        collect_pending_rows(table, &mut rows, &mut results)?;
                    }
                    Some(cursor) => {
                        let mut stmt = conn
                            .prepare_cached(&table.sql().scan_pending_after)
                            .map_err(StoreError::new)?;
                        let key_parts = (table.key_parts)(&cursor.key);
                        let encoded_eligible = encode_ts(cursor.eligible_at);
                        let encoded_pending = encode_ts(cursor.pending_since);
                        let mut params: Vec<SqlValue<'_>> = Vec::with_capacity(N + 3);
                        params.push(SqlValue(ValueRef::Integer(encoded_eligible)));
                        params.push(SqlValue(ValueRef::Integer(encoded_pending)));
                        params.extend(key_parts.iter().map(|s| SqlValue(ValueRef::from(*s))));
                        params.push(SqlValue(ValueRef::Integer(limit_i64)));
                        let mut rows = stmt
                            .query(params_from_iter(params))
                            .map_err(StoreError::new)?;
                        collect_pending_rows(table, &mut rows, &mut results)?;
                    }
                }
                Ok(results)
            })
            .await
            .map_err(StoreError::new)?
    }

    async fn scan_failed<K, E, const N: usize>(
        &self,
        table: &'static EntityTableSpec<K, E, N>,
        filters: &[(&'static str, Option<&str>)],
        limit: usize,
    ) -> Result<Vec<PendingEntry<K>>, StoreError>
    where
        K: Send + 'static,
    {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let owned_filters: Vec<(&'static str, Option<String>)> = filters
            .iter()
            .map(|(col, val)| (*col, val.map(ToOwned::to_owned)))
            .collect();
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.reader
            .run(move |conn| {
                let mut sql = format!(
                    "SELECT {keys}, {eligible_at}, {pending_since} FROM {name} WHERE {failed} = 1",
                    keys = table.key_columns.join(", "),
                    eligible_at = table.eligible_at_column,
                    pending_since = table.pending_since_column,
                    name = table.name,
                    failed = table.failed_column,
                );
                let mut order_cols = Vec::new();
                for (col, val) in &owned_filters {
                    if val.is_some() {
                        sql.push_str(" AND ");
                        sql.push_str(col);
                        sql.push_str(" = ?");
                    } else {
                        order_cols.push(format!("{col} ASC"));
                    }
                }
                order_cols.push(format!("{} ASC", table.eligible_at_column));
                sql.push_str(" ORDER BY ");
                sql.push_str(&order_cols.join(", "));
                sql.push_str(" LIMIT ?");

                let mut params: Vec<SqlValue<'_>> = owned_filters
                    .iter()
                    .filter_map(|(_, val)| val.as_deref().map(|s| SqlValue(ValueRef::from(s))))
                    .collect();
                params.push(SqlValue(ValueRef::Integer(limit_i64)));

                let mut stmt = conn.prepare_cached(&sql).map_err(StoreError::new)?;
                let mut rows = stmt
                    .query(params_from_iter(params))
                    .map_err(StoreError::new)?;
                let mut results = Vec::new();
                collect_pending_rows(table, &mut rows, &mut results)?;
                Ok(results)
            })
            .await
            .map_err(StoreError::new)?
    }

    async fn delete_prefix_batch(
        &self,
        table_name: &'static str,
        predicates: &[(&'static str, &str)],
        limit: usize,
    ) -> Result<usize, StoreError> {
        if limit == 0 {
            return Ok(0);
        }
        let owned: Vec<(&'static str, String)> = predicates
            .iter()
            .map(|(col, val)| (*col, (*val).to_owned()))
            .collect();
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        run(&self.writer, move |conn| {
            let where_clause = owned
                .iter()
                .map(|(col, _)| format!("{col} = ?"))
                .collect::<Vec<_>>()
                .join(" AND ");
            let sql = format!(
                "DELETE FROM {table_name} WHERE rowid IN (SELECT rowid FROM {table_name} WHERE {where_clause} LIMIT ?)"
            );
            let mut params: Vec<SqlValue<'_>> = owned
                .iter()
                .map(|(_, val)| SqlValue(ValueRef::from(val.as_str())))
                .collect();
            params.push(SqlValue(ValueRef::Integer(limit_i64)));
            let mut stmt = conn.prepare_cached(&sql).map_err(StoreError::new)?;
            stmt.execute(params_from_iter(params))
                .map_err(StoreError::new)
        })
        .await
        .map_err(StoreError::new)?
    }
}

fn collect_pending_rows<K, E, const N: usize>(
    table: &EntityTableSpec<K, E, N>,
    rows: &mut rusqlite::Rows<'_>,
    results: &mut Vec<PendingEntry<K>>,
) -> Result<(), StoreError> {
    while let Some(row) = rows.next().map_err(StoreError::new)? {
        let key = (table.decode_key)(row).map_err(StoreError::new)?;
        let eligible_raw: i64 = row.get(N).map_err(StoreError::new)?;
        let pending_raw: Option<i64> = row.get(N + 1).map_err(StoreError::new)?;
        let eligible_at = decode_ts(eligible_raw);
        let pending_since = pending_raw.map_or(eligible_at, decode_ts);
        results.push(PendingEntry {
            eligible_at,
            pending_since,
            key,
        });
    }
    Ok(())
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

fn read_many_chunks<K, E, const N: usize>(
    conn: &Connection,
    table: &EntityTableSpec<K, E, N>,
    keys: &mut [Option<K>],
    results: &mut Vec<(K, Option<RawRecord>)>,
) -> Result<(), StoreError> {
    for chunk in keys.chunks_mut(READ_CHUNK_SIZE) {
        let padded = chunk.len().next_power_of_two();
        let shape_idx = padded.trailing_zeros() as usize;
        let mut stmt = conn
            .prepare_cached(&table.sql().padded_bulk_reads[shape_idx])
            .map_err(StoreError::new)?;
        let pad_params = (padded - chunk.len()) * N;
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
    scan_settled: String,
    scan_pending_head: String,
    scan_pending_after: String,
    padded_bulk_reads: [String; PADDED_READ_SHAPES],
}

struct EntityTableSpec<K, E, const N: usize> {
    name: &'static str,
    key_columns: [&'static str; N],
    revision_column: &'static str,
    payload_column: &'static str,
    pending_since_column: &'static str,
    eligible_at_column: &'static str,
    failed_column: &'static str,
    settled_at_column: &'static str,
    init_sql: &'static str,
    key_parts: fn(&K) -> [&str; N],
    decode_key: fn(&rusqlite::Row<'_>) -> rusqlite::Result<K>,
    state_key: fn(&E) -> &K,
    pending_since: fn(&E) -> Option<Timestamp>,
    eligible_at: fn(&E) -> Option<Timestamp>,
    has_failure: fn(&E) -> bool,
    settled_at: fn(&E) -> Option<WallTime>,
    sql: OnceLock<TableSql>,
}

impl<K, E, const N: usize> EntityTableSpec<K, E, N> {
    fn request_key<'a>(&self, request: &'a ConditionalWrite<K, E>) -> &'a K {
        match request {
            ConditionalWrite::Put { state, .. } => (self.state_key)(state),
            ConditionalWrite::Delete { entity, .. } => entity,
        }
    }

    fn key_predicate(&self) -> String {
        self.key_columns
            .iter()
            .map(|col| format!("{col} = ?"))
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    fn sql(&self) -> &TableSql {
        self.sql.get_or_init(|| {
            let name = self.name;
            let columns = self.key_columns.join(", ");
            let columns_asc = self
                .key_columns
                .iter()
                .map(|col| format!("{col} ASC"))
                .collect::<Vec<_>>()
                .join(", ");
            let predicate = self.key_predicate();
            let revision = self.revision_column;
            let payload = self.payload_column;
            let pending_since = self.pending_since_column;
            let eligible_at = self.eligible_at_column;
            let failed = self.failed_column;
            let settled_at = self.settled_at_column;

            let placeholders = vec!["?"; N + 6].join(", ");
            let insert = format!(
                "INSERT INTO {name} ({columns}, {revision}, {payload}, {pending_since}, {eligible_at}, {failed}, {settled_at})
                 VALUES ({placeholders}) ON CONFLICT ({columns}) DO NOTHING"
            );
            let update = format!(
                "UPDATE {name} SET {revision} = ?, {payload} = ?, {pending_since} = ?, {eligible_at} = ?, {failed} = ?, {settled_at} = ?
                 WHERE {predicate} AND {revision} = ?"
            );
            let key_qmarks = vec!["?"; N].join(", ");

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
                scan_settled: format!(
                    "SELECT {columns}, {revision} FROM {name} WHERE {settled_at} IS NOT NULL AND {settled_at} <= ? ORDER BY {settled_at} ASC LIMIT ?"
                ),
                scan_pending_head: format!(
                    "SELECT {columns}, {eligible_at}, {pending_since} FROM {name}
                     WHERE {eligible_at} IS NOT NULL
                     ORDER BY {eligible_at} ASC, {pending_since} ASC, {columns_asc}
                     LIMIT ?"
                ),
                scan_pending_after: format!(
                    "SELECT {columns}, {eligible_at}, {pending_since} FROM {name}
                     WHERE {eligible_at} IS NOT NULL AND ({eligible_at}, {pending_since}, {columns}) > (?, ?, {key_qmarks})
                     ORDER BY {eligible_at} ASC, {pending_since} ASC, {columns_asc}
                     LIMIT ?"
                ),
                padded_bulk_reads,
            }
        })
    }

    fn padded_bulk_read_sql(&self, count: usize) -> String {
        let qmarks = vec!["?"; N].join(", ");
        let values = (0..count)
            .map(|slot| format!("({slot}, {qmarks})"))
            .collect::<Vec<_>>()
            .join(", ");
        let req_cols = (0..N)
            .map(|i| format!("k{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let join_cond = self
            .key_columns
            .iter()
            .enumerate()
            .map(|(i, col)| format!("e.{col} = r.k{i}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        format!(
            "WITH requested(slot, {req_cols}) AS (VALUES {values})
             SELECT r.slot, e.{revision}, e.{payload}
             FROM requested AS r LEFT JOIN {name} AS e
               ON {join_cond}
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
        revision: StoreRevision,
        payload: String,
        pending_since: Option<i64>,
        eligible_at: Option<i64>,
        failed: i64,
        settled_at: Option<i64>,
    },
    Update {
        expected: StoreRevision,
        revision: StoreRevision,
        payload: String,
        pending_since: Option<i64>,
        eligible_at: Option<i64>,
        failed: i64,
        settled_at: Option<i64>,
    },
    Delete {
        expected: StoreRevision,
        revision: StoreRevision,
    },
    Conflict,
}

fn prepare_write<K: Clone, E: Serialize, const N: usize>(
    table: &EntityTableSpec<K, E, N>,
    request: &ConditionalWrite<K, E>,
) -> Result<PreparedWrite<K>, StoreError> {
    let key = table.request_key(request).clone();
    let kind = match request {
        ConditionalWrite::Put { expected, state } => match expected {
            None => PreparedWriteKind::Insert {
                revision: StoreRevision::initial(),
                payload: serde_json::to_string(state).map_err(StoreError::new)?,
                pending_since: (table.pending_since)(state).map(encode_ts),
                eligible_at: (table.eligible_at)(state).map(encode_ts),
                failed: i64::from((table.has_failure)(state)),
                settled_at: (table.settled_at)(state).map(|w| encode_ts(w.0)),
            },
            Some(expected) => match expected.next() {
                Some(revision) => PreparedWriteKind::Update {
                    expected: expected.clone(),
                    revision,
                    payload: serde_json::to_string(state).map_err(StoreError::new)?,
                    pending_since: (table.pending_since)(state).map(encode_ts),
                    eligible_at: (table.eligible_at)(state).map(encode_ts),
                    failed: i64::from((table.has_failure)(state)),
                    settled_at: (table.settled_at)(state).map(|w| encode_ts(w.0)),
                },
                None => PreparedWriteKind::Conflict,
            },
        },
        ConditionalWrite::Delete { expected, .. } => match expected.next() {
            Some(revision) => PreparedWriteKind::Delete {
                expected: expected.clone(),
                revision,
            },
            None => PreparedWriteKind::Conflict,
        },
    };
    Ok(PreparedWrite { key, kind })
}

impl<K> PreparedWrite<K> {
    fn execute<E, const N: usize>(
        &self,
        conn: &Connection,
        table: &EntityTableSpec<K, E, N>,
    ) -> Result<WriteOutcome, StoreError> {
        let key_parts = (table.key_parts)(&self.key);
        let sql = table.sql();
        let (changed, revision) = match &self.kind {
            PreparedWriteKind::Insert {
                revision,
                payload,
                pending_since,
                eligible_at,
                failed,
                settled_at,
            } => (
                conn.prepare_cached(&sql.insert).and_then(|mut stmt| {
                    let mut params: Vec<SqlValue<'_>> = key_parts
                        .iter()
                        .map(|s| SqlValue(ValueRef::from(*s)))
                        .collect();
                    params.push(SqlValue(ValueRef::from(revision.as_bytes())));
                    params.push(SqlValue(ValueRef::from(payload.as_str())));
                    params.push(SqlValue(opt_i64_value(*pending_since)));
                    params.push(SqlValue(opt_i64_value(*eligible_at)));
                    params.push(SqlValue(ValueRef::Integer(*failed)));
                    params.push(SqlValue(opt_i64_value(*settled_at)));
                    stmt.execute(params_from_iter(params))
                }),
                revision.clone(),
            ),
            PreparedWriteKind::Update {
                expected,
                revision,
                payload,
                pending_since,
                eligible_at,
                failed,
                settled_at,
            } => (
                conn.prepare_cached(&sql.update).and_then(|mut stmt| {
                    let mut params = Vec::with_capacity(N + 7);
                    params.push(SqlValue(ValueRef::from(revision.as_bytes())));
                    params.push(SqlValue(ValueRef::from(payload.as_str())));
                    params.push(SqlValue(opt_i64_value(*pending_since)));
                    params.push(SqlValue(opt_i64_value(*eligible_at)));
                    params.push(SqlValue(ValueRef::Integer(*failed)));
                    params.push(SqlValue(opt_i64_value(*settled_at)));
                    params.extend(key_parts.iter().map(|s| SqlValue(ValueRef::from(*s))));
                    params.push(SqlValue(ValueRef::from(expected.as_bytes())));
                    stmt.execute(params_from_iter(params))
                }),
                revision.clone(),
            ),
            PreparedWriteKind::Delete { expected, revision } => (
                conn.prepare_cached(&sql.delete).and_then(|mut stmt| {
                    let mut params: Vec<SqlValue<'_>> = key_parts
                        .iter()
                        .map(|s| SqlValue(ValueRef::from(*s)))
                        .collect();
                    params.push(SqlValue(ValueRef::from(expected.as_bytes())));
                    stmt.execute(params_from_iter(params))
                }),
                revision.clone(),
            ),
            PreparedWriteKind::Conflict => return Ok(WriteOutcome::Conflict),
        };
        let changed = changed.map_err(StoreError::new)?;
        Ok(if changed == 0 {
            WriteOutcome::Conflict
        } else {
            WriteOutcome::Success(revision)
        })
    }
}

struct SqlValue<'a>(ValueRef<'a>);

impl rusqlite::ToSql for SqlValue<'_> {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::Borrowed(self.0))
    }
}

fn opt_i64_value(value: Option<i64>) -> ValueRef<'static> {
    match value {
        Some(v) => ValueRef::Integer(v),
        None => ValueRef::Null,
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
            .map(|(key, _)| key)
            .chain(skipped)
            .map(|key| (key, StoreError::new(error.clone()))),
    );
}

fn write_batch<K: Clone, E, const N: usize>(
    conn: &mut Connection,
    table: &EntityTableSpec<K, E, N>,
    prepared: Vec<PreparedWrite<K>>,
) -> Result<BulkWriteOutcome<K>, StoreError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::new)?;
    let mut outcome = empty_outcome();
    let mut items = prepared.into_iter();
    while let Some(item) = items.next() {
        match item.execute(&tx, table) {
            Ok(WriteOutcome::Success(revision)) => outcome.successes.push((item.key, revision)),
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
