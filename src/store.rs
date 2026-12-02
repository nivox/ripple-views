//! Storage contracts for source impact and view refresh demand.

use crate::{
    model::{EntityRef, SourceEntityState, Timestamp, ViewEntityRef, ViewEntityState, WallTime},
    tasks::lifecycle::{LifecycleTaskKey, LifecycleTaskRecord},
};
use async_trait::async_trait;

/// Index-only summary of a pending entity returned by `scan_pending`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingEntry<K> {
    pub eligible_at: Timestamp,
    pub pending_since: Timestamp,
    pub key: K,
}

/// An opaque, backend-managed token scoped to a store and entity key.
///
/// A successful replacement changes the token. A token from a deleted record
/// must never match a later record at the same key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRevision(Vec<u8>);

impl StoreRevision {
    /// Wrap a backend's encoded revision.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Access the encoded revision for a backend's conditional check.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// The state and storage revision observed by a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<E> {
    pub state: E,
    pub revision: StoreRevision,
}

/// Keyed bulk read results, with one entry per input occurrence in any order.
pub type ReadManyOutcome<K, E> = Vec<(K, Option<Versioned<E>>)>;

/// One conditional mutation of a state record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConditionalWrite<K, E> {
    /// Use the key in the state. `None` requires absence, while `Some` requires
    /// a live record with the supplied revision.
    Put {
        expected: Option<StoreRevision>,
        state: E,
    },
    /// Remove the record only if its current revision matches.
    Delete { entity: K, expected: StoreRevision },
}

/// The result of a conditional write with a known outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The mutation is durable.
    Success,
    /// The precondition failed and this write made no change.
    Conflict,
}

/// Broad classification of a store error for retry and batch-isolation policies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreErrorKind {
    /// Transport, lock, I/O, or general backend failure.
    Backend,
    /// A persisted record could not be decoded for a specific key.
    CorruptRecord,
}

/// An error reported by a store, retaining the backend error and classification.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct StoreError {
    kind: StoreErrorKind,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl StoreError {
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::with_kind(StoreErrorKind::Backend, error)
    }

    pub fn corrupt_record(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::with_kind(StoreErrorKind::CorruptRecord, error)
    }

    pub fn with_kind(
        kind: StoreErrorKind,
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self {
            kind,
            source: error.into(),
        }
    }

    pub fn kind(&self) -> StoreErrorKind {
        self.kind
    }
}

/// Independent outcomes grouped by result, with one entry per requested key.
#[derive(Debug)]
pub struct BulkWriteOutcome<K> {
    pub successes: Vec<K>,
    pub conflicts: Vec<K>,
    /// Failures and unresolved writes, including potentially committed writes.
    pub store_errors: Vec<(K, StoreError)>,
}

impl<K> BulkWriteOutcome<K> {
    /// True when every requested mutation succeeded, including an empty batch.
    pub fn is_success(&self) -> bool {
        !self.has_conflicts() && !self.has_errors()
    }

    pub fn has_conflicts(&self) -> bool {
        !self.conflicts.is_empty()
    }

    pub fn has_errors(&self) -> bool {
        !self.store_errors.is_empty()
    }
}

/// Durable, single-record atomicity for one key and state type.
///
/// Adapters implement both bulk methods explicitly using backend batching.
#[async_trait]
pub trait EntityStateStore<K, E>: Send + Sync {
    /// Read the current record or confirm its absence. A read that starts after
    /// an acknowledged write observes that write or a later state.
    async fn read(&self, key: &K) -> Result<Option<Versioned<E>>, StoreError>;

    /// Return one keyed result per request, including duplicates and confirmed
    /// absences. Result order is unspecified. Each read has point-read
    /// consistency. A shared snapshot is optional.
    async fn read_many(&self, keys: &[K]) -> Result<ReadManyOutcome<K, E>, StoreError>;

    /// Atomically check the precondition and apply the mutation. An error can
    /// leave the commit status uncertain. Reread before retrying or recomputing.
    async fn write(&self, request: &ConditionalWrite<K, E>) -> Result<WriteOutcome, StoreError>;

    /// Submit independent mutations with at most one request per key.
    ///
    /// An outer error guarantees that no item was attempted. Once any item may
    /// have been attempted, return an outcome that accounts for every requested
    /// key exactly once, retaining confirmed successes and conflicts and putting
    /// failed, skipped, or uncertain items in `store_errors`. A shared commit
    /// is optional.
    async fn write_many(
        &self,
        requests: &[ConditionalWrite<K, E>],
    ) -> Result<BulkWriteOutcome<K>, StoreError>;

    /// Scan up to `limit` settled records whose `settled_at <= cutoff`, ordered by
    /// `settled_at ASC`, returning `(key, revision)` pairs for CAS-guarded deletion.
    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(K, StoreRevision)>, StoreError>;

    /// Index-only keyset scan of pending entities ordered by `(eligible_at, pending_since, key)`.
    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<K>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<K>>, StoreError>;
}

pub trait SourceEntityStore: EntityStateStore<EntityRef, SourceEntityState> {}

pub trait ViewEntityStore: EntityStateStore<ViewEntityRef, ViewEntityState> {}

/// Durable, single-record CAS store for `LifecycleTaskRecord`s.
#[async_trait]
pub trait LifecycleTaskStore: Send + Sync {
    async fn read(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<Versioned<LifecycleTaskRecord>>, StoreError>;

    async fn write(
        &self,
        request: &ConditionalWrite<LifecycleTaskKey, LifecycleTaskRecord>,
    ) -> Result<WriteOutcome, StoreError>;

    async fn list_all(&self) -> Result<Vec<Versioned<LifecycleTaskRecord>>, StoreError>;
}
