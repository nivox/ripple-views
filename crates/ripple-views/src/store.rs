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
/// Revisions for a given key must be strictly monotonically increasing in `Ord`
/// (lexicographical byte order) across committed mutations: a successful
/// replacement or deletion must produce a revision strictly greater than its
/// `expected` revision, and a deleted key's revision must never match or precede
/// a later record at the same key.
///
/// See [`StoreRevision::initial`] and [`StoreRevision::next`] for the reference
/// 8-byte big-endian `u64` implementation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoreRevision(Vec<u8>);

impl StoreRevision {
    /// Wrap a backend's encoded revision.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Reference initial revision seeded from wall-clock nanoseconds since `UNIX_EPOCH`
    /// as an 8-byte big-endian `u64`.
    pub fn initial() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        Self(nanos.to_be_bytes().to_vec())
    }

    /// Reference successor revision for an 8-byte big-endian `u64` token (`rev + 1`).
    /// Returns `None` if the token is not 8 bytes or would overflow `u64::MAX`.
    pub fn next(&self) -> Option<Self> {
        let bytes: [u8; 8] = self.0.as_slice().try_into().ok()?;
        let next = u64::from_be_bytes(bytes).checked_add(1)?;
        Some(Self(next.to_be_bytes().to_vec()))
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The mutation is durable at the returned revision.
    Success(StoreRevision),
    /// The precondition failed and this write made no change.
    Conflict,
}

impl WriteOutcome {
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success(_))
    }

    pub fn revision(&self) -> Option<&StoreRevision> {
        match self {
            Self::Success(rev) => Some(rev),
            Self::Conflict => None,
        }
    }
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
    pub successes: Vec<(K, StoreRevision)>,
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

#[async_trait]
pub trait SourceEntityStore: EntityStateStore<EntityRef, SourceEntityState> {
    /// Delete up to `limit` source entity rows belonging to `project_id`.
    async fn delete_project_batch(
        &self,
        _project_id: &str,
        _limit: usize,
    ) -> Result<usize, StoreError> {
        Err(StoreError::new(
            "delete_project_batch is not supported by this source entity store",
        ))
    }

    /// Scan up to `limit` failed source entities (`failed = 1`), optionally filtered by `project_id`.
    async fn scan_failed(
        &self,
        _project_id: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<PendingEntry<EntityRef>>, StoreError> {
        Err(StoreError::new(
            "scan_failed is not supported by this source entity store",
        ))
    }
}

#[async_trait]
pub trait ViewEntityStore: EntityStateStore<ViewEntityRef, ViewEntityState> {
    /// Delete up to `limit` view entity rows belonging to a retired view incarnation.
    async fn delete_incarnation_batch(
        &self,
        _project_id: &str,
        _view_id: &str,
        _instance_id: &str,
        _incarnation: &str,
        _limit: usize,
    ) -> Result<usize, StoreError> {
        Err(StoreError::new(
            "delete_incarnation_batch is not supported by this view entity store",
        ))
    }

    /// Delete up to `limit` view entity rows belonging to `project_id`.
    async fn delete_project_batch(
        &self,
        _project_id: &str,
        _limit: usize,
    ) -> Result<usize, StoreError> {
        Err(StoreError::new(
            "delete_project_batch is not supported by this view entity store",
        ))
    }

    /// Scan up to `limit` failed view entities (`failed = 1`), optionally filtered by `project_id` and `view_id`.
    async fn scan_failed(
        &self,
        _project_id: Option<&str>,
        _view_id: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        Err(StoreError::new(
            "scan_failed is not supported by this view entity store",
        ))
    }
}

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
