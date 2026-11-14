use crate::{Result, model::*};
use async_trait::async_trait;

/// Bounded independent conditional writes, never a cross-record transaction
/// requirement. Callers submit at most one mutation per entity in each batch.
#[derive(Clone, Debug, serde::Serialize)]
pub struct CasWrite {
    pub expected: Option<Version>,
    pub replacement: EntityState,
}

#[derive(Debug)]
pub enum CasOutcome {
    Applied,
    Conflict,
    /// The write may have committed. Reread and recompute before retrying.
    Unknown(crate::Error),
}

pub const MAX_CAS_BATCH_ITEMS: usize = 256;
pub const MAX_CAS_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_JOURNAL_BATCH_ITEMS: usize = 256;
pub const MAX_JOURNAL_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_GET_BATCH_ITEMS: usize = 256;
pub const MAX_GET_BATCH_BYTES: usize = 8 * 1024 * 1024;

pub fn validate_multi_get(entities: &[EntityRef]) -> Result<()> {
    if entities.len() > MAX_GET_BATCH_ITEMS
        || entities
            .iter()
            .map(|entity| entity.key().len())
            .sum::<usize>()
            > MAX_GET_BATCH_BYTES
    {
        return Err(crate::Error::Invalid(
            "multi_get exceeds 256 keys/8 MiB".into(),
        ));
    }
    Ok(())
}

pub fn validate_cas_batch(writes: &[CasWrite]) -> Result<()> {
    if writes.len() > MAX_CAS_BATCH_ITEMS {
        return Err(crate::Error::Invalid("CAS batch exceeds item limit".into()));
    }
    let mut identities = std::collections::BTreeSet::new();
    let mut bytes = 0_usize;
    for write in writes {
        if !identities.insert(&write.replacement.entity) {
            return Err(crate::Error::Invalid("CAS batch repeats an entity".into()));
        }
        bytes = bytes.saturating_add(serde_json::to_vec(write)?.len());
        if bytes > MAX_CAS_BATCH_BYTES {
            return Err(crate::Error::Invalid("CAS batch exceeds byte limit".into()));
        }
    }
    Ok(())
}

pub fn validate_journal_batch(entries: &[JournalEntry]) -> Result<()> {
    if entries.len() > MAX_JOURNAL_BATCH_ITEMS {
        return Err(crate::Error::Invalid(
            "journal batch exceeds item limit".into(),
        ));
    }
    let mut bytes = 0_usize;
    for entry in entries {
        bytes = bytes.saturating_add(serde_json::to_vec(entry)?.len());
        if bytes > MAX_JOURNAL_BATCH_BYTES {
            return Err(crate::Error::Invalid(
                "journal batch exceeds byte limit".into(),
            ));
        }
    }
    Ok(())
}

/// Pending timestamp ordering, independent of wall time and eligibility.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingAge {
    pub pending_since: Timestamp,
    pub entity_key: String,
}
impl PendingAge {
    pub fn of(state: &EntityState) -> Option<Self> {
        let pending_since = state
            .impacts
            .values()
            .filter_map(|d| d.bounds)
            .chain(state.refreshes.values().filter_map(|d| d.bounds))
            .map(|b| b.earliest)
            .min()?;
        Some(Self {
            pending_since,
            entity_key: state.entity.key(),
        })
    }
}

/// Durable single-record atomicity. Errors are never interpreted as absence.
#[async_trait]
pub trait CoordinationStore: Send + Sync {
    /// Persist immutable configuration and return the database's stable identity.
    async fn initialize(&self, configuration: &Configuration) -> Result<String>;
    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>>;
    /// Bounded authoritative independent reads, preserving request order and
    /// missing records. No cross-record snapshot is required. Errors are never
    /// absence. Both encoded keys and returned records are limited to 8 MiB.
    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        validate_multi_get(entities)?;
        let mut records = Vec::with_capacity(entities.len());
        let mut bytes = 0usize;
        for entity in entities {
            let record = self.get(entity).await?;
            if let Some(record) = &record {
                bytes = bytes.saturating_add(serde_json::to_vec(record)?.len());
                if bytes > MAX_GET_BATCH_BYTES {
                    return Err(crate::Error::ReadBatchTooLarge);
                }
            }
            records.push(record);
        }
        Ok(records)
    }
    /// Conditional creation if expected=None; otherwise lifetime+sequence CAS.
    /// New sequence must be 1 on create, or expected.sequence+1 on update.
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool>;
    /// Exactly one outcome per request, in input order. Applied means durable;
    /// failures do not roll back unrelated successes. Native bulk support is an
    /// optional optimization; this fallback preserves the per-record contract.
    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        if let Err(error) = validate_cas_batch(writes) {
            let message = error.to_string();
            return writes
                .iter()
                .map(|_| CasOutcome::Unknown(crate::Error::Invalid(message.clone())))
                .collect();
        }
        let mut outcomes = Vec::with_capacity(writes.len());
        for write in writes {
            outcomes.push(
                match self
                    .compare_and_set(write.expected.as_ref(), &write.replacement)
                    .await
                {
                    Ok(true) => CasOutcome::Applied,
                    Ok(false) => CasOutcome::Conflict,
                    Err(error) => CasOutcome::Unknown(error),
                },
            );
        }
        outcomes
    }
    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool>;
    /// Authoritative, bounded keyset scan ordered by EntityRef::key().
    /// Repeated scans from None must eventually expose every persisted record.
    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>>;
    /// Upper key fence for population of all entity records. The portable
    /// fallback needs traversal to exhaust; native adapters should use MAX.
    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        let mut after = None;
        loop {
            let page = self.scan(after.as_deref(), 256).await?;
            if page.is_empty() {
                return Ok(after);
            }
            after = page.last().map(|s| s.entity.key());
        }
    }
    /// Upper key fence for a finite population pass. Adapters should implement
    /// a native maximum query; the portable fallback walks pending records.
    async fn pending_scan_upper_bound(&self) -> Result<Option<String>> {
        let mut after = None;
        loop {
            let page = self.scan_pending(after.as_deref(), 256).await?;
            if page.is_empty() {
                return Ok(after);
            }
            after = page.last().map(|s| s.entity.key());
        }
    }

    /// Age-ordered discovery with entity-key ties; no cross-page snapshot.
    /// The fallback walks a finite key range, retaining at most `limit` rows.
    async fn scan_pending_by_age(
        &self,
        after: Option<&PendingAge>,
        limit: usize,
    ) -> Result<Vec<EntityState>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(upper) = self.pending_scan_upper_bound().await? else {
            return Ok(Vec::new());
        };
        let mut cursor = None;
        let mut oldest = std::collections::BTreeMap::new();
        loop {
            let page = self.scan_pending(cursor.as_deref(), 256).await?;
            if page.is_empty() {
                break;
            }
            for record in page {
                let key = record.entity.key();
                if key > upper {
                    return Ok(oldest.into_values().collect());
                }
                cursor = Some(key);
                if let Some(age) = PendingAge::of(&record)
                    && after.is_none_or(|a| &age > a)
                {
                    oldest.insert(age, record);
                    if oldest.len() > limit {
                        oldest.pop_last();
                    }
                }
            }
            if cursor.as_ref() == Some(&upper) {
                break;
            }
        }
        Ok(oldest.into_values().collect())
    }

    /// Bounded keyset discovery of records with pending impact or refresh demand.
    /// The adapter must maintain this projection atomically with entity CAS and
    /// deletion. Returned candidates are revalidated before task admission.
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>>;
}

/// A bounded sequential replay page. Feed next_offset into the next read; offsets
/// are physical byte positions at frame boundaries, not logical record numbers.
#[derive(Debug, Default)]
pub struct JournalPage {
    pub entries: Vec<JournalEntry>,
    pub next_offset: u64,
}

/// One exclusive single-instance append stream. A successful append is durable
/// and returns its physical byte position. Writers generate unique IDs and must
/// never blindly retry an ambiguous append. Stop/reopen and reconstruct state
/// from the surviving prefix instead. Historical ID lookup/dedup is not required.
#[async_trait]
pub trait Journal: Send + Sync {
    async fn append(&self, entry: &JournalEntry) -> Result<u64>;
    /// Ordered complete records with one durability acknowledgement. A failed
    /// call may leave a valid prefix; no rollback or atomic batch is promised.
    /// On success all returned positions are durable and match input order.
    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        validate_journal_batch(entries)?;
        let mut positions = Vec::with_capacity(entries.len());
        for entry in entries {
            positions.push(self.append(entry).await?);
        }
        Ok(positions)
    }
    /// Start at zero or a previously returned next_offset. Reads are bounded by
    /// entry count and payload bytes. Empty pages mark the current committed end.
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage>;
    /// Physical record count for diagnostics; it is not a replay cursor.
    async fn len(&self) -> Result<u64>;
    async fn is_empty(&self) -> Result<bool> {
        Ok(self.len().await? == 0)
    }
    /// Convenience collector for small diagnostic/test histories. Engine recovery
    /// must use read() and discard consumed pages instead of collecting history.
    async fn replay(&self) -> Result<Vec<JournalEntry>> {
        let mut entries = Vec::new();
        let mut offset = 0;
        loop {
            let page = self.read(offset, 64).await?;
            if page.entries.is_empty() {
                return Ok(entries);
            }
            if page.next_offset <= offset {
                return Err(crate::Error::Invalid(
                    "journal replay cursor did not advance".into(),
                ));
            }
            offset = page.next_offset;
            entries.extend(page.entries);
        }
    }
}

#[async_trait]
pub trait ImpactResolver: Send + Sync {
    async fn resolve(&self, task: &Task, continuation: Option<&str>) -> Result<ResolutionPage>;
}

/// Implementations fetch all required inputs, use the minimum proven freshness
/// boundary, and publish/verify ordered output BEFORE returning coverage.
#[async_trait]
pub trait Materializer: Send + Sync {
    async fn materialize(&self, task: &Task) -> Result<Timestamp>;
}
