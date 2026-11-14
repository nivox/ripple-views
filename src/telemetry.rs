//! Backend-call wall time, including backend executor and connection waiting.
//!
//! Wrap raw backends before the opportunistic batching adapters to observe
//! native calls rather than combiner queue residence. These durations measure
//! async call lifetimes, not disk service time, CPU time, or physical fsyncs.
//! Calls finish when their reply arrives or their future is cancelled; native
//! blocking work can outlive cancellation. Concurrent snapshots are approximate;
//! snapshots taken after operations settle are exact.
use crate::{
    CasOutcome, CasWrite, Configuration, CoordinationStore, EntityRef, EntityState, Journal,
    JournalEntry, JournalPage, Result, Version,
};
use async_trait::async_trait;
use serde::Serialize;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

const BUCKETS: usize = 64;

pub(crate) struct OperationCounters {
    calls: AtomicU64,
    items: AtomicU64,
    failures: AtomicU64,
    in_flight: AtomicU64,
    total_nanos: AtomicU64,
    max_nanos: AtomicU64,
    histogram: [AtomicU64; BUCKETS],
}

impl Default for OperationCounters {
    fn default() -> Self {
        Self {
            calls: AtomicU64::new(0),
            items: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            total_nanos: AtomicU64::new(0),
            max_nanos: AtomicU64::new(0),
            histogram: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl OperationCounters {
    pub(crate) fn record_elapsed(&self, started: Instant, failed: bool) {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        drop(Measurement {
            counters: self,
            started,
            items: 1,
            failed,
        });
    }

    pub(crate) fn measure(&self, items: usize) -> Measurement<'_> {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        Measurement {
            counters: self,
            started: Instant::now(),
            items: items as u64,
            failed: true,
        }
    }

    pub(crate) fn snapshot(&self) -> OperationSnapshot {
        let calls = self.calls.load(Ordering::Relaxed);
        OperationSnapshot {
            calls,
            items: self.items.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            in_flight: self.in_flight.load(Ordering::Relaxed),
            total_nanos: self.total_nanos.load(Ordering::Relaxed),
            max_nanos: (calls != 0).then(|| self.max_nanos.load(Ordering::Relaxed)),
            histogram: self
                .histogram
                .iter()
                .map(|bucket| bucket.load(Ordering::Relaxed))
                .collect(),
            max_upper_nanos: None,
            p95_upper_nanos: None,
        }
        .with_bounds()
    }
}

pub(crate) struct Measurement<'a> {
    counters: &'a OperationCounters,
    started: Instant,
    items: u64,
    // A cancelled future has no successful acknowledgement.
    pub(crate) failed: bool,
}

impl Drop for Measurement<'_> {
    fn drop(&mut self) {
        let nanos = self.started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let bucket = (u64::BITS - 1 - nanos.max(1).leading_zeros()) as usize;
        self.counters.items.fetch_add(self.items, Ordering::Relaxed);
        self.counters
            .total_nanos
            .fetch_add(nanos, Ordering::Relaxed);
        self.counters.max_nanos.fetch_max(nanos, Ordering::Relaxed);
        self.counters.histogram[bucket].fetch_add(1, Ordering::Relaxed);
        self.counters
            .failures
            .fetch_add(u64::from(self.failed), Ordering::Relaxed);
        self.counters.calls.fetch_add(1, Ordering::Relaxed);
        self.counters.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Completed call attempts. Write items count submitted mutations/entries;
/// scan/read items count returned records; other scalar operations count one.
/// Failures include cancellation, Result::Err, or a CAS batch containing Unknown.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct OperationSnapshot {
    pub calls: u64,
    pub items: u64,
    pub failures: u64,
    pub in_flight: u64,
    pub total_nanos: u64,
    /// Exact cumulative maximum; None for interval deltas or no observations.
    pub max_nanos: Option<u64>,
    /// Conservative log2-histogram bounds, also available for interval deltas.
    pub max_upper_nanos: Option<u64>,
    pub p95_upper_nanos: Option<u64>,
    /// Bucket k covers [2^k, 2^(k+1)-1] ns; bucket zero also includes zero.
    pub histogram: Vec<u64>,
}

fn upper_bound(bucket: usize) -> u64 {
    if bucket >= BUCKETS - 1 {
        u64::MAX
    } else {
        (1_u64 << (bucket + 1)) - 1
    }
}

impl OperationSnapshot {
    pub fn total_seconds(&self) -> f64 {
        self.total_nanos as f64 / 1e9
    }

    fn with_bounds(mut self) -> Self {
        self.max_upper_nanos = self
            .histogram
            .iter()
            .rposition(|count| *count != 0)
            .map(upper_bound);
        let samples: u128 = self.histogram.iter().map(|count| u128::from(*count)).sum();
        if samples != 0 {
            let target = (samples * 95).div_ceil(100);
            let mut cumulative = 0_u128;
            self.p95_upper_nanos = self
                .histogram
                .iter()
                .enumerate()
                .find_map(|(bucket, count)| {
                    cumulative += u128::from(*count);
                    (cumulative >= target).then(|| upper_bound(bucket))
                });
        }
        self
    }

    /// Saturating interval difference. in_flight remains the current gauge;
    /// max_nanos is unavailable because cumulative maxima cannot be subtracted.
    pub fn delta(&self, earlier: &Self) -> Self {
        Self {
            calls: self.calls.saturating_sub(earlier.calls),
            items: self.items.saturating_sub(earlier.items),
            failures: self.failures.saturating_sub(earlier.failures),
            in_flight: self.in_flight,
            total_nanos: self.total_nanos.saturating_sub(earlier.total_nanos),
            max_nanos: None,
            max_upper_nanos: None,
            p95_upper_nanos: None,
            histogram: self
                .histogram
                .iter()
                .enumerate()
                .map(|(index, count)| {
                    count.saturating_sub(earlier.histogram.get(index).copied().unwrap_or(0))
                })
                .collect(),
        }
        .with_bounds()
    }
}

#[derive(Default)]
pub struct Telemetry {
    store_initialize: OperationCounters,
    store_get: OperationCounters,
    store_multi_get: OperationCounters,
    store_scan_pending: OperationCounters,
    store_pending_upper_bound: OperationCounters,
    store_scan_pending_by_age: OperationCounters,
    store_scan: OperationCounters,
    store_cas: OperationCounters,
    store_cas_batch: OperationCounters,
    store_delete: OperationCounters,
    journal_append: OperationCounters,
    journal_append_batch: OperationCounters,
    journal_read: OperationCounters,
    journal_len: OperationCounters,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct TelemetrySnapshot {
    pub store_initialize: OperationSnapshot,
    pub store_get: OperationSnapshot,
    pub store_multi_get: OperationSnapshot,
    pub store_scan_pending: OperationSnapshot,
    pub store_pending_upper_bound: OperationSnapshot,
    pub store_scan_pending_by_age: OperationSnapshot,
    pub store_scan: OperationSnapshot,
    pub store_cas: OperationSnapshot,
    pub store_cas_batch: OperationSnapshot,
    pub store_delete: OperationSnapshot,
    pub journal_append: OperationSnapshot,
    pub journal_append_batch: OperationSnapshot,
    pub journal_read: OperationSnapshot,
    pub journal_len: OperationSnapshot,
}

impl Telemetry {
    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            store_initialize: self.store_initialize.snapshot(),
            store_get: self.store_get.snapshot(),
            store_multi_get: self.store_multi_get.snapshot(),
            store_scan_pending: self.store_scan_pending.snapshot(),
            store_pending_upper_bound: self.store_pending_upper_bound.snapshot(),
            store_scan_pending_by_age: self.store_scan_pending_by_age.snapshot(),
            store_scan: self.store_scan.snapshot(),
            store_cas: self.store_cas.snapshot(),
            store_cas_batch: self.store_cas_batch.snapshot(),
            store_delete: self.store_delete.snapshot(),
            journal_append: self.journal_append.snapshot(),
            journal_append_batch: self.journal_append_batch.snapshot(),
            journal_read: self.journal_read.snapshot(),
            journal_len: self.journal_len.snapshot(),
        }
    }
}

impl TelemetrySnapshot {
    pub fn delta(&self, earlier: &Self) -> Self {
        Self {
            store_initialize: self.store_initialize.delta(&earlier.store_initialize),
            store_get: self.store_get.delta(&earlier.store_get),
            store_multi_get: self.store_multi_get.delta(&earlier.store_multi_get),
            store_scan_pending: self.store_scan_pending.delta(&earlier.store_scan_pending),
            store_pending_upper_bound: self
                .store_pending_upper_bound
                .delta(&earlier.store_pending_upper_bound),
            store_scan_pending_by_age: self
                .store_scan_pending_by_age
                .delta(&earlier.store_scan_pending_by_age),
            store_scan: self.store_scan.delta(&earlier.store_scan),
            store_cas: self.store_cas.delta(&earlier.store_cas),
            store_cas_batch: self.store_cas_batch.delta(&earlier.store_cas_batch),
            store_delete: self.store_delete.delta(&earlier.store_delete),
            journal_append: self.journal_append.delta(&earlier.journal_append),
            journal_append_batch: self
                .journal_append_batch
                .delta(&earlier.journal_append_batch),
            journal_read: self.journal_read.delta(&earlier.journal_read),
            journal_len: self.journal_len.delta(&earlier.journal_len),
        }
    }
}

#[derive(Clone)]
pub struct TimedStore {
    inner: Arc<dyn CoordinationStore>,
    telemetry: Arc<Telemetry>,
}

impl TimedStore {
    pub fn new(inner: Arc<dyn CoordinationStore>, telemetry: Arc<Telemetry>) -> Self {
        Self { inner, telemetry }
    }
}

#[async_trait]
impl CoordinationStore for TimedStore {
    async fn initialize(&self, configuration: &Configuration) -> Result<String> {
        let mut timer = self.telemetry.store_initialize.measure(1);
        let result = self.inner.initialize(configuration).await;
        timer.failed = result.is_err();
        result
    }

    async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        let mut timer = self.telemetry.store_get.measure(1);
        let result = self.inner.get(entity).await;
        timer.failed = result.is_err();
        result
    }

    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        let mut timer = self.telemetry.store_multi_get.measure(entities.len());
        let result = self.inner.multi_get(entities).await;
        timer.failed = result.is_err();
        result
    }

    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        state: &EntityState,
    ) -> Result<bool> {
        let mut timer = self.telemetry.store_cas.measure(1);
        let result = self.inner.compare_and_set(expected, state).await;
        timer.failed = result.is_err();
        result
    }

    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        let mut timer = self.telemetry.store_cas_batch.measure(writes.len());
        let outcomes = self.inner.compare_and_set_batch(writes).await;
        timer.failed = outcomes.len() != writes.len()
            || outcomes
                .iter()
                .any(|outcome| matches!(outcome, CasOutcome::Unknown(_)));
        outcomes
    }

    async fn delete(&self, entity: &EntityRef, expected: &Version) -> Result<bool> {
        let mut timer = self.telemetry.store_delete.measure(1);
        let result = self.inner.delete(entity, expected).await;
        timer.failed = result.is_err();
        result
    }

    async fn scan(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        let mut timer = self.telemetry.store_scan.measure(0);
        let result = self.inner.scan(after, limit).await;
        timer.failed = result.is_err();
        timer.items = result.as_ref().map_or(0, |records| records.len() as u64);
        result
    }

    async fn pending_scan_upper_bound(&self) -> Result<Option<String>> {
        let mut timer = self.telemetry.store_pending_upper_bound.measure(0);
        let result = self.inner.pending_scan_upper_bound().await;
        timer.failed = result.is_err();
        result
    }
    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        let mut timer = self.telemetry.store_scan.measure(0);
        let result = self.inner.scan_upper_bound().await;
        timer.failed = result.is_err();
        result
    }
    async fn scan_pending_by_age(
        &self,
        after: Option<&crate::PendingAge>,
        limit: usize,
    ) -> Result<Vec<EntityState>> {
        let mut timer = self.telemetry.store_scan_pending_by_age.measure(0);
        let result = self.inner.scan_pending_by_age(after, limit).await;
        timer.failed = result.is_err();
        timer.items = result.as_ref().map_or(0, |rows| rows.len() as u64);
        result
    }
    async fn scan_pending(&self, after: Option<&str>, limit: usize) -> Result<Vec<EntityState>> {
        let mut timer = self.telemetry.store_scan_pending.measure(0);
        let result = self.inner.scan_pending(after, limit).await;
        timer.failed = result.is_err();
        timer.items = result.as_ref().map_or(0, |records| records.len() as u64);
        result
    }
}

#[derive(Clone)]
pub struct TimedJournal {
    inner: Arc<dyn Journal>,
    telemetry: Arc<Telemetry>,
}

impl TimedJournal {
    pub fn new(inner: Arc<dyn Journal>, telemetry: Arc<Telemetry>) -> Self {
        Self { inner, telemetry }
    }
}

#[async_trait]
impl Journal for TimedJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        let mut timer = self.telemetry.journal_append.measure(1);
        let result = self.inner.append(entry).await;
        timer.failed = result.is_err();
        result
    }

    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        let mut timer = self.telemetry.journal_append_batch.measure(entries.len());
        let result = self.inner.append_batch(entries).await;
        timer.failed = result.is_err();
        result
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        let mut timer = self.telemetry.journal_read.measure(0);
        let result = self.inner.read(from, limit).await;
        timer.failed = result.is_err();
        timer.items = result.as_ref().map_or(0, |page| page.entries.len() as u64);
        result
    }

    async fn len(&self) -> Result<u64> {
        let mut timer = self.telemetry.journal_len.measure(1);
        let result = self.inner.len().await;
        timer.failed = result.is_err();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Bounds, Error, ImpactDemand, Metadata, journal::MemoryJournal, storage::SqliteStore,
    };
    use std::collections::BTreeMap;

    fn record(id: &str) -> EntityState {
        EntityState {
            entity: EntityRef {
                project_id: "shop".into(),
                incarnation_id: "i1".into(),
                source_system: "catalog".into(),
                entity_type: "Product".into(),
                entity_id: id.into(),
            },
            version: Version {
                lifetime: format!("life-{id}"),
                sequence: 1,
            },
            metadata: Metadata::new(),
            refreshes: BTreeMap::new(),
            impacts: [(
                "rule".into(),
                ImpactDemand {
                    revision: 1,
                    bounds: Some(Bounds::at(10)),
                    subscriptions: ["sub".into()].into(),
                },
            )]
            .into(),
        }
    }

    #[tokio::test]
    async fn native_batch_counts_once_and_forwards_independent_outcomes() {
        let inner = Arc::new(SqliteStore::memory().await.unwrap());
        let telemetry = Arc::new(Telemetry::default());
        let store = TimedStore::new(inner.clone(), telemetry.clone());
        let first = record("first");
        assert!(store.compare_and_set(None, &first).await.unwrap());
        let second = record("second");
        let mut invalid = record("invalid");
        invalid.version.sequence = 2;
        let before = telemetry.snapshot();
        let outcomes = store
            .compare_and_set_batch(&[
                CasWrite {
                    expected: None,
                    replacement: first.clone(),
                },
                CasWrite {
                    expected: None,
                    replacement: second.clone(),
                },
                CasWrite {
                    expected: None,
                    replacement: invalid.clone(),
                },
            ])
            .await;
        assert!(matches!(outcomes[0], CasOutcome::Conflict));
        assert!(matches!(outcomes[1], CasOutcome::Applied));
        assert!(matches!(
            outcomes[2],
            CasOutcome::Unknown(Error::Invalid(_))
        ));
        let delta = telemetry.snapshot().delta(&before);
        assert_eq!(delta.store_cas.calls, 0);
        assert_eq!(delta.store_cas_batch.calls, 1);
        assert_eq!(delta.store_cas_batch.items, 3);
        assert_eq!(delta.store_cas_batch.failures, 1);
        assert_eq!(delta.store_cas_batch.in_flight, 0);
        assert_eq!(delta.store_cas_batch.histogram.iter().sum::<u64>(), 1);
        assert!(delta.store_cas_batch.max_nanos.is_none());
        assert!(delta.store_cas_batch.p95_upper_nanos.is_some());
        assert_eq!(inner.get(&second.entity).await.unwrap(), Some(second));
        assert!(inner.get(&invalid.entity).await.unwrap().is_none());
        assert_eq!(telemetry.snapshot().store_cas.calls, 1);
        assert_eq!(inner.write_metrics().durable_write_commits, 2);
    }

    #[tokio::test]
    async fn reads_count_returned_rows_and_other_primitives_forward_unchanged() {
        let inner = Arc::new(SqliteStore::memory().await.unwrap());
        let telemetry = Arc::new(Telemetry::default());
        let store = TimedStore::new(inner, telemetry.clone());
        let configuration = Configuration {
            rules: vec![],
            projects: vec![],
        };
        assert_eq!(
            store.initialize(&configuration).await.unwrap(),
            store.initialize(&configuration).await.unwrap()
        );
        let record = record("one");
        assert!(store.compare_and_set(None, &record).await.unwrap());
        assert_eq!(
            store.get(&record.entity).await.unwrap(),
            Some(record.clone())
        );
        assert_eq!(store.scan(None, 64).await.unwrap(), vec![record.clone()]);
        assert_eq!(
            store.scan_pending(None, 64).await.unwrap(),
            vec![record.clone()]
        );
        assert!(
            store
                .scan_pending(Some(&record.entity.key()), 64)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.delete(&record.entity, &record.version).await.unwrap());
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.store_initialize.calls, 2);
        assert_eq!(snapshot.store_get.calls, 1);
        assert_eq!(snapshot.store_scan.items, 1);
        assert_eq!(snapshot.store_scan_pending.calls, 2);
        assert_eq!(snapshot.store_scan_pending.items, 1);
        assert_eq!(snapshot.store_delete.calls, 1);
        assert_eq!(snapshot.store_cas_batch.calls, 0);
        assert!(serde_json::to_value(snapshot).is_ok());
    }

    #[tokio::test]
    async fn journal_preserves_physical_offsets_and_avoids_phantom_single_appends() {
        let telemetry = Arc::new(Telemetry::default());
        let inner = Arc::new(MemoryJournal::default());
        let journal = TimedJournal::new(inner.clone(), telemetry.clone());
        let entries = ["a", "longer-id", "c"].map(|id| JournalEntry {
            id: id.into(),
            event: crate::JournalEvent::Reconciled { task_id: id.into() },
        });
        let positions = journal.append_batch(&entries[..2]).await.unwrap();
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0], 0);
        assert!(positions[1] > positions[0]);
        let third = journal.append(&entries[2]).await.unwrap();
        assert!(third > positions[1]);
        let first_page = journal.read(positions[0], 1).await.unwrap();
        assert_eq!(first_page.entries, vec![entries[0].clone()]);
        assert_eq!(first_page.next_offset, positions[1]);
        let remaining = journal.read(first_page.next_offset, 2).await.unwrap();
        assert_eq!(remaining.entries, entries[1..]);
        assert_eq!(journal.len().await.unwrap(), 3);
        assert!(
            inner
                .read(remaining.next_offset, 1)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.journal_append.calls, 1);
        assert_eq!(snapshot.journal_append.items, 1);
        assert_eq!(snapshot.journal_append_batch.calls, 1);
        assert_eq!(snapshot.journal_append_batch.items, 2);
        assert_eq!(snapshot.journal_read.calls, 2);
        assert_eq!(snapshot.journal_read.items, 3);
        assert_eq!(snapshot.journal_len.calls, 1);
    }

    #[test]
    fn delta_histograms_produce_conservative_interval_bounds() {
        let before = OperationSnapshot {
            calls: 1,
            items: 4,
            total_nanos: 1,
            max_nanos: Some(1),
            histogram: vec![1, 0, 0],
            ..Default::default()
        }
        .with_bounds();
        let after = OperationSnapshot {
            calls: 3,
            items: 7,
            total_nanos: 7,
            max_nanos: Some(4),
            histogram: vec![1, 1, 1],
            ..Default::default()
        }
        .with_bounds();
        let delta = after.delta(&before);
        assert_eq!(delta.calls, 2);
        assert_eq!(delta.items, 3);
        assert_eq!(delta.total_nanos, 6);
        assert_eq!(delta.histogram, vec![0, 1, 1]);
        assert_eq!(delta.p95_upper_nanos, Some(7));
        assert_eq!(delta.max_upper_nanos, Some(7));
        assert_eq!(delta.max_nanos, None);
        assert_eq!(after.max_nanos, Some(4));
        assert_eq!(before.delta(&after).calls, 0);
    }
}
