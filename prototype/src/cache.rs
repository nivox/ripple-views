//! Bounded advisory storage profiles. Durable records and CAS remain authoritative.
use crate::*;
use async_trait::async_trait;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct CacheOptions {
    pub max_records: usize,
    pub max_bytes: usize,
    /// Delay between complete, independently driven population passes.
    pub population_interval: Duration,
}
impl Default for CacheOptions {
    fn default() -> Self {
        Self {
            max_records: 1024,
            max_bytes: 8 * 1024 * 1024,
            population_interval: Duration::from_millis(100),
        }
    }
}
impl CacheOptions {
    pub fn validate(&self) -> Result<()> {
        if self.max_records == 0
            || self.max_records > 16384
            || self.max_bytes == 0
            || self.max_bytes > 64 * 1024 * 1024
            || self.population_interval < Duration::from_millis(1)
            || self.population_interval > Duration::from_secs(60)
        {
            return Err(Error::Invalid(
                "cache requires 1..=16384 records, 1..=64 MiB, population1ms..=60s".into(),
            ));
        }
        Ok(())
    }
}

/// Callbacks run synchronously under the cache lock and must not perform I/O or
/// re-enter storage. Components may update their own signals, then call refresh.
pub trait CacheProfile: Send + Sync {
    fn population_scope(&self) -> PopulationScope {
        PopulationScope::AllRecords
    }
    /// Whether to retain a record at all, independently of current selectability.
    fn retain(&self, state: &EntityState) -> bool;
    /// Lower scores are returned/retained first. None is dormant, evicted first.
    fn rank(&self, state: &EntityState) -> Option<Timestamp>;
    fn observed(&self, _state: &EntityState) {}
    fn invalidated(&self, _entity: &EntityRef) {}
}

#[derive(Clone, Copy)]
pub enum PopulationScope {
    AllRecords,
    Pending,
}

#[derive(Clone, Copy, Debug)]
pub enum ReadFreshness {
    Authoritative,
    Cached,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CacheSnapshot {
    pub records: usize,
    pub bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub population_passes: u64,
    pub population_rows: u64,
    pub population_seconds: f64,
    pub population_errors: u64,
    pub evictions: u64,
    pub truncated: bool,
}
struct Entry {
    state: EntityState,
    bytes: usize,
    rank: Option<Timestamp>,
}
#[derive(Default)]
struct View {
    entries: BTreeMap<String, Entry>,
    order: BTreeSet<(bool, Timestamp, String)>,
    stats: CacheSnapshot,
    initialized: bool,
}
fn ordering(rank: Option<Timestamp>, key: String) -> (bool, Timestamp, String) {
    (rank.is_none(), rank.unwrap_or_default(), key)
}
impl View {
    fn selectable_versions(&self) -> Vec<(String, Version, Option<Timestamp>)> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.rank.is_some())
            .map(|(key, entry)| (key.clone(), entry.state.version.clone(), entry.rank))
            .collect()
    }
    fn remove(&mut self, key: &str) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&ordering(entry.rank, key.to_owned()));
            self.stats.bytes -= entry.bytes;
        }
        self.stats.records = self.entries.len();
    }
    fn observe(&mut self, profile: &dyn CacheProfile, options: &CacheOptions, state: &EntityState) {
        let key = state.entity.key();
        // A delayed acknowledgement cannot replace a newer same-lifetime value.
        if self.entries.get(&key).is_some_and(|e| {
            e.state.version.lifetime == state.version.lifetime
                && e.state.version.sequence > state.version.sequence
        }) {
            return;
        }
        profile.observed(state);
        self.remove(&key);
        if !profile.retain(state) {
            return;
        }
        let bytes = match serde_json::to_vec(state) {
            Ok(bytes) => bytes.len(),
            Err(_) => return,
        };
        if bytes > options.max_bytes {
            self.stats.truncated = true;
            return;
        }
        let rank = profile.rank(state);
        self.order.insert(ordering(rank, key.clone()));
        self.entries.insert(
            key,
            Entry {
                state: state.clone(),
                bytes,
                rank,
            },
        );
        self.stats.bytes += bytes;
        while self.entries.len() > options.max_records || self.stats.bytes > options.max_bytes {
            let key = self.order.last().expect("nonempty view").2.clone();
            self.remove(&key);
            self.stats.evictions += 1;
            self.stats.truncated = true;
        }
        self.stats.records = self.entries.len();
    }
}
struct Registration {
    owner: Weak<ProfiledStore>,
    profile: Arc<dyn CacheProfile>,
    options: CacheOptions,
    view: Mutex<View>,
    population: tokio::sync::Mutex<()>,
    changed: Arc<tokio::sync::Notify>,
}
#[derive(Default)]
struct ReadFence {
    changed: BTreeSet<EntityRef>,
    overflow: bool,
}
#[derive(Clone)]
pub struct CacheHandle(Arc<Registration>);
impl CacheHandle {
    pub fn notifications(&self) -> Arc<tokio::sync::Notify> {
        self.0.changed.clone()
    }
    pub fn snapshot(&self) -> CacheSnapshot {
        self.0.view.lock().unwrap().stats.clone()
    }
    /// Re-evaluate cached records after a component-specific signal changes.
    pub fn refresh(&self) {
        let mut view = self.0.view.lock().unwrap();
        let mut removed = Vec::new();
        let View { entries, order, .. } = &mut *view;
        order.clear();
        for (key, entry) in entries {
            if self.0.profile.retain(&entry.state) {
                entry.rank = self.0.profile.rank(&entry.state);
                order.insert(ordering(entry.rank, key.clone()));
            } else {
                removed.push(key.clone());
            }
        }
        for key in removed {
            view.remove(&key);
        }
    }
}

pub struct ProfiledStore {
    inner: Arc<dyn CoordinationStore>,
    registrations: Mutex<Vec<Weak<Registration>>>,
    /// Serializes observation application with read-fence checks. No I/O is
    /// performed under this lock. Fences live only as long as in-flight reads.
    readers: Mutex<Vec<Weak<Mutex<ReadFence>>>>,
}
impl ProfiledStore {
    pub(crate) fn inner(&self) -> Arc<dyn CoordinationStore> {
        self.inner.clone()
    }
    pub fn new(inner: Arc<dyn CoordinationStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            registrations: Mutex::new(Vec::new()),
            readers: Mutex::new(Vec::new()),
        })
    }
    pub fn register(
        self: &Arc<Self>,
        profile: Arc<dyn CacheProfile>,
        options: CacheOptions,
    ) -> Result<CacheHandle> {
        options.validate()?;
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(Error::Invalid("cache registration requires Tokio".into()));
        }
        let registration = Arc::new(Registration {
            owner: Arc::downgrade(self),
            profile,
            options,
            view: Mutex::new(View::default()),
            population: tokio::sync::Mutex::new(()),
            changed: Arc::new(tokio::sync::Notify::new()),
        });
        let mut registrations = self.registrations.lock().unwrap();
        registrations.retain(|r| r.strong_count() > 0);
        if registrations.len() >= 64 {
            return Err(Error::Invalid("at most 64 cache profiles per store".into()));
        }
        registrations.push(Arc::downgrade(&registration));
        let weak_store = Arc::downgrade(self);
        let weak_registration = Arc::downgrade(&registration);
        let interval = registration.options.population_interval;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let (Some(store), Some(registration)) =
                    (weak_store.upgrade(), weak_registration.upgrade())
                else {
                    break;
                };
                let _ = store.populate(&CacheHandle(registration)).await;
            }
        });
        Ok(CacheHandle(registration))
    }
    fn check(&self, handle: &CacheHandle) -> Result<()> {
        if !std::ptr::eq(handle.0.owner.as_ptr(), self) {
            return Err(Error::Invalid(
                "cache profile belongs to another store".into(),
            ));
        }
        Ok(())
    }
    fn begin_read(&self) -> Arc<Mutex<ReadFence>> {
        let fence = Arc::new(Mutex::new(ReadFence::default()));
        let mut readers = self.readers.lock().unwrap();
        readers.retain(|reader| reader.strong_count() > 0);
        readers.push(Arc::downgrade(&fence));
        fence
    }
    fn mark_changed(readers: &[Weak<Mutex<ReadFence>>], entities: &[EntityRef]) {
        for reader in readers.iter().filter_map(Weak::upgrade) {
            let mut reader = reader.lock().unwrap();
            for entity in entities {
                if reader.changed.len() >= 16384 {
                    reader.overflow = true;
                    break;
                }
                reader.changed.insert(entity.clone());
            }
        }
    }
    fn observe(&self, records: &[EntityState], fence: Option<&Arc<Mutex<ReadFence>>>) {
        if records.is_empty() {
            return;
        }
        let readers = self.readers.lock().unwrap();
        if fence.is_none() {
            Self::mark_changed(
                &readers,
                &records.iter().map(|s| s.entity.clone()).collect::<Vec<_>>(),
            );
        }
        let fence = fence.map(|fence| fence.lock().unwrap());
        for registration in self
            .registrations
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
        {
            let mut view = registration.view.lock().unwrap();
            for record in records {
                if fence
                    .as_ref()
                    .is_none_or(|f| !f.overflow && !f.changed.contains(&record.entity))
                {
                    view.observe(registration.profile.as_ref(), &registration.options, record);
                }
            }
        }
    }
    fn invalidate(&self, entities: impl IntoIterator<Item = EntityRef>) {
        self.invalidate_observed(entities, None);
    }
    fn invalidate_observed(
        &self,
        entities: impl IntoIterator<Item = EntityRef>,
        fence: Option<&Arc<Mutex<ReadFence>>>,
    ) {
        let readers = self.readers.lock().unwrap();
        let entities: Vec<_> = {
            let fence = fence.map(|f| f.lock().unwrap());
            entities
                .into_iter()
                .filter(|entity| {
                    fence
                        .as_ref()
                        .is_none_or(|f| !f.overflow && !f.changed.contains(entity))
                })
                .collect()
        };
        if entities.is_empty() {
            return;
        }
        Self::mark_changed(&readers, &entities);
        for registration in self
            .registrations
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
        {
            let mut view = registration.view.lock().unwrap();
            for entity in &entities {
                registration.profile.invalidated(entity);
                view.remove(&entity.key());
            }
        }
    }
    fn committed(&self, records: &[EntityState], fence: &Arc<Mutex<ReadFence>>) {
        if records.is_empty() {
            return;
        }
        let readers = self.readers.lock().unwrap();
        let accepted: Vec<_> = {
            let fence = fence.lock().unwrap();
            records
                .iter()
                .filter(|s| !fence.overflow && !fence.changed.contains(&s.entity))
                .collect()
        };
        // Mark all overlapping reads/writes, including those whose replies have
        // not arrived yet. A delayed commit acknowledgement is only a hint.
        Self::mark_changed(
            &readers,
            &records.iter().map(|s| s.entity.clone()).collect::<Vec<_>>(),
        );
        for registration in self
            .registrations
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
        {
            let mut view = registration.view.lock().unwrap();
            for record in &accepted {
                view.observe(registration.profile.as_ref(), &registration.options, record);
            }
        }
    }
    /// A complete, finite pass even when new greater keys arrive continuously.
    /// Population is independent of cache hits and never holds a view lock over I/O.
    pub async fn populate(&self, handle: &CacheHandle) -> Result<()> {
        self.check(handle)?;
        let _pass = handle.0.population.lock().await;
        let started = Instant::now();
        let before = handle.0.view.lock().unwrap().selectable_versions();
        let result = self.population_pass(handle).await;
        let mut view = handle.0.view.lock().unwrap();
        view.stats.population_seconds += started.elapsed().as_secs_f64();
        if result.is_ok() {
            view.stats.population_passes += 1;
            view.initialized = true;
            if before != view.selectable_versions() {
                handle.0.changed.notify_one();
            }
        } else {
            view.stats.population_errors += 1;
        }
        result
    }
    async fn population_pass(&self, handle: &CacheHandle) -> Result<()> {
        handle.0.view.lock().unwrap().stats.truncated = false;
        let mut unseen: BTreeMap<_, _> = handle
            .0
            .view
            .lock()
            .unwrap()
            .entries
            .iter()
            .map(|(key, entry)| (key.clone(), entry.state.version.clone()))
            .collect();
        let upper = self.population_upper_bound(handle).await?;
        let mut cursor = None;
        while let Some(upper) = &upper {
            let fence = self.begin_read();
            let mut page = self.population_page(handle, cursor.as_deref()).await?;
            if page.is_empty() {
                break;
            }
            let next = page.last().unwrap().entity.key();
            if cursor.as_ref().is_some_and(|cursor| &next <= cursor) {
                return Err(Error::Invalid("population cursor did not advance".into()));
            }
            page.retain(|s| &s.entity.key() <= upper);
            for record in &page {
                unseen.remove(&record.entity.key());
            }
            handle.0.view.lock().unwrap().stats.population_rows += page.len() as u64;
            self.observe(&page, Some(&fence));
            if fence.lock().unwrap().overflow {
                return Err(Error::Backend(
                    "population read overlapped too many mutations; retry".into(),
                ));
            }
            if &next >= upper {
                break;
            }
            cursor = Some(next);
            tokio::task::yield_now().await;
        }
        // Pending-only population also repairs external deletion/settlement.
        // Never erase a newer observation installed while this pass was running.
        let _readers = self.readers.lock().unwrap();
        let mut view = handle.0.view.lock().unwrap();
        for (key, version) in unseen {
            if let Some(entry) = view.entries.get(&key)
                && entry.state.version == version
            {
                handle.0.profile.invalidated(&entry.state.entity);
                view.remove(&key);
            }
        }
        Ok(())
    }
    async fn population_upper_bound(&self, handle: &CacheHandle) -> Result<Option<String>> {
        match handle.0.profile.population_scope() {
            PopulationScope::Pending => self.inner.pending_scan_upper_bound().await,
            PopulationScope::AllRecords => self.inner.scan_upper_bound().await,
        }
    }
    async fn population_page(
        &self,
        handle: &CacheHandle,
        after: Option<&str>,
    ) -> Result<Vec<EntityState>> {
        match handle.0.profile.population_scope() {
            PopulationScope::Pending => self.inner.scan_pending(after, 256).await,
            PopulationScope::AllRecords => self.inner.scan(after, 256).await,
        }
    }
    pub async fn get_with_profile(
        &self,
        entity: &EntityRef,
        handle: &CacheHandle,
        freshness: ReadFreshness,
    ) -> Result<Option<EntityState>> {
        self.check(handle)?;
        if matches!(freshness, ReadFreshness::Cached) {
            let mut view = handle.0.view.lock().unwrap();
            if let Some(entry) = view.entries.get(&entity.key()) {
                let record = entry.state.clone();
                view.stats.hits += 1;
                return Ok(Some(record));
            }
            view.stats.misses += 1;
        }
        self.get(entity).await
    }
    /// Oldest known selectable records. Empty/partial results are hints, not an
    /// authoritative absence check. Requests beyond capacity use durable fallback.
    pub async fn scan_with_profile(
        &self,
        handle: &CacheHandle,
        after: Option<&PendingAge>,
        limit: usize,
    ) -> Result<Vec<EntityState>> {
        self.check(handle)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let initialized = handle.0.view.lock().unwrap().initialized;
        if !initialized {
            self.populate(handle).await?;
        }
        if limit > handle.0.options.max_records {
            return self.scan_profile_fallback(handle, after, limit).await;
        }
        let cached = {
            let mut view = handle.0.view.lock().unwrap();
            let records: Vec<_> = view
                .order
                .iter()
                .take_while(|(dormant, _, _)| !*dormant)
                .filter(|(_, rank, key)| {
                    after.is_none_or(|a| {
                        (*rank, key.as_str()) > (a.pending_since, a.entity_key.as_str())
                    })
                })
                .take(limit)
                .map(|(_, _, key)| view.entries[key].state.clone())
                .collect();
            if records.len() < limit && view.stats.truncated {
                view.stats.misses += 1;
                None
            } else {
                view.stats.hits += 1;
                Some(records)
            }
        };
        match cached {
            Some(records) => Ok(records),
            None => self.scan_profile_fallback(handle, after, limit).await,
        }
    }
    async fn scan_profile_fallback(
        &self,
        handle: &CacheHandle,
        after: Option<&PendingAge>,
        limit: usize,
    ) -> Result<Vec<EntityState>> {
        let Some(upper) = self.population_upper_bound(handle).await? else {
            return Ok(Vec::new());
        };
        let mut cursor = None;
        let mut records = BTreeMap::new();
        loop {
            let fence = self.begin_read();
            let page = self.population_page(handle, cursor.as_deref()).await?;
            self.observe(&page, Some(&fence));
            if page.is_empty() {
                break;
            }
            for record in page {
                let key = record.entity.key();
                if key > upper {
                    return Ok(records.into_values().collect());
                }
                cursor = Some(key.clone());
                if let Some(rank) = handle.0.profile.rank(&record) {
                    let age = PendingAge {
                        pending_since: rank,
                        entity_key: key,
                    };
                    if after.is_none_or(|a| &age > a) {
                        records.insert(age, record);
                        if records.len() > limit {
                            records.pop_last();
                        }
                    }
                }
            }
            if cursor.as_ref() == Some(&upper) {
                break;
            }
        }
        Ok(records.into_values().collect())
    }
}

#[async_trait]
impl CoordinationStore for ProfiledStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        let fence = self.begin_read();
        let result = self.inner.get(e).await?;
        if let Some(record) = &result {
            self.observe(std::slice::from_ref(record), Some(&fence));
        } else {
            self.invalidate_observed([e.clone()], Some(&fence));
        }
        Ok(result)
    }
    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        let fence = self.begin_read();
        let records = self.inner.multi_get(entities).await?;
        if records.len() != entities.len()
            || records
                .iter()
                .zip(entities)
                .any(|(s, e)| s.as_ref().is_some_and(|s| &s.entity != e))
        {
            return Err(Error::Invalid("malformed cache multi_get response".into()));
        }
        // Missing records invalidate hints; errors are never treated as absence.
        let present: Vec<_> = records.iter().flatten().cloned().collect();
        self.observe(&present, Some(&fence));
        self.invalidate_observed(
            entities
                .iter()
                .zip(&records)
                .filter(|(_, s)| s.is_none())
                .map(|(e, _)| e.clone()),
            Some(&fence),
        );
        Ok(records)
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        let fence = self.begin_read();
        let result = self.inner.compare_and_set(v, s).await;
        match result {
            Ok(true) => self.committed(std::slice::from_ref(s), &fence),
            _ => self.invalidate([s.entity.clone()]),
        }
        result
    }
    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        let fence = self.begin_read();
        let outcomes = self.inner.compare_and_set_batch(writes).await;
        if outcomes.len() != writes.len() {
            self.invalidate(writes.iter().map(|w| w.replacement.entity.clone()));
            return outcomes;
        }
        let applied: Vec<_> = writes
            .iter()
            .zip(&outcomes)
            .filter(|(_, o)| matches!(o, CasOutcome::Applied))
            .map(|(w, _)| w.replacement.clone())
            .collect();
        self.committed(&applied, &fence);
        self.invalidate(
            writes
                .iter()
                .zip(&outcomes)
                .filter(|(_, o)| !matches!(o, CasOutcome::Applied))
                .map(|(w, _)| w.replacement.entity.clone()),
        );
        outcomes
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        let result = self.inner.delete(e, v).await;
        self.invalidate([e.clone()]);
        result
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        let fence = self.begin_read();
        let page = self.inner.scan(a, n).await?;
        self.observe(&page, Some(&fence));
        Ok(page)
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        let fence = self.begin_read();
        let page = self.inner.scan_pending(a, n).await?;
        self.observe(&page, Some(&fence));
        Ok(page)
    }
    async fn pending_scan_upper_bound(&self) -> Result<Option<String>> {
        self.inner.pending_scan_upper_bound().await
    }
    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        self.inner.scan_upper_bound().await
    }
    async fn scan_pending_by_age(
        &self,
        a: Option<&PendingAge>,
        n: usize,
    ) -> Result<Vec<EntityState>> {
        let fence = self.begin_read();
        let page = self.inner.scan_pending_by_age(a, n).await?;
        self.observe(&page, Some(&fence));
        Ok(page)
    }
}
