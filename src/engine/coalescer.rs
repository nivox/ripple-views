//! Keyed single-flight coalescer with zero-linger wave promotion and bounded backpressure.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    hash::Hash,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

pub const DEFAULT_COALESCER_MAX_TRACKED_KEYS: usize = 4096;
pub const DEFAULT_COALESCER_MAX_WAVE_KEYS: usize = 256;

/// Configuration for keyed single-flight demand coalescing and backpressure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoalescerConfig {
    pub enabled: bool,
    pub max_tracked_keys: usize,
    pub max_wave_keys: usize,
}

impl Default for CoalescerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_tracked_keys: DEFAULT_COALESCER_MAX_TRACKED_KEYS,
            max_wave_keys: DEFAULT_COALESCER_MAX_WAVE_KEYS,
        }
    }
}

impl CoalescerConfig {
    /// Return a configuration with coalescing disabled (direct CAS path).
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Per-caller completion tracker across one or more promoted waves.
pub struct CallerTracker<K, E> {
    remaining: AtomicUsize,
    errors: Mutex<Vec<(K, E)>>,
    done: Notify,
}

impl<K, E> CallerTracker<K, E> {
    fn new(total_keys: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(total_keys),
            errors: Mutex::new(Vec::new()),
            done: Notify::new(),
        }
    }

    fn complete_ok(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.notify_one();
        }
    }

    fn complete_err(&self, key: K, err: E) {
        self.errors
            .lock()
            .expect("caller tracker errors lock poisoned")
            .push((key, err));
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.notify_one();
        }
    }

    async fn wait(&self) -> Vec<(K, E)> {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.remaining.load(Ordering::Acquire) == 0 {
                break;
            }
            notified.await;
        }
        std::mem::take(
            &mut *self
                .errors
                .lock()
                .expect("caller tracker errors lock poisoned"),
        )
    }
}

/// Handle held by an executing wave to release keys and notify waiters per attempt.
///
/// Dropping a `WaveHandle` with unreleased keys (e.g. on panic) automatically
/// releases them from `in_flight` and notifies their waiters with `panic_error`.
pub struct WaveHandle<K, D, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    D: Send + 'static,
    E: Clone + Send + Sync + 'static,
{
    coalescer: Arc<KeyedCoalescer<K, D, E>>,
    active_waiters: HashMap<K, Vec<Arc<CallerTracker<K, E>>>>,
}

impl<K, D, E> WaveHandle<K, D, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    D: Send + 'static,
    E: Clone + Send + Sync + 'static,
{
    /// Mark `keys` as succeeded, notify their waiters, and release them from `in_flight`.
    pub fn complete_ok(&mut self, keys: impl IntoIterator<Item = K>) {
        let mut released = Vec::new();
        for key in keys {
            if let Some(waiters) = self.active_waiters.remove(&key) {
                for waiter in waiters {
                    waiter.complete_ok();
                }
                released.push(key);
            }
        }
        if !released.is_empty() {
            self.coalescer.release_keys(released);
        }
    }

    /// Mark each `(key, err)` as failed, notify its waiters, and release `key` from `in_flight`.
    pub fn complete_err(&mut self, errors: impl IntoIterator<Item = (K, E)>) {
        let mut released = Vec::new();
        for (key, err) in errors {
            if let Some(waiters) = self.active_waiters.remove(&key) {
                for waiter in waiters {
                    waiter.complete_err(key.clone(), err.clone());
                }
                released.push(key);
            }
        }
        if !released.is_empty() {
            self.coalescer.release_keys(released);
        }
    }

    /// Mark all remaining active keys in this wave as failed with `err` and release them.
    pub fn complete_all_err(&mut self, err: E) {
        if self.active_waiters.is_empty() {
            return;
        }
        let drained: Vec<_> = self.active_waiters.drain().collect();
        let mut released = Vec::with_capacity(drained.len());
        for (key, waiters) in drained {
            for waiter in waiters {
                waiter.complete_err(key.clone(), err.clone());
            }
            released.push(key);
        }
        self.coalescer.release_keys(released);
    }
}

impl<K, D, E> Drop for WaveHandle<K, D, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    D: Send + 'static,
    E: Clone + Send + Sync + 'static,
{
    fn drop(&mut self) {
        if !self.active_waiters.is_empty() {
            let err = (self.coalescer.panic_error)();
            self.complete_all_err(err);
        }
    }
}

struct PendingEntry<D, K, E> {
    delta: D,
    waiters: Vec<Arc<CallerTracker<K, E>>>,
}

struct CoalescerState<K, D, E> {
    in_flight: HashSet<K>,
    pending: HashMap<K, PendingEntry<D, K, E>>,
    /// Distinct keys across `in_flight ∪ pending.keys()`.
    distinct_tracked: usize,
}

impl<K, D, E> Default for CoalescerState<K, D, E> {
    fn default() -> Self {
        Self {
            in_flight: HashSet::new(),
            pending: HashMap::new(),
            distinct_tracked: 0,
        }
    }
}

type MergeFn<D> = Arc<dyn Fn(&mut D, D) + Send + Sync>;
type ExecuteFn<K, D, E> =
    Arc<dyn Fn(HashMap<K, D>, WaveHandle<K, D, E>) -> BoxFuture<'static, ()> + Send + Sync>;

type PromotedWave<K, D, E> = (HashMap<K, D>, HashMap<K, Vec<Arc<CallerTracker<K, E>>>>);

/// Generic keyed single-flight coalescer with zero-linger wave promotion and
/// `max_tracked_keys` backpressure.
pub struct KeyedCoalescer<K, D, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    D: Send + 'static,
    E: Clone + Send + Sync + 'static,
{
    state: Mutex<CoalescerState<K, D, E>>,
    capacity_notify: Notify,
    max_tracked_keys: usize,
    max_wave_keys: usize,
    merge: MergeFn<D>,
    execute: ExecuteFn<K, D, E>,
    panic_error: fn() -> E,
}

impl<K, D, E> KeyedCoalescer<K, D, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    D: Send + 'static,
    E: Clone + Send + Sync + 'static,
{
    pub fn new(
        config: CoalescerConfig,
        merge: impl Fn(&mut D, D) + Send + Sync + 'static,
        execute: impl Fn(HashMap<K, D>, WaveHandle<K, D, E>) -> BoxFuture<'static, ()>
        + Send
        + Sync
        + 'static,
        panic_error: fn() -> E,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CoalescerState::default()),
            capacity_notify: Notify::new(),
            max_tracked_keys: config.max_tracked_keys.max(1),
            max_wave_keys: config.max_wave_keys.max(1),
            merge: Arc::new(merge),
            execute: Arc::new(execute),
            panic_error,
        })
    }

    /// Submit `items` for coalesced single-flight execution, awaiting durability of all keys.
    pub async fn submit(self: &Arc<Self>, mut items: HashMap<K, D>) -> Vec<(K, E)> {
        if items.is_empty() {
            return Vec::new();
        }

        let tracker = Arc::new(CallerTracker::new(items.len()));

        while !items.is_empty() {
            let notified = self.capacity_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let waves = {
                let mut state = self.state.lock().expect("coalescer state lock poisoned");

                // 1. Always merge keys already in `pending` or `in_flight` (0 new tracked keys).
                let existing_keys: Vec<K> = items
                    .keys()
                    .filter(|k| state.pending.contains_key(*k) || state.in_flight.contains(*k))
                    .cloned()
                    .collect();
                for key in existing_keys {
                    if let Some(delta) = items.remove(&key) {
                        Self::insert_pending(&mut state, &self.merge, key, delta, tracker.clone());
                    }
                }

                // 2. Admit new distinct keys up to `max_tracked_keys`.
                while state.distinct_tracked < self.max_tracked_keys && !items.is_empty() {
                    let Some(key) = items.keys().next().cloned() else {
                        break;
                    };
                    if let Some(delta) = items.remove(&key) {
                        Self::insert_pending(&mut state, &self.merge, key, delta, tracker.clone());
                    }
                }

                // 3. Immediately promote all pending keys not currently in_flight.
                self.promote_ready_waves(&mut state)
            };

            self.spawn_waves(waves);

            if !items.is_empty() {
                notified.await;
            }
        }

        tracker.wait().await
    }

    fn insert_pending(
        state: &mut CoalescerState<K, D, E>,
        merge: &MergeFn<D>,
        key: K,
        delta: D,
        tracker: Arc<CallerTracker<K, E>>,
    ) {
        if let Some(entry) = state.pending.get_mut(&key) {
            (merge)(&mut entry.delta, delta);
            entry.waiters.push(tracker);
        } else {
            if !state.in_flight.contains(&key) {
                state.distinct_tracked += 1;
            }
            state.pending.insert(
                key,
                PendingEntry {
                    delta,
                    waiters: vec![tracker],
                },
            );
        }
    }

    fn promote_ready_waves(
        &self,
        state: &mut CoalescerState<K, D, E>,
    ) -> Vec<PromotedWave<K, D, E>> {
        let ready_keys: Vec<K> = state
            .pending
            .keys()
            .filter(|k| !state.in_flight.contains(*k))
            .cloned()
            .collect();

        if ready_keys.is_empty() {
            return Vec::new();
        }

        let mut waves = Vec::new();
        let mut current_deltas = HashMap::new();
        let mut current_waiters = HashMap::new();

        for key in ready_keys {
            if let Some(entry) = state.pending.remove(&key) {
                state.in_flight.insert(key.clone());
                current_deltas.insert(key.clone(), entry.delta);
                current_waiters.insert(key, entry.waiters);

                if current_deltas.len() >= self.max_wave_keys {
                    waves.push((
                        std::mem::take(&mut current_deltas),
                        std::mem::take(&mut current_waiters),
                    ));
                }
            }
        }

        if !current_deltas.is_empty() {
            waves.push((current_deltas, current_waiters));
        }

        waves
    }

    fn spawn_waves(self: &Arc<Self>, waves: Vec<PromotedWave<K, D, E>>) {
        for (deltas, active_waiters) in waves {
            let handle = WaveHandle {
                coalescer: self.clone(),
                active_waiters,
            };
            let fut = (self.execute)(deltas, handle);
            tokio::spawn(fut);
        }
    }

    fn release_keys(self: &Arc<Self>, keys: Vec<K>) {
        let waves = {
            let mut state = self.state.lock().expect("coalescer state lock poisoned");
            for key in keys {
                if state.in_flight.remove(&key) && !state.pending.contains_key(&key) {
                    state.distinct_tracked = state.distinct_tracked.saturating_sub(1);
                }
            }
            self.promote_ready_waves(&mut state)
        };
        self.capacity_notify.notify_waiters();
        self.spawn_waves(waves);
    }
}
