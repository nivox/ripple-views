use super::workload::Plan;
use ripple_views::model::{LogicalDuration, SourceClock, Timestamp};
use std::{
    sync::{
        Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Monotonically-clamped microsecond `SourceClock` so `covered_through > latest`
/// waits at most ~1 µs instead of a full millisecond tick.
#[derive(Debug, Default)]
pub struct MicrosSourceClock {
    last: AtomicU64,
}

impl MicrosSourceClock {
    pub fn new() -> Self {
        Self::default()
    }

    fn raw_micros() -> u64 {
        let us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        u64::try_from(us).unwrap_or(u64::MAX).max(1)
    }
}

impl SourceClock for MicrosSourceClock {
    fn now(&self) -> Timestamp {
        let raw = Self::raw_micros();
        self.last.fetch_max(raw, Ordering::AcqRel).max(raw)
    }

    fn duration_until(&self, target: Timestamp) -> Option<Duration> {
        let now = self.now();
        if target <= now {
            None
        } else {
            Some(Duration::from_micros(target - now))
        }
    }

    fn duration_to_logical(&self, duration: Duration) -> LogicalDuration {
        u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
    }
}

/// Wait until `clock.now() > max_latest` and all concurrent upstream mutations
/// at or below `read_ts` are visible in `PipelineState::upstream_versions`.
pub async fn wait_past(
    clock: &MicrosSourceClock,
    state: &PipelineState,
    max_latest: Timestamp,
) -> Timestamp {
    loop {
        let now = clock.now();
        if now > max_latest {
            return state.barrier_read_ts(clock);
        }
        tokio::task::yield_now().await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaterializedView {
    pub covered_through: Timestamp,
    pub root_version: u64,
    pub contributing_checksum: u64,
}

pub(super) struct PipelineState {
    upstream_versions: Vec<AtomicU64>,
    visibility_barrier: RwLock<()>,
    materialized_views: Vec<Mutex<Option<MaterializedView>>>,
}

impl PipelineState {
    pub fn new(plan: &Plan) -> Self {
        let upstream_versions = (0..plan.total_source_slots)
            .map(|_| AtomicU64::new(0))
            .collect();
        let materialized_views = (0..plan.total_view_slots)
            .map(|_| Mutex::new(None))
            .collect();
        Self {
            upstream_versions,
            visibility_barrier: RwLock::new(()),
            materialized_views,
        }
    }

    /// Atomically assign an upstream timestamp and expose the mutation to readers
    /// before the source clock can advance past it (read-after-event-time visibility).
    pub fn emit_upstream_batch(&self, clock: &MicrosSourceClock, slots: &[usize]) -> Timestamp {
        let _guard = self.visibility_barrier.read().expect("visibility lock");
        let ts = clock.now();
        for &slot in slots {
            self.upstream_versions[slot].fetch_max(ts, Ordering::AcqRel);
        }
        ts
    }

    /// Fence against any in-flight `emit_upstream_batch` and return a fresh `read_ts`.
    pub fn barrier_read_ts(&self, clock: &MicrosSourceClock) -> Timestamp {
        let _guard = self.visibility_barrier.write().expect("visibility lock");
        clock.now()
    }

    pub fn get_upstream_version(&self, slot: usize) -> u64 {
        self.upstream_versions[slot].load(Ordering::Acquire)
    }

    /// Write a materialized view ordered by `covered_through` (matching destination contract).
    pub fn write_materialized_view(&self, view_slot: usize, view: MaterializedView) {
        let mut guard = self.materialized_views[view_slot]
            .lock()
            .expect("view slot mutex");
        if guard.is_none_or(|prev| view.covered_through >= prev.covered_through) {
            *guard = Some(view);
        }
    }

    pub fn get_materialized_view(&self, view_slot: usize) -> Option<MaterializedView> {
        *self.materialized_views[view_slot]
            .lock()
            .expect("view slot mutex")
    }

    /// Deterministically compute `(root_version, contributing_checksum, max_contributing_ts)`
    /// from current `upstream_versions` across the root and all contributing descendants.
    pub fn compute_expected_view(
        &self,
        plan: &Plan,
        project_idx: usize,
        root_type_idx: usize,
        root_entity_idx: usize,
    ) -> (u64, u64, u64) {
        let root_slot = plan.source_slot(project_idx, root_type_idx, root_entity_idx);
        let root_ver = self.get_upstream_version(root_slot);
        let mut max_ts = root_ver;
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        hash = fnv1a_u64(hash, root_type_idx as u64);
        hash = fnv1a_u64(hash, root_entity_idx as u64);
        hash = fnv1a_u64(hash, root_ver);

        let mut stack = vec![(root_type_idx, root_entity_idx)];
        while let Some((t_idx, e_idx)) = stack.pop() {
            for &(child_type, child_entity) in
                &plan.entity_types[t_idx].children_of[project_idx][e_idx]
            {
                let c_slot = plan.source_slot(project_idx, child_type, child_entity);
                let c_ver = self.get_upstream_version(c_slot);
                max_ts = max_ts.max(c_ver);
                hash = fnv1a_u64(hash, child_type as u64);
                hash = fnv1a_u64(hash, child_entity as u64);
                hash = fnv1a_u64(hash, c_ver);
                stack.push((child_type, child_entity));
            }
        }

        (root_ver, hash, max_ts)
    }

    /// Returns true once every non-poisoned project's materialized views match
    /// the latest upstream mutations.
    pub fn all_healthy_views_caught_up(&self, plan: &Plan, poisoned_projects: usize) -> bool {
        for (view_idx, view) in plan.views.iter().enumerate() {
            let root_count = plan.entity_types[view.root_type_idx].count;
            for proj_idx in poisoned_projects..plan.projects.len() {
                for root_entity_idx in 0..root_count {
                    let (exp_root_ver, exp_checksum, max_ts) = self.compute_expected_view(
                        plan,
                        proj_idx,
                        view.root_type_idx,
                        root_entity_idx,
                    );
                    if max_ts == 0 {
                        continue;
                    }
                    for inst_idx in 0..view.instances.len() {
                        let v_slot = plan.view_slot(view_idx, proj_idx, inst_idx, root_entity_idx);
                        let Some(actual) = self.get_materialized_view(v_slot) else {
                            return false;
                        };
                        if actual.root_version != exp_root_ver
                            || actual.contributing_checksum != exp_checksum
                            || actual.covered_through <= max_ts
                        {
                            return false;
                        }
                    }
                }
            }
        }
        true
    }
}

#[inline]
fn fnv1a_u64(mut hash: u64, val: u64) -> u64 {
    for b in val.to_le_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}
