//! Bounded volatile preparation for ephemeral execution.
use crate::{
    EntityRef, Error, Result, TaskBatch, Timestamp,
    engine::MAX_ACTIVE_TASKS,
    source_tracking::{SourceWatch, Sources},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

#[derive(Clone, Debug)]
pub struct ReadyQueueOptions {
    /// Waiting batches, excluding work already assigned to workers.
    pub target: usize,
    pub max_inputs_per_task: usize,
    pub max_task_bytes: usize,
    /// Serialized waiting-task bytes, separate from the live-input limit.
    pub max_ready_bytes: usize,
    /// Bounded discovery retry when demand is sparse, ineligible or unchanged.
    pub retry_interval: Duration,
    /// Oldest-known storage discovery; None retains legacy rotating scans.
    pub discovery_cache: Option<crate::cache::CacheOptions>,
}

impl Default for ReadyQueueOptions {
    fn default() -> Self {
        Self {
            target: 8,
            max_inputs_per_task: 32,
            max_task_bytes: 1024 * 1024,
            max_ready_bytes: 8 * 1024 * 1024,
            retry_interval: Duration::from_millis(10),
            discovery_cache: None,
        }
    }
}

impl ReadyQueueOptions {
    pub fn low_watermark(&self) -> usize {
        self.target / 2
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(options) = &self.discovery_cache {
            options.validate()?;
        }
        crate::engine::validate_batch_limits(
            self.target,
            self.max_inputs_per_task,
            self.max_task_bytes,
        )?;
        if self.target == 0
            || self.target > MAX_ACTIVE_TASKS
            || self.max_ready_bytes < self.max_task_bytes
            || self.max_ready_bytes > 64 * 1024 * 1024
            || self.retry_interval < Duration::from_millis(1)
            || self.retry_interval > Duration::from_secs(60)
        {
            return Err(Error::Invalid(
                "ready queue requires target1..=1024, task<=queue bytes<=64 MiB and retry1ms..=60s"
                    .into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ReadyQueueSnapshot {
    pub discovery_cache: Option<crate::cache::CacheSnapshot>,
    pub target: usize,
    pub low_watermark: usize,
    pub ready_tasks: usize,
    pub ready_inputs: usize,
    pub ready_bytes: usize,
    pub refilling: bool,
    pub refill_calls: u64,
    pub refill_seconds: f64,
    pub prepared_tasks: u64,
    pub prepared_inputs: u64,
    pub claimed_tasks: u64,
    pub claimed_inputs: u64,
    pub invalidated_inputs: u64,
    pub invalidated_tasks: u64,
    pub discarded_preparation_inputs: u64,
    pub blocked_tasks: usize,
    pub empty_pulls: u64,
    pub peak_ready_tasks: usize,
    pub peak_ready_bytes: usize,
    pub batch_input_histogram: BTreeMap<usize, usize>,
    pub last_error: Option<String>,
}

pub(crate) struct PreparedBatch {
    pub(crate) batch: TaskBatch,
    pub(crate) bytes: usize,
    pub(crate) watches: BTreeMap<EntityRef, SourceWatch>,
    pub(crate) input_bytes: BTreeMap<String, usize>,
    pub(crate) position: usize,
}

pub(crate) struct ReadyQueue {
    pub(crate) options: ReadyQueueOptions,
    pub(crate) now: Timestamp,
    pub(crate) batches: VecDeque<PreparedBatch>,
    pub(crate) input_ids: BTreeSet<String>,
    pub(crate) batch_ids: BTreeSet<String>,
    pub(crate) bytes: usize,
    pub(crate) requested: bool,
    pub(crate) wake_generation: u64,
    pub(crate) next_refill: tokio::time::Instant,
    pub(crate) stats: ReadyQueueSnapshot,
    pub(crate) wake_reasons: BTreeSet<&'static str>,
    pub(crate) requested_ns: u64,
}

impl ReadyQueue {
    pub(crate) fn new(options: ReadyQueueOptions, now: Timestamp) -> Self {
        Self {
            stats: ReadyQueueSnapshot {
                target: options.target,
                low_watermark: options.low_watermark(),
                ..Default::default()
            },
            options,
            now,
            batches: VecDeque::new(),
            input_ids: BTreeSet::new(),
            batch_ids: BTreeSet::new(),
            bytes: 0,
            requested: true,
            wake_generation: 0,
            next_refill: tokio::time::Instant::now(),
            wake_reasons: BTreeSet::from(["configuration"]),
            requested_ns: crate::observations::active().map_or(0, |o| o.now()),
        }
    }
    pub(crate) fn snapshot(&self, refilling: bool) -> ReadyQueueSnapshot {
        let mut snapshot = self.stats.clone();
        snapshot.ready_tasks = self.batches.len();
        snapshot.ready_inputs = self.input_ids.len();
        snapshot.ready_bytes = self.bytes;
        snapshot.refilling = refilling;
        snapshot
    }
    pub(crate) fn contains_input(&self, id: &str) -> bool {
        self.input_ids.contains(id)
    }
    pub(crate) fn wake(&mut self, reason: &'static str) {
        if let Some(o) = crate::observations::active() {
            o.count("wake_calls", 1);
            o.count(reason, 1);
            if self.requested {
                o.count("wake_already_pending", 1);
            }
            if !self.requested && self.batches.len() <= self.options.low_watermark() {
                self.requested_ns = o.now();
            }
            self.wake_reasons.insert(reason);
        }
        if self.batches.len() <= self.options.low_watermark() {
            self.requested = true;
        }
        if self.requested {
            self.wake_generation = self.wake_generation.wrapping_add(1);
            self.next_refill = tokio::time::Instant::now();
        } else if let Some(o) = crate::observations::active() {
            o.count("wake_suppressed_above_watermark", 1);
        }
    }
    pub(crate) fn refill_limit(&self) -> usize {
        if self.bytes >= self.options.max_ready_bytes {
            0
        } else {
            self.options.target.saturating_sub(self.batches.len())
        }
    }
    pub(crate) fn push(
        &mut self,
        batch: TaskBatch,
        watches: BTreeMap<EntityRef, SourceWatch>,
    ) -> Result<()> {
        let bytes = serde_json::to_vec(&batch)?.len();
        if self.batches.len() >= self.options.target
            || self.bytes.saturating_add(bytes) > self.options.max_ready_bytes
        {
            return Err(Error::Invalid("ready queue reservation exceeded".into()));
        }
        self.stats.prepared_tasks += 1;
        if let Some(o) = crate::observations::active() {
            for input in &batch.inputs {
                o.task("prepared", input);
            }
        }
        self.stats.prepared_inputs += batch.inputs.len() as u64;
        *self
            .stats
            .batch_input_histogram
            .entry(batch.inputs.len())
            .or_default() += 1;
        self.bytes += bytes;
        self.input_ids
            .extend(batch.inputs.iter().map(|input| input.id.clone()));
        self.batch_ids.insert(batch.id.clone());
        let input_bytes = batch
            .inputs
            .iter()
            .map(|input| Ok((input.id.clone(), serde_json::to_vec(input)?.len())))
            .collect::<Result<_>>()?;
        self.batches.push_back(PreparedBatch {
            batch,
            bytes,
            watches,
            input_bytes,
            position: 0,
        });
        self.stats.peak_ready_tasks = self.stats.peak_ready_tasks.max(self.batches.len());
        self.stats.peak_ready_bytes = self.stats.peak_ready_bytes.max(self.bytes);
        Ok(())
    }
    pub(crate) fn pop(&mut self, sources: &Sources) -> Option<PreparedBatch> {
        let index = self
            .batches
            .iter()
            .position(|entry| !entry.watches.values().any(|watch| watch.blocked(sources)))?;
        let mut entry = self.batches.remove(index)?;
        entry.position = index;
        self.bytes -= entry.bytes;
        self.batch_ids.remove(&entry.batch.id);
        for input in &entry.batch.inputs {
            self.input_ids.remove(&input.id);
        }
        Some(entry)
    }

    /// Return watches separately: dropping the final watch reenters the tracker,
    /// so the caller must release its source-state lock before dropping them.
    pub(crate) fn invalidate(&mut self, sources: &Sources) -> (Vec<String>, Vec<SourceWatch>) {
        let mut removed = Vec::new();
        let mut retired = Vec::new();
        let mut kept = VecDeque::with_capacity(self.batches.len());
        while let Some(mut entry) = self.batches.pop_front() {
            let stale: BTreeSet<_> = entry
                .watches
                .iter()
                .filter(|(_, watch)| watch.stale(sources))
                .map(|(entity, _)| entity.clone())
                .collect();
            if !stale.is_empty() {
                self.bytes -= entry.bytes;
                let mut removed_bytes = 0;
                let mut removed_count = 0;
                entry.batch.inputs.retain(|input| {
                    if stale.contains(&input.entity) {
                        removed_bytes += entry
                            .input_bytes
                            .remove(&input.id)
                            .expect("prepared input size");
                        removed_count += 1;
                        self.input_ids.remove(&input.id);
                        removed.push(input.id.clone());
                        false
                    } else {
                        true
                    }
                });
                for entity in stale {
                    if let Some(watch) = entry.watches.remove(&entity) {
                        retired.push(watch);
                    }
                }
                if entry.batch.inputs.is_empty() {
                    self.batch_ids.remove(&entry.batch.id);
                    self.stats.invalidated_tasks += 1;
                    continue;
                }
                // Every removed member also removes one comma when survivors
                // remain. The frozen JSON sizes were captured during preparation.
                entry.bytes -= removed_bytes + removed_count;
                self.bytes += entry.bytes;
            }
            kept.push_back(entry);
        }
        self.batches = kept;
        self.stats.invalidated_inputs += removed.len() as u64;
        self.stats.blocked_tasks = self
            .batches
            .iter()
            .filter(|entry| entry.watches.values().any(|watch| watch.blocked(sources)))
            .count();
        if !removed.is_empty() {
            self.wake("wake_invalidation");
        }
        (removed, retired)
    }
    /// Restore a failed delivery at its original position, including when the
    /// claim bypassed an older batch blocked by a source mutation.
    pub(crate) fn restore_position(&mut self, entry: PreparedBatch) {
        self.bytes += entry.bytes;
        self.batch_ids.insert(entry.batch.id.clone());
        self.input_ids
            .extend(entry.batch.inputs.iter().map(|input| input.id.clone()));
        self.batches
            .insert(entry.position.min(self.batches.len()), entry);
    }
}
