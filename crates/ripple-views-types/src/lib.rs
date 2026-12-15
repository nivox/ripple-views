//! Minimal transport-neutral value types shared between `ripple-views` and `ripple-views-worker-sdk`.

use serde::{Deserialize, Deserializer, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Logical source time, expressed in a consistent caller-selected unit.
pub type Timestamp = u64;

/// Logical source duration, expressed in the same caller-selected unit as `Timestamp`.
pub type LogicalDuration = u64;

/// Wall-clock timestamp (e.g. epoch milliseconds) used for idle-record GC horizons and leases,
/// distinct from logical source `Timestamp`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WallTime(pub u64);

/// Flat per-change hints attached to a single `Change` (which carries `changed_at`).
pub type ChangeMetadata = BTreeMap<String, serde_json::Value>;

/// One timestamped metadata hint stored on an entity state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataEntry {
    pub timestamp: Timestamp,
    pub value: serde_json::Value,
}

/// Capacity bounds for `Metadata` semilattice merges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetadataLimits {
    pub max_entries_per_key: usize,
    pub max_total_entries: usize,
}

impl Default for MetadataLimits {
    fn default() -> Self {
        Self {
            max_entries_per_key: 16,
            max_total_entries: 64,
        }
    }
}

/// Bounded, commutative timestamped metadata semilattice for entity records.
///
/// Metadata is strictly an efficiency hint; missing or evicted entries must never
/// prevent a worker from producing a complete, accurate result.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Metadata {
    entries: BTreeMap<String, Vec<MetadataEntry>>,
}

impl<'de> Deserialize<'de> for Metadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut entries = BTreeMap::<String, Vec<MetadataEntry>>::deserialize(deserializer)?;
        for list in entries.values_mut() {
            normalize_entry_list(list);
        }
        entries.retain(|_, list| !list.is_empty());
        Ok(Self { entries })
    }
}

impl Metadata {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_change(changed_at: Timestamp, raw: ChangeMetadata) -> Self {
        let entries = raw
            .into_iter()
            .map(|(key, value)| {
                (
                    key,
                    vec![MetadataEntry {
                        timestamp: changed_at,
                        value,
                    }],
                )
            })
            .collect();
        Self { entries }
    }

    pub fn insert(
        &mut self,
        key: String,
        timestamp: Timestamp,
        value: serde_json::Value,
        limits: &MetadataLimits,
    ) {
        let mut single = Self::new();
        single
            .entries
            .insert(key, vec![MetadataEntry { timestamp, value }]);
        self.merge(single, limits);
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.values().map(Vec::len).sum()
    }

    pub fn key_count(&self) -> usize {
        self.entries.len()
    }

    pub fn get(&self, key: &str) -> Option<&[MetadataEntry]> {
        self.entries.get(key).map(Vec::as_slice)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &[MetadataEntry])> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Retain only entries with `timestamp >= min_earliest`.
    pub fn prune_before(&mut self, min_earliest: Timestamp) {
        self.entries.retain(|_, list| {
            list.retain(|entry| entry.timestamp >= min_earliest);
            !list.is_empty()
        });
    }

    /// Merge `other` into `self` associatively, commutatively, and idempotently,
    /// enforcing `limits.max_entries_per_key` and `limits.max_total_entries`.
    pub fn merge(&mut self, other: Metadata, limits: &MetadataLimits) {
        if limits.max_entries_per_key == 0 || limits.max_total_entries == 0 {
            self.entries.clear();
            return;
        }

        for (key, other_list) in other.entries {
            if other_list.is_empty() {
                continue;
            }
            let list = self.entries.entry(key).or_default();
            list.extend(other_list);
            normalize_entry_list(list);
            if list.len() > limits.max_entries_per_key {
                let excess = list.len() - limits.max_entries_per_key;
                list.drain(..excess);
            }
        }
        self.entries.retain(|_, list| !list.is_empty());

        let total = self.len();
        if total > limits.max_total_entries {
            let mut ranked: Vec<(Timestamp, String, usize)> = Vec::with_capacity(total);
            for (key, list) in &self.entries {
                for (idx, entry) in list.iter().enumerate() {
                    ranked.push((entry.timestamp, key.clone(), idx));
                }
            }
            ranked.sort_by(|(ts_a, key_a, idx_a), (ts_b, key_b, idx_b)| {
                ts_a.cmp(ts_b).then_with(|| key_a.cmp(key_b)).then_with(|| {
                    cmp_json_value(
                        &self.entries[key_a][*idx_a].value,
                        &self.entries[key_b][*idx_b].value,
                    )
                })
            });
            let drop_count = total - limits.max_total_entries;
            let mut keep_flags: BTreeMap<String, Vec<bool>> = self
                .entries
                .iter()
                .map(|(k, v)| (k.clone(), vec![true; v.len()]))
                .collect();
            for (_, key, idx) in ranked.into_iter().take(drop_count) {
                if let Some(flags) = keep_flags.get_mut(&key) {
                    flags[idx] = false;
                }
            }
            self.entries.retain(|key, list| {
                if let Some(flags) = keep_flags.get(key) {
                    let mut flag_iter = flags.iter().copied();
                    list.retain(|_| flag_iter.next().unwrap_or(false));
                }
                !list.is_empty()
            });
        }
    }
}

fn normalize_entry_list(list: &mut Vec<MetadataEntry>) {
    list.sort_by(cmp_metadata_entry);
    list.dedup_by(|a, b| a.timestamp == b.timestamp && a.value == b.value);
}

fn cmp_metadata_entry(a: &MetadataEntry, b: &MetadataEntry) -> Ordering {
    a.timestamp
        .cmp(&b.timestamp)
        .then_with(|| cmp_json_value(&a.value, &b.value))
}

fn json_variant_rank(value: &serde_json::Value) -> u8 {
    match value {
        serde_json::Value::Null => 0,
        serde_json::Value::Bool(_) => 1,
        serde_json::Value::Number(_) => 2,
        serde_json::Value::String(_) => 3,
        serde_json::Value::Array(_) => 4,
        serde_json::Value::Object(_) => 5,
    }
}

fn cmp_json_value(a: &serde_json::Value, b: &serde_json::Value) -> Ordering {
    use serde_json::Value;
    let rank_cmp = json_variant_rank(a).cmp(&json_variant_rank(b));
    if rank_cmp != Ordering::Equal {
        return rank_cmp;
    }
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Number(x), Value::Number(y)) => {
            if x == y {
                Ordering::Equal
            } else {
                x.to_string().cmp(&y.to_string())
            }
        }
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) => {
            for (xi, yi) in x.iter().zip(y.iter()) {
                let c = cmp_json_value(xi, yi);
                if c != Ordering::Equal {
                    return c;
                }
            }
            x.len().cmp(&y.len())
        }
        (Value::Object(x), Value::Object(y)) => {
            for ((kx, vx), (ky, vy)) in x.iter().zip(y.iter()) {
                let c = kx.cmp(ky).then_with(|| cmp_json_value(vx, vy));
                if c != Ordering::Equal {
                    return c;
                }
            }
            x.len().cmp(&y.len())
        }
        _ => Ordering::Equal,
    }
}

/// Identifies an upstream entity by the composite key
/// `(project_id, entity_type, entity_id)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityRef {
    pub project_id: Arc<str>,
    pub entity_type: Arc<str>,
    pub entity_id: String,
}

/// Inclusive range of original source change times consolidated into demand.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bounds {
    pub earliest: Timestamp,
    pub latest: Timestamp,
}

impl Bounds {
    pub fn at(time: Timestamp) -> Self {
        Self {
            earliest: time,
            latest: time,
        }
    }

    /// Preserve both the oldest and newest change, regardless of arrival order.
    pub fn merge(self, other: Self) -> Self {
        Self {
            earliest: self.earliest.min(other.earliest),
            latest: self.latest.max(other.latest),
        }
    }
}

/// Reference to a whole configured dependency path. Together with the enclosing
/// relationship ID, identifies the current traversal position without copying a path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ImpactContinuation {
    pub view_id: Arc<str>,
    /// `ViewDependency.id` within this view. It remains unchanged across hops.
    pub view_dependency_id: Arc<str>,
}

/// Proven freshness coverage for a view entity, scoped by `ViewEntityRef`'s incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewCoverage {
    pub covered_through: Timestamp,
}

/// Composite identity of a materialized record, separate from source identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ViewEntityRef {
    pub project_id: Arc<str>,
    pub view_id: Arc<str>,
    pub instance_id: Arc<str>,
    pub incarnation: Arc<str>,
    pub entity_id: String,
}
