use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;

/// Logical source time, expressed in a consistent caller-selected unit.
pub type Timestamp = u64;

/// Logical source duration, expressed in the same caller-selected unit as `Timestamp`.
pub type LogicalDuration = u64;

/// Scheduling parameters that determine when pending view refresh demand becomes eligible.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshTiming {
    pub stability_period: LogicalDuration,
    pub max_latency: LogicalDuration,
}

impl RefreshTiming {
    /// Compute `min(bounds.latest + stability_period, bounds.earliest + max_latency)`
    /// using saturating arithmetic.
    pub fn eligible_at(&self, bounds: Bounds) -> Timestamp {
        bounds
            .latest
            .saturating_add(self.stability_period)
            .min(bounds.earliest.saturating_add(self.max_latency))
    }
}

/// Wall-clock timestamp (e.g. epoch milliseconds) used only for idle-record GC horizons,
/// distinct from logical source `Timestamp`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WallTime(pub u64);

/// Provides wall-clock timestamps for `settled_at` and GC retention horizons.
pub trait WallClock: Send + Sync {
    fn now(&self) -> WallTime;
}

/// Default `WallClock` backed by `SystemTime::now()` in milliseconds since `UNIX_EPOCH`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn now(&self) -> WallTime {
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        WallTime(millis)
    }
}

/// Deterministic `WallClock` for tests and logical wall-clock simulations.
#[derive(Debug)]
pub struct ManualWallClock {
    now: AtomicU64,
}

impl ManualWallClock {
    pub fn new(initial: WallTime) -> Self {
        Self {
            now: AtomicU64::new(initial.0),
        }
    }

    pub fn set(&self, ts: WallTime) {
        self.now.store(ts.0, AtomicOrdering::Release);
    }

    pub fn advance(&self, delta: Duration) -> WallTime {
        let delta_ms = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX);
        let prev = self.now.fetch_add(delta_ms, AtomicOrdering::AcqRel);
        WallTime(prev.saturating_add(delta_ms))
    }
}

impl WallClock for ManualWallClock {
    fn now(&self) -> WallTime {
        WallTime(self.now.load(AtomicOrdering::Acquire))
    }
}

/// Time unit used when adapting `WallClock` or `ManualSourceClock` to logical `Timestamp`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampUnit {
    Millis,
    Secs,
}

impl TimestampUnit {
    pub fn from_millis(self, millis: u64) -> Timestamp {
        match self {
            Self::Millis => millis,
            Self::Secs => millis / 1_000,
        }
    }

    pub fn to_duration(self, delta: LogicalDuration) -> Duration {
        match self {
            Self::Millis => Duration::from_millis(delta),
            Self::Secs => Duration::from_secs(delta),
        }
    }

    pub fn from_duration(self, duration: Duration) -> LogicalDuration {
        match self {
            Self::Millis => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            Self::Secs => duration.as_secs(),
        }
    }
}

/// Provides current logical source time and real-time wait conversion for `eligible_at` scheduling.
pub trait SourceClock: Send + Sync {
    fn now(&self) -> Timestamp;
    fn duration_until(&self, target: Timestamp) -> Option<Duration>;
    fn duration_to_logical(&self, duration: Duration) -> LogicalDuration;
}

/// `SourceClock` adapter backed by a `WallClock` and a `TimestampUnit`.
#[derive(Clone)]
pub struct WallClockSourceClock {
    clock: Arc<dyn WallClock>,
    unit: TimestampUnit,
}

impl WallClockSourceClock {
    pub fn new(clock: Arc<dyn WallClock>, unit: TimestampUnit) -> Self {
        Self { clock, unit }
    }

    pub fn millis(clock: Arc<dyn WallClock>) -> Self {
        Self::new(clock, TimestampUnit::Millis)
    }

    pub fn secs(clock: Arc<dyn WallClock>) -> Self {
        Self::new(clock, TimestampUnit::Secs)
    }
}

impl SourceClock for WallClockSourceClock {
    fn now(&self) -> Timestamp {
        self.unit.from_millis(self.clock.now().0)
    }

    fn duration_until(&self, target: Timestamp) -> Option<Duration> {
        let now = self.now();
        if target <= now {
            None
        } else {
            Some(self.unit.to_duration(target - now))
        }
    }

    fn duration_to_logical(&self, duration: Duration) -> LogicalDuration {
        self.unit.from_duration(duration)
    }
}

/// Deterministic `SourceClock` for tests and logical-clock deployments.
#[derive(Debug)]
pub struct ManualSourceClock {
    now: AtomicU64,
    unit: TimestampUnit,
}

impl ManualSourceClock {
    pub fn new(initial: Timestamp, unit: TimestampUnit) -> Self {
        Self {
            now: AtomicU64::new(initial),
            unit,
        }
    }

    pub fn set(&self, ts: Timestamp) {
        self.now.store(ts, AtomicOrdering::Release);
    }

    pub fn advance(&self, delta: LogicalDuration) -> Timestamp {
        self.now
            .fetch_add(delta, AtomicOrdering::AcqRel)
            .saturating_add(delta)
    }
}

impl SourceClock for ManualSourceClock {
    fn now(&self) -> Timestamp {
        self.now.load(AtomicOrdering::Acquire)
    }

    fn duration_until(&self, target: Timestamp) -> Option<Duration> {
        let now = self.now();
        if target <= now {
            None
        } else {
            Some(self.unit.to_duration(target - now))
        }
    }

    fn duration_to_logical(&self, duration: Duration) -> LogicalDuration {
        self.unit.from_duration(duration)
    }
}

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

/// Registered upstream source entity type.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SourceEntityType {
    pub id: Arc<str>,
}

/// Source dependency from an owner to related entities. Impact resolution runs
/// from a changed related entity to affected owners.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRelationship {
    /// Identifies the resolver behavior; a behavior change requires a new ID.
    pub id: Arc<str>,
    pub owner_type: Arc<str>,
    pub related_type: Arc<str>,
    /// Repeat this lookup on each returned entity as well as advancing the path.
    /// The resolver returns immediate targets; recursive relationships must have
    /// matching owner and related types. Applies to every view using this relationship.
    #[serde(default)]
    pub recursive: bool,
}

impl SourceRelationship {
    fn validate_recursion(&self) -> Result<(), DependencyError> {
        if self.recursive && self.owner_type != self.related_type {
            return Err(DependencyError::RecursiveTypeMismatch {
                relationship_id: self.id.to_string(),
                owner_type: self.owner_type.to_string(),
                related_type: self.related_type.to_string(),
            });
        }
        Ok(())
    }
}

/// One explicitly named contribution path, declared in impact order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewDependency {
    /// Configuration-defined identity of this entire path, unique within a view.
    pub id: Arc<str>,
    pub input_type: Arc<str>,
    /// Relationship IDs from the contributing input toward the view root.
    /// Each relationship may appear at most once so its position is unambiguous.
    pub path: Vec<Arc<str>>,
}

/// Static view definition shared by projects. The root contributes implicitly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewDefinition {
    /// Identifies the view and its materializer behavior.
    pub id: Arc<str>,
    /// One output per root source entity, using that source entity's ID.
    pub root_entity_type: Arc<str>,
    pub dependencies: Vec<ViewDependency>,
    pub stability_period: LogicalDuration,
    pub max_latency: LogicalDuration,
}

impl ViewDefinition {
    /// Extract the scheduling timing parameters for this view.
    pub fn timing(&self) -> RefreshTiming {
        RefreshTiming {
            stability_period: self.stability_period,
            max_latency: self.max_latency,
        }
    }

    /// Look up a continuation's named path in this static view definition.
    pub fn dependency(&self, id: &str) -> Option<&ViewDependency> {
        self.dependencies
            .iter()
            .find(|dependency| dependency.id.as_ref() == id)
    }
}

/// Destination after a relationship lookup in a named dependency path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImpactProgress<'a> {
    Resolve { relationship_id: &'a str },
    Refresh,
}

/// Demand to install on each lookup target: optionally repeat the current
/// relationship and always advance to the next lookup or view refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImpactExpansion<'a> {
    pub repeat_relationship: Option<&'a str>,
    pub next: ImpactProgress<'a>,
}

impl ViewDependency {
    /// Find the next lookup, or refresh at the end of the path. An unrelated
    /// relationship is an error, never an implicit terminal step. This only
    /// advances the path; use `expand` to include relationship recursion.
    pub fn advance(&self, relationship_id: &str) -> Result<ImpactProgress<'_>, DependencyError> {
        let index = self
            .path
            .iter()
            .position(|id| id.as_ref() == relationship_id)
            .ok_or_else(|| DependencyError::RelationshipNotInPath {
                dependency_id: self.id.to_string(),
                relationship_id: relationship_id.into(),
            })?;
        Ok(match self.path.get(index + 1) {
            Some(next) => ImpactProgress::Resolve {
                relationship_id: next.as_ref(),
            },
            None => ImpactProgress::Refresh,
        })
    }

    /// Describe both obligations for each returned target, preserving the same
    /// continuation IDs and original bounds. Repetition is within this stage,
    /// not a second occurrence of the relationship in the configured path.
    pub fn expand<'a>(
        &'a self,
        relationship: &'a SourceRelationship,
    ) -> Result<ImpactExpansion<'a>, DependencyError> {
        relationship.validate_recursion()?;
        Ok(ImpactExpansion {
            repeat_relationship: relationship.recursive.then_some(relationship.id.as_ref()),
            next: self.advance(&relationship.id)?,
        })
    }
}

/// Lifecycle phase of a single view incarnation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum IncarnationPhase {
    Initializing,
    Refreshing { destination: Arc<str> },
    Ready { destination: Arc<str> },
}

/// Logical incarnation identity paired with its current lifecycle phase and physical destination.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncarnationState {
    pub incarnation: Arc<str>,
    #[serde(flatten)]
    pub phase: IncarnationPhase,
}

impl IncarnationState {
    pub fn destination(&self) -> Option<&Arc<str>> {
        match &self.phase {
            IncarnationPhase::Initializing => None,
            IncarnationPhase::Refreshing { destination }
            | IncarnationPhase::Ready { destination } => Some(destination),
        }
    }

    pub fn tracked(&self) -> Option<TrackedIncarnation<'_>> {
        self.destination().map(|destination| TrackedIncarnation {
            incarnation: &self.incarnation,
            destination,
        })
    }
}

/// Borrowed view of an incarnation that receives live change tracking and refresh demand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackedIncarnation<'a> {
    pub incarnation: &'a Arc<str>,
    pub destination: &'a Arc<str>,
}

/// Cleanup obligation for an incarnation belonging to a `Disabling` view instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum DisablingIncarnation {
    CancellingInit {
        incarnation: Arc<str>,
    },
    Reclaiming {
        incarnation: Arc<str>,
        destination: Arc<str>,
    },
}

impl DisablingIncarnation {
    pub fn incarnation(&self) -> &Arc<str> {
        match self {
            Self::CancellingInit { incarnation } | Self::Reclaiming { incarnation, .. } => {
                incarnation
            }
        }
    }
}

/// Lifecycle state of a single view instance within a project.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ViewInstanceState {
    Active {
        current: IncarnationState,
    },
    Migrating {
        current: IncarnationState,
        target: IncarnationState,
    },
    FinalizingMigration {
        current: IncarnationState,
        retired: IncarnationState,
    },
    Disabling {
        incarnations: Vec<DisablingIncarnation>,
    },
    Disabled,
}

impl ViewInstanceState {
    /// Incarnation keys and destinations that should receive live change tracking and refresh demand.
    pub fn tracked_incarnations(&self) -> Vec<TrackedIncarnation<'_>> {
        match self {
            Self::Active { current } | Self::FinalizingMigration { current, .. } => {
                current.tracked().into_iter().collect()
            }
            Self::Migrating { current, target } => {
                let mut out = Vec::with_capacity(2);
                if let Some(t) = current.tracked() {
                    out.push(t);
                }
                if let Some(t) = target.tracked() {
                    out.push(t);
                }
                out
            }
            Self::Disabling { .. } | Self::Disabled => Vec::new(),
        }
    }
}

/// Lifecycle status of a project.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectStatus {
    #[default]
    Active,
    Deleting,
}

/// Per-view instance configuration owned by a project.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectViewConfig {
    #[serde(default)]
    pub instances: BTreeMap<Arc<str>, ViewInstanceState>,
}

/// Project scope and the views relevant to incoming changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    pub id: Arc<str>,
    #[serde(default)]
    pub status: ProjectStatus,
    /// Per-view instance configurations enabled or tracked by this project.
    pub views: BTreeMap<Arc<str>, ProjectViewConfig>,
}

impl Project {
    pub fn is_active(&self) -> bool {
        self.status == ProjectStatus::Active
    }

    pub fn is_deleting(&self) -> bool {
        self.status == ProjectStatus::Deleting
    }
}

/// Static source types, relationships, and views, plus project selections of those views.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configuration {
    #[serde(default)]
    pub source_types: Vec<SourceEntityType>,
    pub relationships: Vec<SourceRelationship>,
    pub views: Vec<ViewDefinition>,
    pub projects: Vec<Project>,
}

/// Reference to a whole configured dependency path. Together with the enclosing
/// relationship ID, identifies the current traversal position without copying a path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ImpactContinuation {
    pub view_id: Arc<str>,
    /// `ViewDependency.id` within this view. It remains unchanged across hops.
    pub view_dependency_id: Arc<str>,
}

/// Maximum byte length retained for `FailureState::last_error`.
pub const MAX_FAILURE_ERROR_LEN: usize = 512;

/// Durable retry/backoff state for a failing demand obligation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailureState {
    pub consecutive_failures: u32,
    pub retry_after: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl FailureState {
    pub fn new(
        consecutive_failures: u32,
        retry_after: Timestamp,
        last_error: Option<String>,
    ) -> Self {
        Self {
            consecutive_failures,
            retry_after,
            last_error: last_error.map(truncate_error),
        }
    }
}

fn truncate_error(mut msg: String) -> String {
    if msg.len() > MAX_FAILURE_ERROR_LEN {
        let mut end = MAX_FAILURE_ERROR_LEN;
        while !msg.is_char_boundary(end) {
            end -= 1;
        }
        msg.truncate(end);
    }
    msg
}

/// Pending shared lookup and retained coverage, keyed by relationship ID in `SourceEntityState`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImpactDemand {
    /// Pending bounds per continuation.
    /// Encoded as pairs so structured keys also round-trip through JSON.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "pair_map")]
    pub pending: BTreeMap<ImpactContinuation, Bounds>,
    /// Retained exclusive coverage watermarks per continuation.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", with = "pair_map")]
    pub covered: BTreeMap<ImpactContinuation, Timestamp>,
    /// Present only while `has_pending()` and the last resolution attempt failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<FailureState>,
}

impl ImpactDemand {
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.covered.is_empty() && self.failure.is_none()
    }

    pub fn pending_since(&self) -> Option<Timestamp> {
        self.pending.values().map(|bounds| bounds.earliest).min()
    }

    /// Effective scheduling eligibility: `max(pending_since, retry_after)` when pending.
    pub fn eligible_at(&self) -> Option<Timestamp> {
        self.pending_since()
            .map(|ts| self.failure.as_ref().map_or(ts, |f| ts.max(f.retry_after)))
    }

    pub fn has_failure(&self) -> bool {
        self.has_pending() && self.failure.is_some()
    }
}

/// Proven freshness coverage for a view entity, scoped by `ViewEntityRef`'s incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewCoverage {
    pub covered_through: Timestamp,
}

/// Pending direct view demand.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshDemand {
    pub bounds: Bounds,
    pub eligible_at: Timestamp,
    #[serde(default, skip_serializing_if = "Metadata::is_empty")]
    pub metadata: Metadata,
    /// Present only when the last refresh attempt failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<FailureState>,
}

impl RefreshDemand {
    /// Construct pending refresh demand with `eligible_at` computed from `bounds` and `timing`.
    pub fn new(bounds: Bounds, metadata: Metadata, timing: &RefreshTiming) -> Self {
        Self {
            bounds,
            eligible_at: timing.eligible_at(bounds),
            metadata,
            failure: None,
        }
    }

    /// Effective scheduling eligibility: `max(eligible_at, retry_after)`.
    pub fn effective_eligible_at(&self) -> Timestamp {
        self.failure
            .as_ref()
            .map_or(self.eligible_at, |f| self.eligible_at.max(f.retry_after))
    }
}

/// Durable source coordination state, containing demand and retained coverage rather than source data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceEntityState {
    pub entity: EntityRef,
    /// Identifies this instantiation of the coordination record. Stays unchanged
    /// during updates; deletion and recreation require a fresh, non-repeating value.
    /// Runtime checks compare a result's captured generation with this value to
    /// reject results from a previous instantiation.
    /// Separate from storage-managed `revision_seq` used for optimistic locking.
    pub generation: String,
    #[serde(default, skip_serializing_if = "Metadata::is_empty")]
    pub metadata: Metadata,
    /// Impact demand and retained coverage keyed by `SourceRelationship.id`.
    pub impacts: BTreeMap<Arc<str>, ImpactDemand>,
    /// Wall-clock time when all impact continuations became settled.
    /// Invariant: `Some(_)` iff `!self.has_pending()` (and `self.metadata.is_empty()`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_at: Option<WallTime>,
}

impl SourceEntityState {
    /// True when at least one relationship continuation has pending demand.
    pub fn has_pending(&self) -> bool {
        self.impacts.values().any(ImpactDemand::has_pending)
    }

    /// Earliest pending source timestamp across all relationships and continuations.
    pub fn pending_since(&self) -> Option<Timestamp> {
        self.impacts
            .values()
            .filter_map(ImpactDemand::pending_since)
            .min()
    }

    /// Earliest effective eligibility across all pending relationships.
    pub fn eligible_at(&self) -> Option<Timestamp> {
        self.impacts
            .values()
            .filter_map(ImpactDemand::eligible_at)
            .min()
    }

    /// True when at least one pending relationship has a recorded `FailureState`.
    pub fn has_failure(&self) -> bool {
        self.impacts.values().any(ImpactDemand::has_failure)
    }

    /// Record a resolution failure for `relationship_id` if it still has pending demand.
    pub fn record_resolution_failure(
        &mut self,
        relationship_id: &str,
        retry_after: Timestamp,
        last_error: Option<String>,
    ) -> Option<&FailureState> {
        let impact = self.impacts.get_mut(relationship_id)?;
        if !impact.has_pending() {
            return None;
        }
        let next_failures = impact
            .failure
            .as_ref()
            .map_or(1, |f| f.consecutive_failures.saturating_add(1));
        impact.failure = Some(FailureState::new(next_failures, retry_after, last_error));
        impact.failure.as_ref()
    }

    /// Merge incoming demand for `(relationship_id, continuation)`, suppressing or
    /// clamping against retained `covered_through`, and updating `metadata` and `settled_at`.
    /// Returns `true` if pending demand was installed or widened.
    pub fn apply_demand(
        &mut self,
        relationship_id: impl Into<Arc<str>>,
        continuation: ImpactContinuation,
        mut bounds: Bounds,
        metadata: Metadata,
        limits: &MetadataLimits,
    ) -> bool {
        let relationship_id: Arc<str> = relationship_id.into();
        if let Some(&covered_through) = self
            .impacts
            .get(&relationship_id)
            .and_then(|impact| impact.covered.get(&continuation))
        {
            if covered_through > bounds.latest {
                return false;
            }
            bounds.earliest = bounds.earliest.max(covered_through);
        }

        let impact = self.impacts.entry(relationship_id).or_default();
        impact
            .pending
            .entry(continuation)
            .and_modify(|existing| *existing = existing.merge(bounds))
            .or_insert(bounds);
        self.settled_at = None;
        self.metadata.merge(metadata, limits);
        if let Some(min_earliest) = self.pending_since() {
            self.metadata.prune_before(min_earliest);
        }
        true
    }

    /// Record proven `covered_through` for `continuations` on `relationship_id`.
    /// Clears settled continuations, narrows partially covered ones, prunes metadata,
    /// and sets `settled_at` when no pending continuations remain.
    pub fn apply_resolution_coverage(
        &mut self,
        relationship_id: &str,
        continuations: &[ImpactContinuation],
        covered_through: Timestamp,
        settled_at: WallTime,
    ) -> bool {
        if continuations.is_empty() {
            return false;
        }
        let Some(impact) = self.impacts.get_mut(relationship_id) else {
            return false;
        };

        let mut changed = false;
        if impact.failure.take().is_some() {
            changed = true;
        }
        for continuation in continuations {
            let prev_covered = impact.covered.get(continuation).copied();
            let effective = prev_covered.map_or(covered_through, |c| c.max(covered_through));
            if prev_covered != Some(effective) {
                impact.covered.insert(continuation.clone(), effective);
                changed = true;
            }
            if let Some(bounds) = impact.pending.get_mut(continuation) {
                if effective > bounds.latest {
                    impact.pending.remove(continuation);
                    changed = true;
                } else if effective > bounds.earliest {
                    bounds.earliest = effective;
                    changed = true;
                }
            }
        }

        if let Some(min_earliest) = self.pending_since() {
            self.metadata.prune_before(min_earliest);
            if self.settled_at.is_some() {
                self.settled_at = None;
                changed = true;
            }
        } else {
            if !self.metadata.is_empty() {
                self.metadata.clear();
                changed = true;
            }
            if self.settled_at.is_none() {
                self.settled_at = Some(settled_at);
                changed = true;
            }
        }

        changed
    }

    /// Prune retired `(relationship_id, continuation)` entries cleanly without error,
    /// maintaining the `metadata` and `settled_at` invariants.
    pub fn retain_continuations(
        &mut self,
        mut keep: impl FnMut(&str, &ImpactContinuation) -> bool,
        settled_at: WallTime,
    ) {
        for (rel_id, impact) in &mut self.impacts {
            impact.pending.retain(|c, _| keep(rel_id.as_ref(), c));
            impact.covered.retain(|c, _| keep(rel_id.as_ref(), c));
            if !impact.has_pending() {
                impact.failure = None;
            }
        }
        self.impacts.retain(|_, impact| !impact.is_empty());

        if let Some(min_earliest) = self.pending_since() {
            self.metadata.prune_before(min_earliest);
            self.settled_at = None;
        } else {
            self.metadata.clear();
            if self.settled_at.is_none() {
                self.settled_at = Some(settled_at);
            }
        }
    }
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

/// Lifecycle state of a view entity: either pending refresh or settled with retained coverage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewStatus {
    Pending {
        demand: RefreshDemand,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        coverage: Option<ViewCoverage>,
    },
    Settled {
        coverage: ViewCoverage,
        settled_at: WallTime,
    },
}

/// Durable coordination state for one view entity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewEntityState {
    pub entity: ViewEntityRef,
    /// Runtime record generation, with the same semantics as source generations.
    /// Storage-managed `revision_seq` remains outside the domain model.
    pub generation: String,
    pub status: ViewStatus,
}

impl ViewEntityState {
    pub fn has_pending(&self) -> bool {
        matches!(self.status, ViewStatus::Pending { .. })
    }

    pub fn pending_since(&self) -> Option<Timestamp> {
        match &self.status {
            ViewStatus::Pending { demand, .. } => Some(demand.bounds.earliest),
            ViewStatus::Settled { .. } => None,
        }
    }

    pub fn eligible_at(&self) -> Option<Timestamp> {
        match &self.status {
            ViewStatus::Pending { demand, .. } => Some(demand.eligible_at),
            ViewStatus::Settled { .. } => None,
        }
    }

    /// Effective scheduling eligibility: `max(demand.eligible_at, retry_after)` when pending.
    pub fn effective_eligible_at(&self) -> Option<Timestamp> {
        match &self.status {
            ViewStatus::Pending { demand, .. } => Some(demand.effective_eligible_at()),
            ViewStatus::Settled { .. } => None,
        }
    }

    pub fn has_failure(&self) -> bool {
        matches!(
            &self.status,
            ViewStatus::Pending { demand, .. } if demand.failure.is_some()
        )
    }

    /// Record a refresh failure if this view entity is still pending.
    pub fn record_refresh_failure(
        &mut self,
        retry_after: Timestamp,
        last_error: Option<String>,
    ) -> Option<&FailureState> {
        match &mut self.status {
            ViewStatus::Pending { demand, .. } => {
                let next_failures = demand
                    .failure
                    .as_ref()
                    .map_or(1, |f| f.consecutive_failures.saturating_add(1));
                demand.failure = Some(FailureState::new(next_failures, retry_after, last_error));
                demand.failure.as_ref()
            }
            ViewStatus::Settled { .. } => None,
        }
    }

    pub fn coverage(&self) -> Option<ViewCoverage> {
        match &self.status {
            ViewStatus::Pending { coverage, .. } => *coverage,
            ViewStatus::Settled { coverage, .. } => Some(*coverage),
        }
    }

    pub fn pending_demand(&self) -> Option<&RefreshDemand> {
        match &self.status {
            ViewStatus::Pending { demand, .. } => Some(demand),
            ViewStatus::Settled { .. } => None,
        }
    }

    pub fn settled_at(&self) -> Option<WallTime> {
        match &self.status {
            ViewStatus::Pending { .. } => None,
            ViewStatus::Settled { settled_at, .. } => Some(*settled_at),
        }
    }

    /// Merge incoming refresh demand, suppressing or clamping against retained
    /// `covered_through`. Returns `true` if pending demand was installed or widened.
    pub fn apply_demand(
        &mut self,
        mut bounds: Bounds,
        metadata: Metadata,
        timing: &RefreshTiming,
        limits: &MetadataLimits,
    ) -> bool {
        if let Some(cov) = self.coverage() {
            if cov.covered_through > bounds.latest {
                return false;
            }
            bounds.earliest = bounds.earliest.max(cov.covered_through);
        }

        match &mut self.status {
            ViewStatus::Pending { demand, .. } => {
                demand.bounds = demand.bounds.merge(bounds);
                demand.eligible_at = timing.eligible_at(demand.bounds);
                demand.metadata.merge(metadata, limits);
                demand.metadata.prune_before(demand.bounds.earliest);
            }
            ViewStatus::Settled { coverage, .. } => {
                let next_coverage = Some(*coverage);
                let mut new_metadata = Metadata::new();
                new_metadata.merge(metadata, limits);
                new_metadata.prune_before(bounds.earliest);
                self.status = ViewStatus::Pending {
                    demand: RefreshDemand::new(bounds, new_metadata, timing),
                    coverage: next_coverage,
                };
            }
        }
        true
    }

    /// Record proven `covered_through`, settling `Pending` demand when
    /// `covered_through > demand.bounds.latest` or narrowing `demand.bounds.earliest`.
    pub fn apply_refresh_coverage(
        &mut self,
        covered_through: Timestamp,
        timing: &RefreshTiming,
        settled_at: WallTime,
    ) -> bool {
        let next_coverage = match self.coverage() {
            Some(existing) => ViewCoverage {
                covered_through: existing.covered_through.max(covered_through),
            },
            None => ViewCoverage { covered_through },
        };

        match &mut self.status {
            ViewStatus::Pending { demand, coverage } => {
                if next_coverage.covered_through > demand.bounds.latest {
                    self.status = ViewStatus::Settled {
                        coverage: next_coverage,
                        settled_at,
                    };
                } else {
                    demand.bounds.earliest =
                        demand.bounds.earliest.max(next_coverage.covered_through);
                    demand.eligible_at = timing.eligible_at(demand.bounds);
                    demand.failure = None;
                    demand.metadata.prune_before(demand.bounds.earliest);
                    *coverage = Some(next_coverage);
                }
                true
            }
            ViewStatus::Settled {
                coverage,
                settled_at: current_settled_at,
            } => {
                if next_coverage != *coverage {
                    *coverage = next_coverage;
                    *current_settled_at = settled_at;
                    true
                } else {
                    false
                }
            }
        }
    }
}

/// An incoming notification that an upstream entity changed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub entity: EntityRef,
    pub changed_at: Timestamp,
    pub metadata: ChangeMetadata,
}

mod pair_map {
    use super::*;

    pub fn serialize<K: Serialize, V: Serialize, S: Serializer>(
        values: &BTreeMap<K, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        values.iter().collect::<Vec<_>>().serialize(serializer)
    }

    pub fn deserialize<
        'de,
        K: Ord + Deserialize<'de>,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    >(
        deserializer: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        let pairs = Vec::<(K, V)>::deserialize(deserializer)?;
        let mut values = BTreeMap::new();
        for (key, value) in pairs {
            if values.insert(key, value).is_some() {
                return Err(D::Error::custom("duplicate impact continuation"));
            }
        }
        Ok(values)
    }
}

/// A malformed dependency path or ambiguous relationship registry.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DependencyError {
    #[error("duplicate relationship ID {0:?}")]
    DuplicateRelationship(String),
    #[error(
        "recursive relationship {relationship_id:?} must have matching types, but owner is {owner_type:?} and related is {related_type:?}"
    )]
    RecursiveTypeMismatch {
        relationship_id: String,
        owner_type: String,
        related_type: String,
    },
    #[error("duplicate dependency ID {0:?}")]
    DuplicateDependency(String),
    #[error(
        "dependency {dependency_id:?} repeats relationship {relationship_id:?}, making its position ambiguous"
    )]
    RepeatedPathRelationship {
        dependency_id: String,
        relationship_id: String,
    },
    #[error("relationship {relationship_id:?} does not belong to dependency {dependency_id:?}")]
    RelationshipNotInPath {
        dependency_id: String,
        relationship_id: String,
    },
    #[error("dependency from {input_type:?} is empty; the view root contributes implicitly")]
    EmptyPath { input_type: String },
    #[error("unknown relationship {0:?}")]
    UnknownRelationship(String),
    #[error(
        "relationship {relationship_id:?}: expected input {expected:?}, but accepts {actual:?}"
    )]
    InputMismatch {
        relationship_id: String,
        expected: String,
        actual: String,
    },
    #[error("dependency ends at {actual:?}, but view root is {expected:?}")]
    RootMismatch { expected: String, actual: String },
}

/// Validates explicitly named paths in impact order. IDs identify whole paths,
/// not nodes; overlapping paths can share relationship lookups at runtime.
///
/// ```
/// use ripple_views::model::{SourceRelationship, ViewDependencyBuilder};
///
/// let relationships = vec![
///     SourceRelationship {
///         id: "product-variants".into(),
///         owner_type: "Product".into(), related_type: "Variant".into(),
///         recursive: false,
///     },
///     SourceRelationship {
///         id: "variant-prices".into(),
///         owner_type: "Variant".into(), related_type: "Price".into(),
///         recursive: false,
///     },
/// ];
/// let dependencies = ViewDependencyBuilder::new("Product", &relationships)?
///     .depends_on("Price", "product-prices", vec!["variant-prices", "product-variants"])?
///     .build();
/// assert_eq!(dependencies[0].id.as_ref(), "product-prices");
/// assert_eq!(
///     dependencies[0].path.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
///     ["variant-prices", "product-variants"]
/// );
/// # Ok::<(), ripple_views::model::DependencyError>(())
/// ```
pub struct ViewDependencyBuilder<'a> {
    root_entity_type: Arc<str>,
    relationships: BTreeMap<&'a str, &'a SourceRelationship>,
    dependencies: Vec<ViewDependency>,
}

impl<'a> ViewDependencyBuilder<'a> {
    /// Relationship IDs must be unique and recursive relationships must connect
    /// the same source type so repetition remains type-correct.
    pub fn new(
        root_entity_type: impl Into<Arc<str>>,
        relationships: &'a [SourceRelationship],
    ) -> Result<Self, DependencyError> {
        let mut registry = BTreeMap::new();
        for relationship in relationships {
            relationship.validate_recursion()?;
            if registry
                .insert(relationship.id.as_ref(), relationship)
                .is_some()
            {
                return Err(DependencyError::DuplicateRelationship(
                    relationship.id.to_string(),
                ));
            }
        }
        Ok(Self {
            root_entity_type: root_entity_type.into(),
            relationships: registry,
            dependencies: Vec::new(),
        })
    }

    /// Each relationship accepts its related type and returns its owner type.
    /// The supplied input type and final root are checked before adding a path.
    pub fn depends_on<I, S>(
        mut self,
        input_type: impl Into<Arc<str>>,
        dependency_id: impl Into<Arc<str>>,
        path: I,
    ) -> Result<Self, DependencyError>
    where
        I: IntoIterator<Item = S>,
        S: Into<Arc<str>>,
    {
        let input_type: Arc<str> = input_type.into();
        let dependency_id: Arc<str> = dependency_id.into();
        if self
            .dependencies
            .iter()
            .any(|dependency| dependency.id == dependency_id)
        {
            return Err(DependencyError::DuplicateDependency(
                dependency_id.to_string(),
            ));
        }
        let mut current_type = input_type.clone();
        let path: Vec<Arc<str>> = path.into_iter().map(Into::into).collect();
        if path.is_empty() {
            return Err(DependencyError::EmptyPath {
                input_type: current_type.to_string(),
            });
        }
        let mut seen = BTreeSet::new();
        for id in &path {
            if !seen.insert(id) {
                return Err(DependencyError::RepeatedPathRelationship {
                    dependency_id: dependency_id.to_string(),
                    relationship_id: id.to_string(),
                });
            }
            let relationship = self
                .relationships
                .get(id.as_ref())
                .ok_or_else(|| DependencyError::UnknownRelationship(id.to_string()))?;
            if relationship.related_type != current_type {
                return Err(DependencyError::InputMismatch {
                    relationship_id: id.to_string(),
                    expected: current_type.to_string(),
                    actual: relationship.related_type.to_string(),
                });
            }
            current_type = relationship.owner_type.clone();
        }
        if current_type != self.root_entity_type {
            return Err(DependencyError::RootMismatch {
                expected: self.root_entity_type.to_string(),
                actual: current_type.to_string(),
            });
        }
        self.dependencies.push(ViewDependency {
            id: dependency_id,
            input_type,
            path,
        });
        self.dependencies
            .sort_by(|left, right| left.id.cmp(&right.id));
        Ok(self)
    }

    pub fn build(self) -> Vec<ViewDependency> {
        self.dependencies
    }
}
