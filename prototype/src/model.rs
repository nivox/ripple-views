use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Logical source time. Callers choose one consistent unit (examples use ticks).
pub type Timestamp = u64;
/// Additive routing evidence; values are never removed during a record lifetime.
pub type Metadata = BTreeMap<String, BTreeSet<String>>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EntityRef {
    pub project_id: String,
    pub incarnation_id: String,
    pub source_system: String,
    pub entity_type: String,
    pub entity_id: String,
}

impl EntityRef {
    pub fn key(&self) -> String {
        serde_json::to_string(self).expect("entity strings are serializable")
    }
}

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
    pub fn merge(self, other: Self) -> Self {
        Self {
            earliest: self.earliest.min(other.earliest),
            latest: self.latest.max(other.latest),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    pub id: String,
    pub contract: String,
    pub source_type: String,
    pub target_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewDefinition {
    pub id: String,
    pub version: u64,
    pub contract: String,
    pub entity_type: String,
    pub stability_period: Timestamp,
    pub max_latency: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    pub view: ViewDefinition,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    pub id: String,
    pub incarnation_id: String,
    pub subscriptions: Vec<Subscription>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configuration {
    pub rules: Vec<Rule>,
    pub projects: Vec<Project>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Version {
    pub lifetime: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImpactDemand {
    pub revision: u64,
    pub bounds: Option<Bounds>,
    pub subscriptions: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshDemand {
    pub bounds: Option<Bounds>,
    pub covered_through: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityState {
    pub entity: EntityRef,
    pub version: Version,
    pub metadata: Metadata,
    pub impacts: BTreeMap<String, ImpactDemand>,
    pub refreshes: BTreeMap<String, RefreshDemand>,
}

impl EntityState {
    pub fn has_pending(&self) -> bool {
        self.impacts.values().any(|d| d.bounds.is_some())
            || self.refreshes.values().any(|d| d.bounds.is_some())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub entity: EntityRef,
    pub changed_at: Timestamp,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkKind {
    Resolve {
        rule: Rule,
        revision: u64,
        subscriptions: BTreeSet<String>,
    },
    Refresh {
        subscription: Subscription,
    },
}

impl WorkKind {
    /// Execution ownership is per rule/subscription slot; a newer resolver
    /// revision still shares the slot held by its frozen predecessor.
    pub(crate) fn same_slot(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Resolve { rule: left, .. }, Self::Resolve { rule: right, .. }) => {
                left.id == right.id
            }
            (
                Self::Refresh { subscription: left },
                Self::Refresh {
                    subscription: right,
                },
            ) => left.id == right.id,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub entity: EntityRef,
    pub record_lifetime: String,
    pub bounds: Bounds,
    pub metadata: Metadata,
    pub kind: WorkKind,
    pub created_at: Timestamp,
    pub eligible_at: Timestamp,
}

/// Worker ownership over compatible frozen inputs. Each input keeps its
/// own stable identity, original bounds, metadata, and completion responsibility.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskBatch {
    pub id: String,
    pub inputs: Vec<Task>,
}

/// Durability of execution state; entity demand and proven coverage are durable
/// independently of this choice.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionMode {
    /// Rediscover pending demand after process loss, with new task identities.
    #[default]
    Ephemeral,
    /// Recover frozen inputs, acknowledged continuations and final outcomes.
    Checkpointed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Resolved,
    Refreshed { covered_through: Timestamp },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
// Entries are serialized and retained as whole records. Keeping the public
// snapshot inline avoids indirection in this intentionally small prototype API.
#[allow(clippy::large_enum_variant)]
pub enum JournalEvent {
    Initialized {
        storage_id: String,
        configuration: Configuration,
    },
    TaskCreated(Task),
    TaskBatchCreated(TaskBatch),
    /// All targets preceding this continuation have durably committed.
    InputProgress {
        task_id: String,
        continuation: String,
    },
    InputCompleted {
        task_id: String,
        outcome: Outcome,
    },
    Reconciled {
        task_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub id: String,
    pub event: JournalEvent,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub entity: EntityRef,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolutionPage {
    pub targets: Vec<Target>,
    /// None marks exhaustion. A nonfinal page must advance its opaque cursor.
    pub continuation: Option<String>,
}
