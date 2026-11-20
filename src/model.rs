use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Logical source time, expressed in a consistent caller-selected unit.
pub type Timestamp = u64;

/// Metadata supplied with a source change.
/// It represents additional information, opaque to the engine, that can be
/// used by workers to aid in executing their job.
/// Missing metadata should NEVER result in the inability for a worker
/// to execute a task, but it can be exploited to make the process more
/// efficient.
pub type Metadata = BTreeMap<String, serde_json::Value>;

/// Identifies an upstream entity by the composite key
/// `(project_id, entity_type, entity_id)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EntityRef {
    pub project_id: String,
    pub entity_type: String,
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

/// Source dependency from an owner to related entities. Impact resolution runs
/// from a changed related entity to affected owners.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRelationship {
    /// Identifies the resolver behavior; a behavior change requires a new ID.
    pub id: String,
    pub owner_type: String,
    pub related_type: String,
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
                relationship_id: self.id.clone(),
                owner_type: self.owner_type.clone(),
                related_type: self.related_type.clone(),
            });
        }
        Ok(())
    }
}

/// One explicitly named contribution path, declared in impact order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewDependency {
    /// Configuration-defined identity of this entire path, unique within a view.
    pub id: String,
    pub input_type: String,
    /// Relationship IDs from the contributing input toward the view root.
    /// Each relationship may appear at most once so its position is unambiguous.
    pub path: Vec<String>,
}

/// Static view definition shared by projects. The root contributes implicitly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewDefinition {
    /// Identifies the view and its materializer behavior.
    pub id: String,
    /// One output per root source entity, using that source entity's ID.
    pub root_entity_type: String,
    pub dependencies: Vec<ViewDependency>,
    pub stability_period: Timestamp,
    pub max_latency: Timestamp,
}

impl ViewDefinition {
    /// Look up a continuation's named path in this static view definition.
    pub fn dependency(&self, id: &str) -> Option<&ViewDependency> {
        self.dependencies
            .iter()
            .find(|dependency| dependency.id == id)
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
            .position(|id| id == relationship_id)
            .ok_or_else(|| DependencyError::RelationshipNotInPath {
                dependency_id: self.id.clone(),
                relationship_id: relationship_id.into(),
            })?;
        Ok(match self.path.get(index + 1) {
            Some(next) => ImpactProgress::Resolve {
                relationship_id: next,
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
            repeat_relationship: relationship.recursive.then_some(relationship.id.as_str()),
            next: self.advance(&relationship.id)?,
        })
    }
}

/// Project scope and the views relevant to incoming changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    pub id: String,
    /// IDs of globally defined views enabled for this project.
    pub views: BTreeSet<String>,
}

/// Static relationships and views, plus project selections of those views.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configuration {
    pub relationships: Vec<SourceRelationship>,
    pub views: Vec<ViewDefinition>,
    pub projects: Vec<Project>,
}

/// Reference to a whole configured dependency path. Together with the enclosing
/// relationship ID, identifies the current traversal position without copying a path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ImpactContinuation {
    pub view_id: String,
    /// `ViewDependency.id` within this view. It remains unchanged across hops.
    pub view_dependency_id: String,
}

/// Pending shared lookup, keyed by relationship ID in `SourceEntityState`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImpactDemand {
    /// Original bounds per continuation. Remove completed continuations, then
    /// remove the lookup entry when no continuations remain.
    /// Encoded as pairs so structured keys also round-trip through JSON.
    #[serde(with = "continuation_bounds")]
    pub continuations: BTreeMap<ImpactContinuation, Bounds>,
}

/// Pending direct view demand, keyed by view ID within the project.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshDemand {
    /// Pending source times; remove the entry once refresh proves coverage.
    pub bounds: Bounds,
}

/// Durable source coordination state, containing demand rather than source data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceEntityState {
    pub entity: EntityRef,
    /// Identifies this instantiation of the coordination record. Stays unchanged
    /// during updates; deletion and recreation require a fresh, non-repeating value.
    /// Runtime checks compare a result's captured generation with this value to
    /// reject results from a previous instantiation.
    /// Separate from storage-managed `revision_seq` used for optimistic locking.
    pub generation: String,
    pub metadata: Metadata,
    /// Pending impact demand keyed by `SourceRelationship.id`.
    pub impacts: BTreeMap<String, ImpactDemand>,
}

impl SourceEntityState {
    /// Every demand entry represents pending work; completed entries are removed.
    pub fn has_pending(&self) -> bool {
        !self.impacts.is_empty()
    }
}

/// Composite identity of a materialized record, separate from source identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ViewEntityRef {
    pub project_id: String,
    pub view_id: String,
    pub entity_id: String,
}

/// Pending refresh for one view entity. Remove the record when fully covered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewEntityState {
    pub entity: ViewEntityRef,
    /// Runtime record generation, with the same semantics as source generations.
    /// Storage-managed `revision_seq` remains outside the domain model.
    pub generation: String,
    pub metadata: Metadata,
    pub refresh: RefreshDemand,
}

/// An incoming notification that an upstream entity changed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub entity: EntityRef,
    pub changed_at: Timestamp,
    pub metadata: Metadata,
}

mod continuation_bounds {
    use super::*;
    use serde::{Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(
        values: &BTreeMap<ImpactContinuation, Bounds>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        values.iter().collect::<Vec<_>>().serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<ImpactContinuation, Bounds>, D::Error> {
        let pairs = Vec::<(ImpactContinuation, Bounds)>::deserialize(deserializer)?;
        let mut values = BTreeMap::new();
        for (continuation, bounds) in pairs {
            if values.insert(continuation, bounds).is_some() {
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
/// assert_eq!(dependencies[0].id, "product-prices");
/// assert_eq!(dependencies[0].path, ["variant-prices", "product-variants"]);
/// # Ok::<(), ripple_views::model::DependencyError>(())
/// ```
pub struct ViewDependencyBuilder<'a> {
    root_entity_type: String,
    relationships: BTreeMap<&'a str, &'a SourceRelationship>,
    dependencies: Vec<ViewDependency>,
}

impl<'a> ViewDependencyBuilder<'a> {
    /// Relationship IDs must be unique and recursive relationships must connect
    /// the same source type so repetition remains type-correct.
    pub fn new(
        root_entity_type: impl Into<String>,
        relationships: &'a [SourceRelationship],
    ) -> Result<Self, DependencyError> {
        let mut registry = BTreeMap::new();
        for relationship in relationships {
            relationship.validate_recursion()?;
            if registry
                .insert(relationship.id.as_str(), relationship)
                .is_some()
            {
                return Err(DependencyError::DuplicateRelationship(
                    relationship.id.clone(),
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
        input_type: impl Into<String>,
        dependency_id: impl Into<String>,
        path: I,
    ) -> Result<Self, DependencyError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let input_type = input_type.into();
        let dependency_id = dependency_id.into();
        if self
            .dependencies
            .iter()
            .any(|dependency| dependency.id == dependency_id)
        {
            return Err(DependencyError::DuplicateDependency(dependency_id));
        }
        let mut current_type = input_type.clone();
        let path: Vec<String> = path.into_iter().map(Into::into).collect();
        if path.is_empty() {
            return Err(DependencyError::EmptyPath {
                input_type: current_type,
            });
        }
        let mut seen = BTreeSet::new();
        for id in &path {
            if !seen.insert(id) {
                return Err(DependencyError::RepeatedPathRelationship {
                    dependency_id,
                    relationship_id: id.clone(),
                });
            }
            let relationship = self
                .relationships
                .get(id.as_str())
                .ok_or_else(|| DependencyError::UnknownRelationship(id.clone()))?;
            if relationship.related_type != current_type {
                return Err(DependencyError::InputMismatch {
                    relationship_id: id.clone(),
                    expected: current_type,
                    actual: relationship.related_type.clone(),
                });
            }
            current_type = relationship.owner_type.clone();
        }
        if current_type != self.root_entity_type {
            return Err(DependencyError::RootMismatch {
                expected: self.root_entity_type.clone(),
                actual: current_type,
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
