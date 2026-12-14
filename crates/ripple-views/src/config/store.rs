//! Configuration store traits, dedicated static JSON file stores, and in-memory test stores.

use crate::{
    model::{
        LogicalDuration, Project, ProjectStatus, ProjectViewConfig, SourceEntityType,
        SourceRelationship, ViewDefinition, ViewDependency, ViewInstanceState,
    },
    store::{ConditionalWrite, StoreRevision, Versioned, WriteOutcome},
};
use async_trait::async_trait;
use serde::{Deserialize, Deserializer, de};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    marker::PhantomData,
    path::Path,
    sync::{Arc, RwLock},
};

/// Broad classification of a configuration store error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigStoreErrorKind {
    /// I/O, transport, or backend failure.
    Backend,
    /// Stored configuration could not be decoded or had invalid structure.
    InvalidData,
}

/// An error reported by a configuration store.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct ConfigStoreError {
    kind: ConfigStoreErrorKind,
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl ConfigStoreError {
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::with_kind(ConfigStoreErrorKind::Backend, error)
    }

    pub fn invalid_data(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::with_kind(ConfigStoreErrorKind::InvalidData, error)
    }

    pub fn with_kind(
        kind: ConfigStoreErrorKind,
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self {
            kind,
            source: error.into(),
        }
    }

    pub fn kind(&self) -> ConfigStoreErrorKind {
        self.kind
    }
}

#[async_trait]
pub trait SourceTypeStore: Send + Sync {
    async fn list_source_types(&self) -> Result<Vec<SourceEntityType>, ConfigStoreError>;
    async fn get_source_type(&self, id: &str)
    -> Result<Option<SourceEntityType>, ConfigStoreError>;
}

#[async_trait]
pub trait RelationshipStore: Send + Sync {
    async fn list_relationships(&self) -> Result<Vec<SourceRelationship>, ConfigStoreError>;
    async fn get_relationship(
        &self,
        id: &str,
    ) -> Result<Option<SourceRelationship>, ConfigStoreError>;
}

#[async_trait]
pub trait ViewDefinitionStore: Send + Sync {
    async fn list_views(&self) -> Result<Vec<ViewDefinition>, ConfigStoreError>;
    async fn get_view(&self, id: &str) -> Result<Option<ViewDefinition>, ConfigStoreError>;
}

#[async_trait]
pub trait ProjectStore: Send + Sync {
    async fn get_project(&self, project_id: &str) -> Result<Option<Project>, ConfigStoreError>;

    async fn get_projects(
        &self,
        project_ids: &[&str],
    ) -> Result<HashMap<Arc<str>, Project>, ConfigStoreError> {
        let mut results = HashMap::new();
        let mut seen = std::collections::HashSet::with_capacity(project_ids.len());
        for &project_id in project_ids {
            if !seen.insert(project_id) {
                continue;
            }
            if let Some(project) = self.get_project(project_id).await? {
                results.insert(project.id.clone(), project);
            }
        }
        Ok(results)
    }
}

/// CAS-guarded mutable contract for control-plane project configuration storage.
#[async_trait]
pub trait MutableProjectStore: ProjectStore {
    async fn read_versioned(
        &self,
        project_id: &str,
    ) -> Result<Option<Versioned<Project>>, ConfigStoreError>;

    async fn list_projects(&self) -> Result<Vec<Versioned<Project>>, ConfigStoreError>;

    async fn write(
        &self,
        request: &ConditionalWrite<Arc<str>, Project>,
    ) -> Result<WriteOutcome, ConfigStoreError>;
}

/// Bundle of the three catalog configuration stores used by `CatalogManager`.
#[derive(Clone)]
pub struct CatalogStores {
    pub source_types: Arc<dyn SourceTypeStore>,
    pub relationships: Arc<dyn RelationshipStore>,
    pub views: Arc<dyn ViewDefinitionStore>,
}

// ---------------------------------------------------------------------------
// Dedicated static JSON file stores
// ---------------------------------------------------------------------------

mod unique_map {
    use super::*;

    pub fn deserialize<'de, V, D>(deserializer: D) -> Result<BTreeMap<Arc<str>, V>, D::Error>
    where
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        struct UniqueMapVisitor<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> de::Visitor<'de> for UniqueMapVisitor<V> {
            type Value = BTreeMap<Arc<str>, V>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object with unique keys")
            }

            fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
            where
                M: de::MapAccess<'de>,
            {
                let mut map = BTreeMap::new();
                while let Some((key, value)) = access.next_entry::<Arc<str>, V>()? {
                    if map.insert(key.clone(), value).is_some() {
                        return Err(de::Error::custom(format!("duplicate key {key:?}")));
                    }
                }
                Ok(map)
            }
        }

        deserializer.deserialize_map(UniqueMapVisitor(PhantomData))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceTypesFile {
    #[serde(with = "unique_map")]
    source_types: BTreeMap<Arc<str>, SourceTypeEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceTypeEntry {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RelationshipsFile {
    #[serde(with = "unique_map")]
    relationships: BTreeMap<Arc<str>, RelationshipEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RelationshipEntry {
    owner_type: Arc<str>,
    related_type: Arc<str>,
    #[serde(default)]
    recursive: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewsFile {
    #[serde(with = "unique_map")]
    views: BTreeMap<Arc<str>, ViewEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewEntry {
    root_entity_type: Arc<str>,
    stability_period: LogicalDuration,
    max_latency: LogicalDuration,
    #[serde(default, with = "unique_map")]
    dependencies: BTreeMap<Arc<str>, DependencyEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DependencyEntry {
    input_type: Arc<str>,
    path: Vec<Arc<str>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectsFile {
    #[serde(with = "unique_map")]
    projects: BTreeMap<Arc<str>, ProjectEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectEntry {
    #[serde(default, with = "unique_map")]
    views: BTreeMap<Arc<str>, ProjectViewEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectViewEntry {
    #[serde(default, with = "unique_map")]
    instances: BTreeMap<Arc<str>, ViewInstanceState>,
}

struct StaticCollection<T> {
    items: Vec<T>,
    by_id: HashMap<Arc<str>, usize>,
}

impl<T: Clone> StaticCollection<T> {
    fn from_items(
        items: Vec<T>,
        id_of: impl Fn(&T) -> &Arc<str>,
    ) -> Result<Self, ConfigStoreError> {
        let mut by_id = HashMap::with_capacity(items.len());
        for (idx, item) in items.iter().enumerate() {
            let id = id_of(item).clone();
            if by_id.insert(id.clone(), idx).is_some() {
                return Err(ConfigStoreError::invalid_data(format!(
                    "duplicate configuration ID {id:?}"
                )));
            }
        }
        Ok(Self { items, by_id })
    }

    fn list(&self) -> Vec<T> {
        self.items.clone()
    }

    fn get(&self, id: &str) -> Option<T> {
        self.by_id.get(id).map(|&idx| self.items[idx].clone())
    }
}

fn read_json_file(path: impl AsRef<Path>) -> Result<String, ConfigStoreError> {
    std::fs::read_to_string(path).map_err(ConfigStoreError::new)
}

/// Static JSON file-backed `SourceTypeStore` (`{ "source_types": { "<id>": {} } }`).
pub struct FileSourceTypeStore(StaticCollection<SourceEntityType>);

impl FileSourceTypeStore {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ConfigStoreError> {
        Self::from_json_str(&read_json_file(path)?)
    }

    pub fn from_json_str(json: &str) -> Result<Self, ConfigStoreError> {
        let parsed: SourceTypesFile =
            serde_json::from_str(json).map_err(ConfigStoreError::invalid_data)?;
        let items = parsed
            .source_types
            .into_keys()
            .map(|id| SourceEntityType { id })
            .collect();
        Ok(Self(StaticCollection::from_items(items, |t| &t.id)?))
    }
}

#[async_trait]
impl SourceTypeStore for FileSourceTypeStore {
    async fn list_source_types(&self) -> Result<Vec<SourceEntityType>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_source_type(
        &self,
        id: &str,
    ) -> Result<Option<SourceEntityType>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

/// Static JSON file-backed `RelationshipStore` (`{ "relationships": { "<id>": { ... } } }`).
pub struct FileRelationshipStore(StaticCollection<SourceRelationship>);

impl FileRelationshipStore {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ConfigStoreError> {
        Self::from_json_str(&read_json_file(path)?)
    }

    pub fn from_json_str(json: &str) -> Result<Self, ConfigStoreError> {
        let parsed: RelationshipsFile =
            serde_json::from_str(json).map_err(ConfigStoreError::invalid_data)?;
        let items = parsed
            .relationships
            .into_iter()
            .map(|(id, entry)| SourceRelationship {
                id,
                owner_type: entry.owner_type,
                related_type: entry.related_type,
                recursive: entry.recursive,
            })
            .collect();
        Ok(Self(StaticCollection::from_items(items, |r| &r.id)?))
    }
}

#[async_trait]
impl RelationshipStore for FileRelationshipStore {
    async fn list_relationships(&self) -> Result<Vec<SourceRelationship>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_relationship(
        &self,
        id: &str,
    ) -> Result<Option<SourceRelationship>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

/// Static JSON file-backed `ViewDefinitionStore` (`{ "views": { "<id>": { ... } } }`).
pub struct FileViewDefinitionStore(StaticCollection<ViewDefinition>);

impl FileViewDefinitionStore {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ConfigStoreError> {
        Self::from_json_str(&read_json_file(path)?)
    }

    pub fn from_json_str(json: &str) -> Result<Self, ConfigStoreError> {
        let parsed: ViewsFile =
            serde_json::from_str(json).map_err(ConfigStoreError::invalid_data)?;
        let items = parsed
            .views
            .into_iter()
            .map(|(id, entry)| {
                let dependencies = entry
                    .dependencies
                    .into_iter()
                    .map(|(dep_id, dep)| ViewDependency {
                        id: dep_id,
                        input_type: dep.input_type,
                        path: dep.path,
                    })
                    .collect();
                ViewDefinition {
                    id,
                    root_entity_type: entry.root_entity_type,
                    dependencies,
                    stability_period: entry.stability_period,
                    max_latency: entry.max_latency,
                }
            })
            .collect();
        Ok(Self(StaticCollection::from_items(items, |v| &v.id)?))
    }
}

#[async_trait]
impl ViewDefinitionStore for FileViewDefinitionStore {
    async fn list_views(&self) -> Result<Vec<ViewDefinition>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_view(&self, id: &str) -> Result<Option<ViewDefinition>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

/// Static JSON file-backed `ProjectStore` (`{ "projects": { "<id>": { "views": { ... } } } }`).
pub struct FileProjectStore(StaticCollection<Project>);

impl FileProjectStore {
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, ConfigStoreError> {
        Self::from_json_str(&read_json_file(path)?)
    }

    pub fn from_json_str(json: &str) -> Result<Self, ConfigStoreError> {
        let parsed: ProjectsFile =
            serde_json::from_str(json).map_err(ConfigStoreError::invalid_data)?;
        let items = parsed
            .projects
            .into_iter()
            .map(|(id, entry)| Project {
                id,
                status: ProjectStatus::Active,
                views: entry
                    .views
                    .into_iter()
                    .map(|(view_id, view_entry)| {
                        (
                            view_id,
                            ProjectViewConfig {
                                instances: view_entry.instances,
                            },
                        )
                    })
                    .collect(),
            })
            .collect();
        Ok(Self(StaticCollection::from_items(items, |p| &p.id)?))
    }
}

#[async_trait]
impl ProjectStore for FileProjectStore {
    async fn get_project(&self, project_id: &str) -> Result<Option<Project>, ConfigStoreError> {
        Ok(self.0.get(project_id).filter(Project::is_active))
    }
}

// ---------------------------------------------------------------------------
// In-memory mutable stores for testing ConfigChange & dynamic updates
// ---------------------------------------------------------------------------

struct InMemoryMap<T> {
    items: RwLock<BTreeMap<Arc<str>, T>>,
}

impl<T: Clone> InMemoryMap<T> {
    fn new(items: impl IntoIterator<Item = T>, id_of: impl Fn(&T) -> &Arc<str>) -> Self {
        let map = items
            .into_iter()
            .map(|item| (id_of(&item).clone(), item))
            .collect();
        Self {
            items: RwLock::new(map),
        }
    }

    fn list(&self) -> Vec<T> {
        self.items
            .read()
            .expect("in-memory config lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    fn get(&self, id: &str) -> Option<T> {
        self.items
            .read()
            .expect("in-memory config lock poisoned")
            .get(id)
            .cloned()
    }

    fn upsert(&self, id: Arc<str>, item: T) {
        self.items
            .write()
            .expect("in-memory config lock poisoned")
            .insert(id, item);
    }

    fn remove(&self, id: &str) -> Option<T> {
        self.items
            .write()
            .expect("in-memory config lock poisoned")
            .remove(id)
    }

    fn replace_all(&self, items: impl IntoIterator<Item = T>, id_of: impl Fn(&T) -> &Arc<str>) {
        let map = items
            .into_iter()
            .map(|item| (id_of(&item).clone(), item))
            .collect();
        *self.items.write().expect("in-memory config lock poisoned") = map;
    }
}

pub struct InMemorySourceTypeStore(InMemoryMap<SourceEntityType>);

impl InMemorySourceTypeStore {
    pub fn new(items: impl IntoIterator<Item = SourceEntityType>) -> Self {
        Self(InMemoryMap::new(items, |t| &t.id))
    }

    pub fn upsert(&self, item: SourceEntityType) {
        self.0.upsert(item.id.clone(), item);
    }

    pub fn remove(&self, id: &str) -> Option<SourceEntityType> {
        self.0.remove(id)
    }

    pub fn replace_all(&self, items: impl IntoIterator<Item = SourceEntityType>) {
        self.0.replace_all(items, |t| &t.id);
    }
}

#[async_trait]
impl SourceTypeStore for InMemorySourceTypeStore {
    async fn list_source_types(&self) -> Result<Vec<SourceEntityType>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_source_type(
        &self,
        id: &str,
    ) -> Result<Option<SourceEntityType>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

pub struct InMemoryRelationshipStore(InMemoryMap<SourceRelationship>);

impl InMemoryRelationshipStore {
    pub fn new(items: impl IntoIterator<Item = SourceRelationship>) -> Self {
        Self(InMemoryMap::new(items, |r| &r.id))
    }

    pub fn upsert(&self, item: SourceRelationship) {
        self.0.upsert(item.id.clone(), item);
    }

    pub fn remove(&self, id: &str) -> Option<SourceRelationship> {
        self.0.remove(id)
    }

    pub fn replace_all(&self, items: impl IntoIterator<Item = SourceRelationship>) {
        self.0.replace_all(items, |r| &r.id);
    }
}

#[async_trait]
impl RelationshipStore for InMemoryRelationshipStore {
    async fn list_relationships(&self) -> Result<Vec<SourceRelationship>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_relationship(
        &self,
        id: &str,
    ) -> Result<Option<SourceRelationship>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

pub struct InMemoryViewDefinitionStore(InMemoryMap<ViewDefinition>);

impl InMemoryViewDefinitionStore {
    pub fn new(items: impl IntoIterator<Item = ViewDefinition>) -> Self {
        Self(InMemoryMap::new(items, |v| &v.id))
    }

    pub fn upsert(&self, item: ViewDefinition) {
        self.0.upsert(item.id.clone(), item);
    }

    pub fn remove(&self, id: &str) -> Option<ViewDefinition> {
        self.0.remove(id)
    }

    pub fn replace_all(&self, items: impl IntoIterator<Item = ViewDefinition>) {
        self.0.replace_all(items, |v| &v.id);
    }
}

#[async_trait]
impl ViewDefinitionStore for InMemoryViewDefinitionStore {
    async fn list_views(&self) -> Result<Vec<ViewDefinition>, ConfigStoreError> {
        Ok(self.0.list())
    }

    async fn get_view(&self, id: &str) -> Result<Option<ViewDefinition>, ConfigStoreError> {
        Ok(self.0.get(id))
    }
}

struct InMemoryProjectState {
    items: BTreeMap<Arc<str>, Versioned<Project>>,
    last_revisions: HashMap<Arc<str>, StoreRevision>,
}

impl InMemoryProjectState {
    fn next_revision(&mut self, id: &Arc<str>) -> StoreRevision {
        let rev = match self.last_revisions.get(id) {
            Some(prev) => prev.next().unwrap_or_else(StoreRevision::initial),
            None => StoreRevision::initial(),
        };
        self.last_revisions.insert(id.clone(), rev.clone());
        rev
    }
}

pub struct InMemoryProjectStore(RwLock<InMemoryProjectState>);

impl InMemoryProjectStore {
    pub fn new(items: impl IntoIterator<Item = Project>) -> Self {
        let mut state = InMemoryProjectState {
            items: BTreeMap::new(),
            last_revisions: HashMap::new(),
        };
        for item in items {
            let rev = state.next_revision(&item.id);
            state.items.insert(
                item.id.clone(),
                Versioned {
                    state: item,
                    revision: rev,
                },
            );
        }
        Self(RwLock::new(state))
    }

    pub fn upsert(&self, item: Project) {
        let mut state = self.0.write().expect("in-memory project lock poisoned");
        let rev = state.next_revision(&item.id);
        state.items.insert(
            item.id.clone(),
            Versioned {
                state: item,
                revision: rev,
            },
        );
    }

    pub fn remove(&self, id: &str) -> Option<Project> {
        let mut state = self.0.write().expect("in-memory project lock poisoned");
        let removed = state.items.remove(id)?;
        let _ = state.next_revision(&removed.state.id);
        Some(removed.state)
    }

    pub fn replace_all(&self, items: impl IntoIterator<Item = Project>) {
        let mut state = self.0.write().expect("in-memory project lock poisoned");
        state.items.clear();
        for item in items {
            let rev = state.next_revision(&item.id);
            state.items.insert(
                item.id.clone(),
                Versioned {
                    state: item,
                    revision: rev,
                },
            );
        }
    }
}

#[async_trait]
impl ProjectStore for InMemoryProjectStore {
    async fn get_project(&self, project_id: &str) -> Result<Option<Project>, ConfigStoreError> {
        let state = self.0.read().expect("in-memory project lock poisoned");
        Ok(state
            .items
            .get(project_id)
            .map(|v| v.state.clone())
            .filter(Project::is_active))
    }
}

#[async_trait]
impl MutableProjectStore for InMemoryProjectStore {
    async fn read_versioned(
        &self,
        project_id: &str,
    ) -> Result<Option<Versioned<Project>>, ConfigStoreError> {
        let state = self.0.read().expect("in-memory project lock poisoned");
        Ok(state.items.get(project_id).cloned())
    }

    async fn list_projects(&self) -> Result<Vec<Versioned<Project>>, ConfigStoreError> {
        let state = self.0.read().expect("in-memory project lock poisoned");
        Ok(state.items.values().cloned().collect())
    }

    async fn write(
        &self,
        request: &ConditionalWrite<Arc<str>, Project>,
    ) -> Result<WriteOutcome, ConfigStoreError> {
        let mut state = self.0.write().expect("in-memory project lock poisoned");
        match request {
            ConditionalWrite::Put {
                expected,
                state: project,
            } => match expected {
                None => {
                    if state.items.contains_key(&project.id) {
                        return Ok(WriteOutcome::Conflict);
                    }
                    let rev = state.next_revision(&project.id);
                    state.items.insert(
                        project.id.clone(),
                        Versioned {
                            state: project.clone(),
                            revision: rev.clone(),
                        },
                    );
                    Ok(WriteOutcome::Success(rev))
                }
                Some(exp) => {
                    let matches = state
                        .items
                        .get(&project.id)
                        .is_some_and(|v| &v.revision == exp);
                    if !matches {
                        return Ok(WriteOutcome::Conflict);
                    }
                    let rev = state.next_revision(&project.id);
                    state.items.insert(
                        project.id.clone(),
                        Versioned {
                            state: project.clone(),
                            revision: rev.clone(),
                        },
                    );
                    Ok(WriteOutcome::Success(rev))
                }
            },
            ConditionalWrite::Delete { entity, expected } => {
                let matches = state
                    .items
                    .get(entity)
                    .is_some_and(|v| &v.revision == expected);
                if !matches {
                    return Ok(WriteOutcome::Conflict);
                }
                state.items.remove(entity);
                let rev = state.next_revision(entity);
                Ok(WriteOutcome::Success(rev))
            }
        }
    }
}
