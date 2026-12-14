//! Configuration stores, compiled catalog routing tables, and dynamic refresh management.

pub mod compiled;
pub mod manager;
pub mod store;

pub use compiled::{
    ActiveViewIncarnation, CatalogDirectView, CompiledCatalog, CompiledExpansion, CompiledProgress,
    CompiledView, ConfigError, DirectViewRoute, InitialImpactRoute, ProjectViewError,
    ResolvedProject,
};
pub use manager::{CatalogChanged, CatalogManager, CompiledCatalogHandle};
pub use store::{
    CatalogStores, ConfigStoreError, ConfigStoreErrorKind, FileProjectStore, FileRelationshipStore,
    FileSourceTypeStore, FileViewDefinitionStore, InMemoryProjectStore, InMemoryRelationshipStore,
    InMemorySourceTypeStore, InMemoryViewDefinitionStore, MutableProjectStore, ProjectStore,
    RelationshipStore, SourceTypeStore, ViewDefinitionStore,
};
