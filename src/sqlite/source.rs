use super::{EntityTableSpec, SqliteEntityStore};
use crate::{
    model::{EntityRef, SourceEntityState},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, SourceEntityStore,
        StoreError, Versioned, WriteOutcome,
    },
};
use async_trait::async_trait;

static TABLE: EntityTableSpec<EntityRef, SourceEntityState> = EntityTableSpec {
    name: "source_entities",
    key_columns: ["project_id", "entity_type", "entity_id"],
    revision_column: "revision",
    payload_column: "payload",
    pending_since_column: "pending_since",
    init_sql: "
        CREATE TABLE IF NOT EXISTS source_entities (
            project_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            revision BLOB NOT NULL,
            payload TEXT NOT NULL,
            pending_since BLOB,
            PRIMARY KEY (project_id, entity_type, entity_id)
        );
        CREATE INDEX IF NOT EXISTS source_entities_by_pending_age
        ON source_entities (pending_since, project_id, entity_type, entity_id)
        WHERE pending_since IS NOT NULL;
        CREATE INDEX IF NOT EXISTS source_entities_by_project_pending_age
        ON source_entities (project_id, pending_since, entity_type, entity_id)
        WHERE pending_since IS NOT NULL;
    ",
    key_parts: |key| [&key.project_id, &key.entity_type, &key.entity_id],
    state_key: |state| &state.entity,
    pending_since: |state| {
        state
            .impacts
            .values()
            .flat_map(|impact| impact.continuations.values())
            .map(|bounds| bounds.earliest)
            .min()
    },
};

/// Initializes the source table and its pending-age indexes on an open database.
pub struct SqliteSourceStoreBuilder {
    pub(super) db: SqliteEntityStore,
}

impl SqliteSourceStoreBuilder {
    pub async fn build(self) -> Result<SqliteSourceEntityStore, StoreError> {
        self.db.initialize(&TABLE).await?;
        Ok(SqliteSourceEntityStore { db: self.db })
    }
}

/// SQLite store for source impact demand.
#[derive(Clone)]
pub struct SqliteSourceEntityStore {
    db: SqliteEntityStore,
}

#[async_trait]
impl EntityStateStore<EntityRef, SourceEntityState> for SqliteSourceEntityStore {
    async fn read(
        &self,
        key: &EntityRef,
    ) -> Result<Option<Versioned<SourceEntityState>>, StoreError> {
        self.db.read(&TABLE, key).await
    }

    async fn read_many(
        &self,
        keys: &[EntityRef],
    ) -> Result<ReadManyOutcome<EntityRef, SourceEntityState>, StoreError> {
        self.db.read_many(&TABLE, keys).await
    }

    async fn write(
        &self,
        request: &ConditionalWrite<EntityRef, SourceEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        self.db.write(&TABLE, request).await
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<EntityRef, SourceEntityState>],
    ) -> Result<BulkWriteOutcome<EntityRef>, StoreError> {
        self.db.write_many(&TABLE, requests).await
    }
}

impl SourceEntityStore for SqliteSourceEntityStore {}
