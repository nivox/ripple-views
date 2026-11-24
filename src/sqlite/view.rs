use super::{EntityTableSpec, SqliteEntityStore};
use crate::{
    model::{ViewEntityRef, ViewEntityState},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, ReadManyOutcome, StoreError,
        Versioned, ViewEntityStore, WriteOutcome,
    },
};
use async_trait::async_trait;

static TABLE: EntityTableSpec<ViewEntityRef, ViewEntityState> = EntityTableSpec {
    name: "view_entities",
    key_columns: ["project_id", "view_id", "entity_id"],
    revision_column: "revision",
    payload_column: "payload",
    pending_since_column: "pending_since",
    init_sql: "
        CREATE TABLE IF NOT EXISTS view_entities (
            project_id TEXT NOT NULL,
            view_id TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            revision BLOB NOT NULL,
            payload TEXT NOT NULL,
            pending_since BLOB,
            PRIMARY KEY (project_id, view_id, entity_id)
        );
        CREATE INDEX IF NOT EXISTS view_entities_by_pending_age
        ON view_entities (pending_since, project_id, view_id, entity_id)
        WHERE pending_since IS NOT NULL;
        CREATE INDEX IF NOT EXISTS view_entities_by_project_pending_age
        ON view_entities (project_id, pending_since, view_id, entity_id)
        WHERE pending_since IS NOT NULL;
    ",
    key_parts: |key| [&key.project_id, &key.view_id, &key.entity_id],
    state_key: |state| &state.entity,
    pending_since: |state| state.pending_since(),
};

/// Initializes the view table and its pending-age indexes on an open database.
pub struct SqliteViewStoreBuilder {
    pub(super) db: SqliteEntityStore,
}

impl SqliteViewStoreBuilder {
    pub async fn build(self) -> Result<SqliteViewEntityStore, StoreError> {
        self.db.initialize(&TABLE).await?;
        Ok(SqliteViewEntityStore { db: self.db })
    }
}

/// SQLite store for view refresh demand.
#[derive(Clone)]
pub struct SqliteViewEntityStore {
    db: SqliteEntityStore,
}

#[async_trait]
impl EntityStateStore<ViewEntityRef, ViewEntityState> for SqliteViewEntityStore {
    async fn read(
        &self,
        key: &ViewEntityRef,
    ) -> Result<Option<Versioned<ViewEntityState>>, StoreError> {
        self.db.read(&TABLE, key).await
    }

    async fn read_many(
        &self,
        keys: &[ViewEntityRef],
    ) -> Result<ReadManyOutcome<ViewEntityRef, ViewEntityState>, StoreError> {
        self.db.read_many(&TABLE, keys).await
    }

    async fn write(
        &self,
        request: &ConditionalWrite<ViewEntityRef, ViewEntityState>,
    ) -> Result<WriteOutcome, StoreError> {
        self.db.write(&TABLE, request).await
    }

    async fn write_many(
        &self,
        requests: &[ConditionalWrite<ViewEntityRef, ViewEntityState>],
    ) -> Result<BulkWriteOutcome<ViewEntityRef>, StoreError> {
        self.db.write_many(&TABLE, requests).await
    }
}

impl ViewEntityStore for SqliteViewEntityStore {}
