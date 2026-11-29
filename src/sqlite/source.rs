use super::{EntityTableSpec, SqliteEntityStore, collect_pending_rows};
use crate::{
    model::{EntityRef, SourceEntityState, WallTime},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        SourceEntityStore, StoreError, StoreRevision, Versioned, WriteOutcome,
    },
};
use async_trait::async_trait;
use std::sync::{Arc, OnceLock};

static TABLE: EntityTableSpec<EntityRef, SourceEntityState, 3> = EntityTableSpec {
    name: "source_entities",
    key_columns: ["project_id", "entity_type", "entity_id"],
    revision_column: "revision",
    payload_column: "payload",
    pending_since_column: "pending_since",
    eligible_at_column: "eligible_at",
    failed_column: "failed",
    settled_at_column: "settled_at",
    init_sql: "
        CREATE TABLE IF NOT EXISTS source_entities (
            project_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            revision BLOB NOT NULL,
            payload TEXT NOT NULL,
            pending_since INTEGER,
            eligible_at INTEGER,
            failed INTEGER NOT NULL DEFAULT 0,
            settled_at INTEGER,
            PRIMARY KEY (project_id, entity_type, entity_id)
        );
        CREATE INDEX IF NOT EXISTS source_entities_by_eligibility
        ON source_entities (eligible_at, pending_since, project_id, entity_type, entity_id)
        WHERE eligible_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS source_entities_by_project_eligibility
        ON source_entities (project_id, eligible_at, pending_since, entity_type, entity_id)
        WHERE eligible_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS source_entities_by_failed
        ON source_entities (project_id, eligible_at)
        WHERE failed = 1;
        CREATE INDEX IF NOT EXISTS source_entities_by_settled_at
        ON source_entities (settled_at)
        WHERE settled_at IS NOT NULL;
    ",
    key_parts: |key| [&key.project_id, &key.entity_type, &key.entity_id],
    decode_key: |row| {
        let project_id: String = row.get(0)?;
        let entity_type: String = row.get(1)?;
        let entity_id: String = row.get(2)?;
        Ok(EntityRef {
            project_id: Arc::from(project_id),
            entity_type: Arc::from(entity_type),
            entity_id,
        })
    },
    state_key: |state| &state.entity,
    pending_since: |state| state.pending_since(),
    eligible_at: |state| state.eligible_at(),
    has_failure: |state| state.has_failure(),
    settled_at: |state| state.settled_at,
    sql: OnceLock::new(),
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

impl SqliteSourceEntityStore {
    /// Scan failed source entities (`failed = 1`) using the partial failure index.
    pub async fn scan_failed(
        &self,
        project_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<EntityRef>>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let project_id = project_id.map(ToOwned::to_owned);
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.db
            .reader
            .run(move |conn| {
                let mut results = Vec::new();
                match project_id {
                    Some(pid) => {
                        let mut stmt = conn
                            .prepare_cached(
                                "SELECT project_id, entity_type, entity_id, eligible_at, pending_since
                                 FROM source_entities
                                 WHERE failed = 1 AND project_id = ?
                                 ORDER BY eligible_at ASC
                                 LIMIT ?",
                            )
                            .map_err(StoreError::new)?;
                        let mut rows = stmt
                            .query(rusqlite::params![pid, limit_i64])
                            .map_err(StoreError::new)?;
                        collect_pending_rows(&TABLE, &mut rows, &mut results)?;
                    }
                    None => {
                        let mut stmt = conn
                            .prepare_cached(
                                "SELECT project_id, entity_type, entity_id, eligible_at, pending_since
                                 FROM source_entities
                                 WHERE failed = 1
                                 ORDER BY project_id ASC, eligible_at ASC
                                 LIMIT ?",
                            )
                            .map_err(StoreError::new)?;
                        let mut rows = stmt
                            .query(rusqlite::params![limit_i64])
                            .map_err(StoreError::new)?;
                        collect_pending_rows(&TABLE, &mut rows, &mut results)?;
                    }
                }
                Ok(results)
            })
            .await
            .map_err(StoreError::new)?
    }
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

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(EntityRef, StoreRevision)>, StoreError> {
        self.db.scan_settled(&TABLE, cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<EntityRef>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<EntityRef>>, StoreError> {
        self.db.scan_pending(&TABLE, after, limit).await
    }
}

impl SourceEntityStore for SqliteSourceEntityStore {}
