use super::{EntityTableSpec, SqliteEntityStore};
use crate::{
    model::{ViewEntityRef, ViewEntityState, WallTime},
    store::{
        BulkWriteOutcome, ConditionalWrite, EntityStateStore, PendingEntry, ReadManyOutcome,
        StoreError, StoreRevision, Versioned, ViewEntityStore, WriteOutcome,
    },
};
use async_trait::async_trait;
use std::sync::{Arc, OnceLock};

static TABLE: EntityTableSpec<ViewEntityRef, ViewEntityState, 5> = EntityTableSpec {
    name: "view_entities",
    key_columns: [
        "project_id",
        "view_id",
        "instance_id",
        "incarnation",
        "entity_id",
    ],
    revision_column: "revision",
    payload_column: "payload",
    pending_since_column: "pending_since",
    eligible_at_column: "eligible_at",
    failed_column: "failed",
    settled_at_column: "settled_at",
    init_sql: "
        CREATE TABLE IF NOT EXISTS view_entities (
            project_id TEXT NOT NULL,
            view_id TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            incarnation TEXT NOT NULL,
            entity_id TEXT NOT NULL,
            revision BLOB NOT NULL,
            payload TEXT NOT NULL,
            pending_since INTEGER,
            eligible_at INTEGER,
            failed INTEGER NOT NULL DEFAULT 0,
            settled_at INTEGER,
            PRIMARY KEY (project_id, view_id, instance_id, incarnation, entity_id)
        );
        CREATE INDEX IF NOT EXISTS view_entities_by_eligibility
        ON view_entities (eligible_at, pending_since, project_id, view_id, instance_id, incarnation, entity_id)
        WHERE eligible_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS view_entities_by_project_eligibility
        ON view_entities (project_id, eligible_at, pending_since, view_id, instance_id, incarnation, entity_id)
        WHERE eligible_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS view_entities_by_failed
        ON view_entities (project_id, view_id, eligible_at)
        WHERE failed = 1;
        CREATE INDEX IF NOT EXISTS view_entities_by_settled_at
        ON view_entities (settled_at)
        WHERE settled_at IS NOT NULL;
    ",
    key_parts: |key| {
        [
            &key.project_id,
            &key.view_id,
            &key.instance_id,
            &key.incarnation,
            &key.entity_id,
        ]
    },
    decode_key: |row| {
        let project_id: String = row.get(0)?;
        let view_id: String = row.get(1)?;
        let instance_id: String = row.get(2)?;
        let incarnation: String = row.get(3)?;
        let entity_id: String = row.get(4)?;
        Ok(ViewEntityRef {
            project_id: Arc::from(project_id),
            view_id: Arc::from(view_id),
            instance_id: Arc::from(instance_id),
            incarnation: Arc::from(incarnation),
            entity_id,
        })
    },
    state_key: |state| &state.entity,
    pending_since: |state| state.pending_since(),
    eligible_at: |state| state.effective_eligible_at(),
    has_failure: |state| state.has_failure(),
    settled_at: |state| state.settled_at(),
    sql: OnceLock::new(),
};

/// Initializes the view table and its eligibility indexes on an open database.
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

impl SqliteViewEntityStore {
    /// Scan failed view entities (`failed = 1`) using the partial failure index.
    pub async fn scan_failed(
        &self,
        project_id: Option<&str>,
        view_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        self.db
            .scan_failed(
                &TABLE,
                &[("project_id", project_id), ("view_id", view_id)],
                limit,
            )
            .await
    }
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

    async fn scan_settled(
        &self,
        cutoff: WallTime,
        limit: usize,
    ) -> Result<Vec<(ViewEntityRef, StoreRevision)>, StoreError> {
        self.db.scan_settled(&TABLE, cutoff, limit).await
    }

    async fn scan_pending(
        &self,
        after: Option<&PendingEntry<ViewEntityRef>>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        self.db.scan_pending(&TABLE, after, limit).await
    }
}

#[async_trait]
impl ViewEntityStore for SqliteViewEntityStore {
    async fn delete_incarnation_batch(
        &self,
        project_id: &str,
        view_id: &str,
        instance_id: &str,
        incarnation: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        self.db
            .delete_prefix_batch(
                TABLE.name,
                &[
                    ("project_id", project_id),
                    ("view_id", view_id),
                    ("instance_id", instance_id),
                    ("incarnation", incarnation),
                ],
                limit,
            )
            .await
    }

    async fn delete_project_batch(
        &self,
        project_id: &str,
        limit: usize,
    ) -> Result<usize, StoreError> {
        self.db
            .delete_prefix_batch(TABLE.name, &[("project_id", project_id)], limit)
            .await
    }

    async fn scan_failed(
        &self,
        project_id: Option<&str>,
        view_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<PendingEntry<ViewEntityRef>>, StoreError> {
        SqliteViewEntityStore::scan_failed(self, project_id, view_id, limit).await
    }
}
