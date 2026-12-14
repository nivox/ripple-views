use super::{SqliteEntityStore, run};
use crate::{
    store::{
        ConditionalWrite, LifecycleTaskStore, StoreError, StoreRevision, Versioned, WriteOutcome,
    },
    tasks::lifecycle::{
        LifecycleTaskKey, LifecycleTaskRecord, LifecycleTaskScope, LifecycleTaskState,
    },
};
use async_trait::async_trait;
use rusqlite::{TransactionBehavior, params};

const INIT_SQL: &str = "
    CREATE TABLE IF NOT EXISTS lifecycle_tasks (
        kind TEXT NOT NULL,
        project_id TEXT NOT NULL,
        view_id TEXT NOT NULL,
        instance_id TEXT NOT NULL,
        incarnation TEXT NOT NULL,
        revision BLOB NOT NULL,
        status TEXT NOT NULL,
        payload TEXT NOT NULL,
        PRIMARY KEY (kind, project_id, view_id, instance_id, incarnation)
    );
";

fn scope_columns(scope: &LifecycleTaskScope) -> (&str, &str, &str, &str) {
    match scope {
        LifecycleTaskScope::Incarnation {
            project_id,
            view_id,
            instance_id,
            incarnation,
        } => (
            project_id.as_ref(),
            view_id.as_ref(),
            instance_id.as_ref(),
            incarnation.as_ref(),
        ),
        LifecycleTaskScope::Project { project_id } => (project_id.as_ref(), "", "", ""),
    }
}

fn state_status(state: &LifecycleTaskState) -> &'static str {
    match state {
        LifecycleTaskState::Pending { .. } => "pending",
        LifecycleTaskState::Running { .. } => "running",
        LifecycleTaskState::Completed { .. } => "completed",
        LifecycleTaskState::Cancelled { .. } => "cancelled",
    }
}

/// Initializes the `lifecycle_tasks` table on an open `SqliteEntityStore`.
pub struct SqliteLifecycleStoreBuilder {
    pub(super) db: SqliteEntityStore,
}

impl SqliteLifecycleStoreBuilder {
    pub async fn build(self) -> Result<SqliteLifecycleTaskStore, StoreError> {
        run(&self.db.writer, move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::new)?;
            tx.execute_batch(INIT_SQL).map_err(StoreError::new)?;
            tx.commit().map_err(StoreError::new)
        })
        .await
        .map_err(StoreError::new)??;
        Ok(SqliteLifecycleTaskStore { db: self.db })
    }
}

/// SQLite-backed `LifecycleTaskStore`.
#[derive(Clone)]
pub struct SqliteLifecycleTaskStore {
    db: SqliteEntityStore,
}

#[async_trait]
impl LifecycleTaskStore for SqliteLifecycleTaskStore {
    async fn read(
        &self,
        key: &LifecycleTaskKey,
    ) -> Result<Option<Versioned<LifecycleTaskRecord>>, StoreError> {
        let key = key.clone();
        let raw: Option<(Vec<u8>, String)> = self
            .db
            .reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT revision, payload FROM lifecycle_tasks
                         WHERE kind = ? AND project_id = ? AND view_id = ? AND instance_id = ? AND incarnation = ?",
                    )
                    .map_err(StoreError::new)?;
                let (project_id, view_id, instance_id, incarnation) = scope_columns(&key.scope);
                let mut rows = stmt
                    .query(params![
                        key.kind.as_str(),
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                    ])
                    .map_err(StoreError::new)?;
                match rows.next().map_err(StoreError::new)? {
                    Some(row) => {
                        let revision: Vec<u8> = row.get(0).map_err(StoreError::new)?;
                        let payload: String = row.get(1).map_err(StoreError::new)?;
                        Ok(Some((revision, payload)))
                    }
                    None => Ok(None),
                }
            })
            .await
            .map_err(StoreError::new)??;

        raw.map(|(rev, payload)| {
            Ok(Versioned {
                revision: StoreRevision::new(rev),
                state: serde_json::from_str(&payload).map_err(StoreError::corrupt_record)?,
            })
        })
        .transpose()
    }

    async fn write(
        &self,
        request: &ConditionalWrite<LifecycleTaskKey, LifecycleTaskRecord>,
    ) -> Result<WriteOutcome, StoreError> {
        match request {
            ConditionalWrite::Put { expected, state } => {
                let key = state.task.key();
                let status = state_status(&state.state);
                let payload = serde_json::to_string(state).map_err(StoreError::new)?;
                let expected = expected.clone();

                run(&self.db.writer, move |conn| {
                    let (changed, revision) = match expected {
                        None => {
                            let revision = StoreRevision::initial();
                            let mut stmt = conn
                                .prepare_cached(
                                    "INSERT INTO lifecycle_tasks
                                     (kind, project_id, view_id, instance_id, incarnation, revision, status, payload)
                                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                     ON CONFLICT (kind, project_id, view_id, instance_id, incarnation) DO NOTHING",
                                )
                                .map_err(StoreError::new)?;
                            let (project_id, view_id, instance_id, incarnation) =
                                scope_columns(&key.scope);
                            let changed = stmt.execute(params![
                                key.kind.as_str(),
                                project_id,
                                view_id,
                                instance_id,
                                incarnation,
                                revision.as_bytes(),
                                status,
                                payload,
                            ])
                            .map_err(StoreError::new)?;
                            (changed, revision)
                        }
                        Some(exp) => {
                            let Some(next_rev) = exp.next() else {
                                return Ok(WriteOutcome::Conflict);
                            };
                            let mut stmt = conn
                                .prepare_cached(
                                    "UPDATE lifecycle_tasks
                                     SET revision = ?, status = ?, payload = ?
                                     WHERE kind = ? AND project_id = ? AND view_id = ? AND instance_id = ? AND incarnation = ? AND revision = ?",
                                )
                                .map_err(StoreError::new)?;
                            let (project_id, view_id, instance_id, incarnation) =
                                scope_columns(&key.scope);
                            let changed = stmt.execute(params![
                                next_rev.as_bytes(),
                                status,
                                payload,
                                key.kind.as_str(),
                                project_id,
                                view_id,
                                instance_id,
                                incarnation,
                                exp.as_bytes(),
                            ])
                            .map_err(StoreError::new)?;
                            (changed, next_rev)
                        }
                    };
                    if changed == 1 {
                        Ok(WriteOutcome::Success(revision))
                    } else {
                        Ok(WriteOutcome::Conflict)
                    }
                })
                .await
                .map_err(StoreError::new)?
            }
            ConditionalWrite::Delete { entity, expected } => {
                let key = entity.clone();
                let expected = expected.clone();
                run(&self.db.writer, move |conn| {
                    let mut stmt = conn
                        .prepare_cached(
                            "DELETE FROM lifecycle_tasks
                             WHERE kind = ? AND project_id = ? AND view_id = ? AND instance_id = ? AND incarnation = ? AND revision = ?",
                        )
                        .map_err(StoreError::new)?;
                    let Some(next_rev) = expected.next() else {
                        return Ok(WriteOutcome::Conflict);
                    };
                    let (project_id, view_id, instance_id, incarnation) =
                        scope_columns(&key.scope);
                    let changed = stmt
                        .execute(params![
                            key.kind.as_str(),
                            project_id,
                            view_id,
                            instance_id,
                            incarnation,
                            expected.as_bytes(),
                        ])
                        .map_err(StoreError::new)?;
                    if changed == 1 {
                        Ok(WriteOutcome::Success(next_rev))
                    } else {
                        Ok(WriteOutcome::Conflict)
                    }
                })
                .await
                .map_err(StoreError::new)?
            }
        }
    }

    async fn list_all(&self) -> Result<Vec<Versioned<LifecycleTaskRecord>>, StoreError> {
        let raw: Vec<(Vec<u8>, String)> = self
            .db
            .reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached("SELECT revision, payload FROM lifecycle_tasks")
                    .map_err(StoreError::new)?;
                let mut rows = stmt.query([]).map_err(StoreError::new)?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().map_err(StoreError::new)? {
                    let revision: Vec<u8> = row.get(0).map_err(StoreError::new)?;
                    let payload: String = row.get(1).map_err(StoreError::new)?;
                    out.push((revision, payload));
                }
                Ok(out)
            })
            .await
            .map_err(StoreError::new)??;

        let mut records = Vec::with_capacity(raw.len());
        for (rev, payload) in raw {
            records.push(Versioned {
                revision: StoreRevision::new(rev),
                state: serde_json::from_str(&payload).map_err(StoreError::corrupt_record)?,
            });
        }
        Ok(records)
    }
}
