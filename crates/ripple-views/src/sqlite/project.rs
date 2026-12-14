use super::{READ_CHUNK_SIZE, SqliteEntityStore, run};
use crate::{
    config::{ConfigStoreError, MutableProjectStore, ProjectStore},
    model::Project,
    store::{ConditionalWrite, StoreError, StoreErrorKind, StoreRevision, Versioned, WriteOutcome},
};
use async_trait::async_trait;
use rusqlite::{TransactionBehavior, params, params_from_iter};
use std::{collections::HashMap, sync::Arc};

const INIT_SQL: &str = "
    CREATE TABLE IF NOT EXISTS projects (
        project_id TEXT PRIMARY KEY,
        revision BLOB NOT NULL,
        payload TEXT NOT NULL
    );
";

fn map_store_err(err: StoreError) -> ConfigStoreError {
    match err.kind() {
        StoreErrorKind::CorruptRecord => ConfigStoreError::invalid_data(err),
        StoreErrorKind::Backend => ConfigStoreError::new(err),
    }
}

fn decode_project_row(
    revision: Vec<u8>,
    payload: String,
) -> Result<Versioned<Project>, StoreError> {
    Ok(Versioned {
        revision: StoreRevision::new(revision),
        state: serde_json::from_str(&payload).map_err(StoreError::corrupt_record)?,
    })
}

/// Initializes the `projects` table on an open `SqliteEntityStore`.
pub struct SqliteProjectStoreBuilder {
    pub(super) db: SqliteEntityStore,
}

impl SqliteProjectStoreBuilder {
    pub async fn build(self) -> Result<SqliteProjectStore, StoreError> {
        run(&self.db.writer, move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::new)?;
            tx.execute_batch(INIT_SQL).map_err(StoreError::new)?;
            tx.commit().map_err(StoreError::new)
        })
        .await
        .map_err(StoreError::new)??;
        Ok(SqliteProjectStore { db: self.db })
    }
}

/// SQLite-backed `ProjectStore` and `MutableProjectStore`.
#[derive(Clone)]
pub struct SqliteProjectStore {
    db: SqliteEntityStore,
}

#[async_trait]
impl ProjectStore for SqliteProjectStore {
    async fn get_project(&self, project_id: &str) -> Result<Option<Project>, ConfigStoreError> {
        Ok(self
            .read_versioned(project_id)
            .await?
            .map(|v| v.state)
            .filter(Project::is_active))
    }

    async fn get_projects(
        &self,
        project_ids: &[&str],
    ) -> Result<HashMap<Arc<str>, Project>, ConfigStoreError> {
        if project_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut unique: Vec<String> = Vec::with_capacity(project_ids.len());
        let mut seen = std::collections::HashSet::with_capacity(project_ids.len());
        for &id in project_ids {
            if seen.insert(id) {
                unique.push(id.to_owned());
            }
        }

        let raw: Vec<(Vec<u8>, String)> = self
            .db
            .reader
            .run(move |conn| {
                let mut out = Vec::with_capacity(unique.len());
                for chunk in unique.chunks(READ_CHUNK_SIZE) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let sql = format!(
                        "SELECT revision, payload FROM projects WHERE project_id IN ({placeholders})"
                    );
                    let mut stmt = conn.prepare_cached(&sql).map_err(StoreError::new)?;
                    let mut rows = stmt
                        .query(params_from_iter(chunk.iter().map(String::as_str)))
                        .map_err(StoreError::new)?;
                    while let Some(row) = rows.next().map_err(StoreError::new)? {
                        let rev: Vec<u8> = row.get(0).map_err(StoreError::new)?;
                        let payload: String = row.get(1).map_err(StoreError::new)?;
                        out.push((rev, payload));
                    }
                }
                Ok(out)
            })
            .await
            .map_err(|e| ConfigStoreError::new(StoreError::new(e)))?
            .map_err(map_store_err)?;

        let mut results = HashMap::with_capacity(raw.len());
        for (rev, payload) in raw {
            let versioned = decode_project_row(rev, payload).map_err(map_store_err)?;
            if versioned.state.is_active() {
                results.insert(versioned.state.id.clone(), versioned.state);
            }
        }
        Ok(results)
    }
}

#[async_trait]
impl MutableProjectStore for SqliteProjectStore {
    async fn read_versioned(
        &self,
        project_id: &str,
    ) -> Result<Option<Versioned<Project>>, ConfigStoreError> {
        let project_id = project_id.to_owned();
        let raw: Option<(Vec<u8>, String)> = self
            .db
            .reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached("SELECT revision, payload FROM projects WHERE project_id = ?")
                    .map_err(StoreError::new)?;
                let mut rows = stmt.query(params![project_id]).map_err(StoreError::new)?;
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
            .map_err(|e| ConfigStoreError::new(StoreError::new(e)))?
            .map_err(map_store_err)?;

        raw.map(|(rev, payload)| decode_project_row(rev, payload))
            .transpose()
            .map_err(map_store_err)
    }

    async fn list_projects(&self) -> Result<Vec<Versioned<Project>>, ConfigStoreError> {
        let raw: Vec<(Vec<u8>, String)> = self
            .db
            .reader
            .run(move |conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT revision, payload FROM projects ORDER BY project_id ASC",
                    )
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
            .map_err(|e| ConfigStoreError::new(StoreError::new(e)))?
            .map_err(map_store_err)?;

        let mut projects = Vec::with_capacity(raw.len());
        for (rev, payload) in raw {
            projects.push(decode_project_row(rev, payload).map_err(map_store_err)?);
        }
        Ok(projects)
    }

    async fn write(
        &self,
        request: &ConditionalWrite<Arc<str>, Project>,
    ) -> Result<WriteOutcome, ConfigStoreError> {
        match request {
            ConditionalWrite::Put { expected, state } => {
                let project_id = state.id.to_string();
                let payload = serde_json::to_string(state).map_err(ConfigStoreError::new)?;
                let expected = expected.clone();
                run(&self.db.writer, move |conn| {
                    let (changed, revision) = match expected {
                        None => {
                            let revision = StoreRevision::initial();
                            let mut stmt = conn
                                .prepare_cached(
                                    "INSERT INTO projects (project_id, revision, payload)
                                     VALUES (?, ?, ?)
                                     ON CONFLICT (project_id) DO NOTHING",
                                )
                                .map_err(StoreError::new)?;
                            let changed = stmt
                                .execute(params![project_id, revision.as_bytes(), payload])
                                .map_err(StoreError::new)?;
                            (changed, revision)
                        }
                        Some(exp) => {
                            let Some(next_rev) = exp.next() else {
                                return Ok(WriteOutcome::Conflict);
                            };
                            let mut stmt = conn
                                .prepare_cached(
                                    "UPDATE projects SET revision = ?, payload = ?
                                     WHERE project_id = ? AND revision = ?",
                                )
                                .map_err(StoreError::new)?;
                            let changed = stmt
                                .execute(params![
                                    next_rev.as_bytes(),
                                    payload,
                                    project_id,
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
                .map_err(|e| ConfigStoreError::new(StoreError::new(e)))?
                .map_err(map_store_err)
            }
            ConditionalWrite::Delete { entity, expected } => {
                let project_id = entity.to_string();
                let expected = expected.clone();
                run(&self.db.writer, move |conn| {
                    let Some(next_rev) = expected.next() else {
                        return Ok(WriteOutcome::Conflict);
                    };
                    let mut stmt = conn
                        .prepare_cached(
                            "DELETE FROM projects WHERE project_id = ? AND revision = ?",
                        )
                        .map_err(StoreError::new)?;
                    let changed = stmt
                        .execute(params![project_id, expected.as_bytes()])
                        .map_err(StoreError::new)?;
                    if changed == 1 {
                        Ok(WriteOutcome::Success(next_rev))
                    } else {
                        Ok(WriteOutcome::Conflict)
                    }
                })
                .await
                .map_err(|e| ConfigStoreError::new(StoreError::new(e)))?
                .map_err(map_store_err)
            }
        }
    }
}
