use ripple_views::{
    CasOutcome, CasWrite, CoordinationStore, Error, MAX_CAS_BATCH_BYTES, MAX_CAS_BATCH_ITEMS,
    model::*,
    storage::{SqliteStore, SqliteWriteMetrics},
};
use std::collections::BTreeMap;

fn configuration() -> Configuration {
    Configuration {
        rules: vec![],
        projects: vec![],
    }
}

fn state(id: &str) -> EntityState {
    EntityState {
        entity: EntityRef {
            project_id: "shop".into(),
            incarnation_id: "i1".into(),
            source_system: "source".into(),
            entity_type: "Product".into(),
            entity_id: id.into(),
        },
        version: Version {
            lifetime: format!("lifetime-{id}"),
            sequence: 1,
        },
        metadata: BTreeMap::new(),
        impacts: BTreeMap::new(),
        refreshes: BTreeMap::new(),
    }
}

#[tokio::test]
async fn concurrent_cas_has_one_winner() {
    let store = SqliteStore::memory().await.unwrap();
    store.initialize(&configuration()).await.unwrap();
    let original = state("a");
    assert!(store.compare_and_set(None, &original).await.unwrap());
    assert!(!store.compare_and_set(None, &original).await.unwrap());
    let mut updated = original.clone();
    updated.version.sequence = 2;
    let (left, right) = tokio::join!(
        store.compare_and_set(Some(&original.version), &updated),
        store.compare_and_set(Some(&original.version), &updated),
    );
    assert_ne!(left.unwrap(), right.unwrap());
    assert_eq!(store.get(&original.entity).await.unwrap(), Some(updated));
}

#[tokio::test]
async fn rejects_invalid_version_transitions_and_stale_lifetimes() {
    let store = SqliteStore::memory().await.unwrap();
    let original = state("a");
    let mut invalid = original.clone();
    invalid.version.sequence = 2;
    assert!(store.compare_and_set(None, &invalid).await.is_err());
    assert!(store.compare_and_set(None, &original).await.unwrap());
    invalid.version.lifetime = "different".into();
    assert!(
        store
            .compare_and_set(Some(&original.version), &invalid)
            .await
            .is_err()
    );
    assert!(
        store
            .delete(&original.entity, &original.version)
            .await
            .unwrap()
    );
    let mut replacement = original.clone();
    replacement.version.lifetime = "new-lifetime".into();
    assert!(store.compare_and_set(None, &replacement).await.unwrap());
    assert!(
        !store
            .delete(&original.entity, &original.version)
            .await
            .unwrap()
    );
    let mut late = original.clone();
    late.version.sequence = 2;
    assert!(
        !store
            .compare_and_set(Some(&original.version), &late)
            .await
            .unwrap()
    );
    assert_eq!(
        store.get(&replacement.entity).await.unwrap(),
        Some(replacement)
    );
}

#[tokio::test]
async fn bounded_keyset_scan_is_complete_and_preserves_namespaces() {
    let store = SqliteStore::memory().await.unwrap();
    let mut records = vec![state("z"), state("a"), state("escape\"\\\n"), state("é")];
    let mut other_project = state("a");
    other_project.entity.project_id = "other-shop".into();
    records.push(other_project);
    for record in &records {
        assert!(store.compare_and_set(None, record).await.unwrap());
    }
    records.sort_by_key(|record| record.entity.key());
    let mut actual = Vec::new();
    let mut cursor = None;
    loop {
        let page = store.scan(cursor.as_deref(), 2).await.unwrap();
        assert!(page.len() <= 2);
        if page.is_empty() {
            break;
        }
        cursor = page.last().map(|record| record.entity.key());
        actual.extend(page);
    }
    assert_eq!(actual, records);
    assert!(store.scan(None, 0).await.unwrap().is_empty());
}

#[tokio::test]
async fn file_reopen_retains_configuration_identity_and_records() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let original = state("a");
    let identity;
    {
        let store = SqliteStore::open(&path).await.unwrap();
        identity = store.initialize(&configuration()).await.unwrap();
        assert_eq!(store.initialize(&configuration()).await.unwrap(), identity);
        assert!(store.compare_and_set(None, &original).await.unwrap());
    }
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(store.initialize(&configuration()).await.unwrap(), identity);
    assert_eq!(store.get(&original.entity).await.unwrap(), Some(original));
    let mut changed = configuration();
    changed.rules.push(Rule {
        id: "r".into(),
        contract: "v1".into(),
        source_type: "Price".into(),
        target_type: "Product".into(),
    });
    assert!(store.initialize(&changed).await.is_err());
    let connection = rusqlite::Connection::open(path).unwrap();
    let mode: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
}

#[tokio::test]
async fn separate_connections_contend_atomically() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let left = SqliteStore::open(&path).await.unwrap();
    let right = SqliteStore::open(&path).await.unwrap();
    let configuration = configuration();
    let (left_identity, right_identity) = tokio::join!(
        left.initialize(&configuration),
        right.initialize(&configuration)
    );
    assert_eq!(left_identity.unwrap(), right_identity.unwrap());
    let record = state("a");
    let (left_created, right_created) = tokio::join!(
        left.compare_and_set(None, &record),
        right.compare_and_set(None, &record)
    );
    assert_ne!(left_created.unwrap(), right_created.unwrap());
}

#[tokio::test]
async fn concurrent_configuration_initialization_never_overwrites_the_winner() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let left = SqliteStore::open(&path).await.unwrap();
    let right = SqliteStore::open(&path).await.unwrap();
    let left_configuration = configuration();
    let mut right_configuration = configuration();
    right_configuration.rules.push(Rule {
        id: "r".into(),
        contract: "v1".into(),
        source_type: "Price".into(),
        target_type: "Product".into(),
    });
    let (left_result, right_result) = tokio::join!(
        left.initialize(&left_configuration),
        right.initialize(&right_configuration)
    );
    assert_ne!(left_result.is_ok(), right_result.is_ok());
    let (winner, configuration) = if let Ok(identity) = left_result {
        (identity, left_configuration)
    } else {
        (right_result.unwrap(), right_configuration)
    };
    assert_eq!(left.initialize(&configuration).await.unwrap(), winner);
    assert_eq!(right.initialize(&configuration).await.unwrap(), winner);
}

fn impact(record: &mut EntityState, id: &str, changed_at: u64) {
    record.impacts.insert(
        id.into(),
        ImpactDemand {
            revision: 1,
            bounds: Some(Bounds::at(changed_at)),
            subscriptions: ["s1".into()].into(),
        },
    );
}

fn refresh(record: &mut EntityState, id: &str, changed_at: u64) {
    record.refreshes.insert(
        id.into(),
        RefreshDemand {
            bounds: Some(Bounds::at(changed_at)),
            covered_through: None,
        },
    );
}

async fn all_pending(store: &SqliteStore, page_size: usize) -> Vec<EntityState> {
    let mut result = Vec::new();
    let mut after = None;
    loop {
        let page = store
            .scan_pending(after.as_deref(), page_size)
            .await
            .unwrap();
        assert!(page.len() <= page_size);
        if page.is_empty() {
            return result;
        }
        after = page.last().map(|record| record.entity.key());
        result.extend(page);
    }
}

#[tokio::test]
async fn pending_scan_skips_sparse_settled_history_and_pages_all_work_kinds() {
    let store = SqliteStore::memory().await.unwrap();
    let mut expected = Vec::new();
    for i in 0..2048 {
        let mut record = state(&format!("{i:04}"));
        match i {
            7 => impact(&mut record, "rule-1", 10),
            1023 => refresh(&mut record, "s1", 20),
            2047 => {
                impact(&mut record, "rule-1", 30);
                refresh(&mut record, "s1", 30);
            }
            _ => {
                record.refreshes.insert(
                    "s1".into(),
                    RefreshDemand {
                        bounds: None,
                        covered_through: Some(40),
                    },
                );
            }
        }
        assert!(store.compare_and_set(None, &record).await.unwrap());
        if record.has_pending() {
            expected.push(record);
        }
    }
    assert_eq!(all_pending(&store, 1).await, expected);
    assert_eq!(all_pending(&store, 2).await, expected);
    assert!(store.scan_pending(None, 0).await.unwrap().is_empty());
    assert_eq!(store.scan(None, 4096).await.unwrap().len(), 2048);
}

#[tokio::test]
async fn pending_projection_tracks_each_obligation_and_reopens_on_delayed_duplicates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let mut record = state("a");
    impact(&mut record, "rule-1", 10);
    impact(&mut record, "rule-2", 10);
    refresh(&mut record, "s1", 10);
    assert!(store.compare_and_set(None, &record).await.unwrap());
    assert_eq!(all_pending(&store, 1).await, vec![record.clone()]);

    for rule in ["rule-1", "rule-2"] {
        let previous = record.version.clone();
        record.impacts.get_mut(rule).unwrap().bounds = None;
        record.version.sequence += 1;
        assert!(
            store
                .compare_and_set(Some(&previous), &record)
                .await
                .unwrap()
        );
        assert_eq!(all_pending(&store, 1).await, vec![record.clone()]);
    }
    let previous = record.version.clone();
    record.refreshes.get_mut("s1").unwrap().bounds = None;
    record.refreshes.get_mut("s1").unwrap().covered_through = Some(20);
    record.version.sequence += 1;
    assert!(
        store
            .compare_and_set(Some(&previous), &record)
            .await
            .unwrap()
    );
    assert!(all_pending(&store, 1).await.is_empty());
    assert_eq!(
        store.get(&record.entity).await.unwrap(),
        Some(record.clone())
    );

    // A delayed duplicate may reopen propagation despite retained view coverage.
    let previous = record.version.clone();
    let demand = record.impacts.get_mut("rule-1").unwrap();
    demand.bounds = Some(Bounds::at(10));
    demand.revision += 1;
    record.version.sequence += 1;
    assert!(
        store
            .compare_and_set(Some(&previous), &record)
            .await
            .unwrap()
    );
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(all_pending(&store, 1).await, vec![record.clone()]);
    assert!(store.delete(&record.entity, &record.version).await.unwrap());
    assert!(all_pending(&store, 1).await.is_empty());
    assert!(store.get(&record.entity).await.unwrap().is_none());
}

#[tokio::test]
async fn unsuccessful_cas_cannot_corrupt_pending_projection_in_either_direction() {
    let store = SqliteStore::memory().await.unwrap();
    let settled = state("a");
    assert!(store.compare_and_set(None, &settled).await.unwrap());
    let mut pending = settled.clone();
    impact(&mut pending, "rule-1", 10);
    // A duplicate conditional create must not add an index entry.
    assert!(!store.compare_and_set(None, &pending).await.unwrap());
    assert!(all_pending(&store, 1).await.is_empty());

    pending.version.sequence += 1;
    assert!(
        store
            .compare_and_set(Some(&settled.version), &pending)
            .await
            .unwrap()
    );
    let mut old_settlement = settled.clone();
    old_settlement.version.sequence += 1;
    assert!(
        !store
            .compare_and_set(Some(&settled.version), &old_settlement)
            .await
            .unwrap()
    );
    assert_eq!(all_pending(&store, 1).await, vec![pending.clone()]);
    assert!(
        !store
            .delete(&pending.entity, &settled.version)
            .await
            .unwrap()
    );
    assert_eq!(all_pending(&store, 1).await, vec![pending.clone()]);

    let mut cleared = pending.clone();
    cleared.impacts.get_mut("rule-1").unwrap().bounds = None;
    cleared.version.sequence += 1;
    assert!(
        store
            .compare_and_set(Some(&pending.version), &cleared)
            .await
            .unwrap()
    );
    let mut stale_reopen = pending.clone();
    stale_reopen.version.sequence += 1;
    assert!(
        !store
            .compare_and_set(Some(&pending.version), &stale_reopen)
            .await
            .unwrap()
    );
    assert!(all_pending(&store, 1).await.is_empty());
    assert_eq!(store.get(&cleared.entity).await.unwrap(), Some(cleared));
}

fn create_schema_one(path: &std::path::Path, records: &[EntityState]) {
    let mut connection = rusqlite::Connection::open(path).unwrap();
    let transaction = connection.transaction().unwrap();
    transaction
        .execute_batch(
            "CREATE TABLE configuration (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            storage_id TEXT NOT NULL, configuration TEXT NOT NULL
         );
         CREATE TABLE entities (
            entity_key TEXT PRIMARY KEY COLLATE BINARY,
            lifetime TEXT NOT NULL, sequence TEXT NOT NULL, payload TEXT NOT NULL
         );
         PRAGMA user_version=1;",
        )
        .unwrap();
    transaction
        .execute(
            "INSERT INTO configuration(singleton, storage_id, configuration) VALUES(1, ?1, ?2)",
            rusqlite::params![
                "existing-database-identity",
                serde_json::to_string(&configuration()).unwrap()
            ],
        )
        .unwrap();
    for record in records {
        transaction.execute(
            "INSERT INTO entities(entity_key, lifetime, sequence, payload) VALUES(?1, ?2, ?3, ?4)",
            rusqlite::params![record.entity.key(), record.version.lifetime,
                record.version.sequence.to_string(), serde_json::to_string(record).unwrap()],
        ).unwrap();
    }
    transaction.commit().unwrap();
}

#[tokio::test]
async fn schema_one_migration_preserves_payloads_identity_and_pending_discovery() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    // More than four migration pages, including pending rows at page boundaries.
    let records: Vec<_> = (0..600)
        .map(|i| {
            let mut record = state(&format!("{i:04}"));
            if i % 127 == 0 {
                impact(&mut record, "rule-1", i);
            }
            if i % 131 == 0 {
                refresh(&mut record, "s1", i);
            }
            record
        })
        .collect();
    create_schema_one(&path, &records);
    let expected: Vec<_> = records
        .iter()
        .filter(|record| record.has_pending())
        .cloned()
        .collect();
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        store.initialize(&configuration()).await.unwrap(),
        "existing-database-identity"
    );
    assert_eq!(store.scan(None, 1000).await.unwrap(), records);
    assert_eq!(all_pending(&store, 2).await, expected);
    drop(store);
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(all_pending(&store, 3).await, expected);
    let connection = rusqlite::Connection::open(&path).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 2);
    let mode: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
}

#[tokio::test]
async fn failed_schema_one_backfill_rolls_back_schema_and_can_be_retried() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let mut record = state("a");
    impact(&mut record, "rule-1", 10);
    create_schema_one(&path, std::slice::from_ref(&record));
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute("UPDATE entities SET payload='malformed'", [])
        .unwrap();
    assert!(SqliteStore::open(&path).await.is_err());
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 1);
    assert!(connection.prepare("SELECT pending FROM entities").is_err());
    connection
        .execute(
            "UPDATE entities SET payload=?1",
            [serde_json::to_string(&record).unwrap()],
        )
        .unwrap();
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(all_pending(&store, 1).await, vec![record]);
}

#[tokio::test]
async fn pending_query_plan_uses_partial_range_index_without_sorting() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let mut record = state("pending");
    impact(&mut record, "rule-1", 10);
    assert!(store.compare_and_set(None, &record).await.unwrap());
    let connection = rusqlite::Connection::open(&path).unwrap();
    let mut statement = connection
        .prepare(
            "EXPLAIN QUERY PLAN SELECT payload FROM entities
         WHERE pending=1 AND entity_key > ?1
         ORDER BY entity_key COLLATE BINARY LIMIT ?2",
        )
        .unwrap();
    let plan: Vec<String> = statement
        .query_map(rusqlite::params!["", 64], |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(
        plan.iter().any(|step| step
            .contains("SEARCH entities USING INDEX pending_entities_by_key (entity_key>?)")),
        "{plan:?}"
    );
    assert!(
        !plan
            .iter()
            .any(|step| step.contains("SCAN ") || step.contains("TEMP B-TREE")),
        "{plan:?}"
    );
    let index_sql: String = connection
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name='pending_entities_by_key'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(index_sql.contains("WHERE pending=1"));
    assert_eq!(store.scan_pending(None, 1).await.unwrap(), vec![record]);
}

fn create_write(record: EntityState) -> CasWrite {
    CasWrite {
        expected: None,
        replacement: record,
    }
}

#[tokio::test]
async fn batch_cas_preserves_input_order_and_commits_successful_siblings_of_conflicts() {
    let store = SqliteStore::memory().await.unwrap();
    let mut existing = state("existing");
    impact(&mut existing, "rule-1", 10);
    assert!(store.compare_and_set(None, &existing).await.unwrap());
    let occupied = state("occupied");
    assert!(store.compare_and_set(None, &occupied).await.unwrap());
    let mut cleared = existing.clone();
    cleared.version.sequence += 1;
    cleared.impacts.get_mut("rule-1").unwrap().bounds = None;
    let mut created = state("created");
    refresh(&mut created, "s1", 20);
    let missing = state("missing");
    let mut missing_update = missing.clone();
    missing_update.version.sequence += 1;
    let writes = vec![
        CasWrite {
            expected: Some(existing.version.clone()),
            replacement: cleared.clone(),
        },
        create_write(occupied.clone()),
        create_write(created.clone()),
        CasWrite {
            expected: Some(missing.version),
            replacement: missing_update.clone(),
        },
    ];
    let baseline = store.write_metrics();
    let outcomes = store.compare_and_set_batch(&writes).await;
    assert_eq!(outcomes.len(), writes.len());
    assert!(matches!(outcomes[0], CasOutcome::Applied));
    assert!(matches!(outcomes[1], CasOutcome::Conflict));
    assert!(matches!(outcomes[2], CasOutcome::Applied));
    assert!(matches!(outcomes[3], CasOutcome::Conflict));
    assert_eq!(store.get(&existing.entity).await.unwrap(), Some(cleared));
    assert_eq!(store.get(&occupied.entity).await.unwrap(), Some(occupied));
    assert!(store.get(&missing_update.entity).await.unwrap().is_none());
    assert_eq!(all_pending(&store, 1).await, vec![created]);
    assert_eq!(
        store.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: baseline.applied_writes + 2,
            durable_write_commits: baseline.durable_write_commits + 1,
        }
    );
    let committed = store.write_metrics();
    assert!(
        store
            .compare_and_set_batch(&writes)
            .await
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Conflict))
    );
    assert_eq!(store.write_metrics(), committed);
}

#[tokio::test]
async fn batch_cas_rejects_duplicate_full_identities_before_any_effect() {
    let store = SqliteStore::memory().await.unwrap();
    let first = state("same");
    let mut second = first.clone();
    impact(&mut second, "rule-1", 10);
    let writes = vec![
        create_write(state("unrelated")),
        create_write(first),
        create_write(second),
    ];
    let outcomes = store.compare_and_set_batch(&writes).await;
    assert_eq!(outcomes.len(), writes.len());
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Unknown(Error::Invalid(_))))
    );
    assert!(store.scan(None, 10).await.unwrap().is_empty());
    assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());

    let mut other_project = state("same");
    other_project.entity.project_id = "another-project".into();
    let outcomes = store
        .compare_and_set_batch(&[create_write(state("same")), create_write(other_project)])
        .await;
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Applied))
    );
    // Batch envelopes preserve the primitive's opaque ID validity.
    let mut opaque = state("opaque");
    opaque.entity.entity_id.clear();
    let outcomes = store.compare_and_set_batch(&[create_write(opaque)]).await;
    assert!(matches!(outcomes[0], CasOutcome::Applied));
}

#[tokio::test]
async fn batch_cas_enforces_count_bounds_and_accepts_the_maximum() {
    let store = SqliteStore::memory().await.unwrap();
    assert!(store.compare_and_set_batch(&[]).await.is_empty());
    let writes: Vec<_> = (0..=MAX_CAS_BATCH_ITEMS)
        .map(|i| create_write(state(&format!("{i:04}"))))
        .collect();
    let rejected = store.compare_and_set_batch(&writes).await;
    assert_eq!(rejected.len(), MAX_CAS_BATCH_ITEMS + 1);
    assert!(
        rejected
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Unknown(Error::Invalid(_))))
    );
    assert!(store.scan(None, 1).await.unwrap().is_empty());
    assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());
    let accepted = store
        .compare_and_set_batch(&writes[..MAX_CAS_BATCH_ITEMS])
        .await;
    assert_eq!(accepted.len(), MAX_CAS_BATCH_ITEMS);
    assert!(
        accepted
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Applied))
    );
    assert_eq!(
        store.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: MAX_CAS_BATCH_ITEMS as u64,
            durable_write_commits: 1,
        }
    );
}

#[tokio::test]
async fn batch_cas_counts_encoded_bytes_before_effects_and_accepts_exact_byte_limit() {
    let store = SqliteStore::memory().await.unwrap();
    let mut write = create_write(state("large"));
    write
        .replacement
        .metadata
        .insert("padding".into(), [String::new()].into());
    let base = serde_json::to_vec(&write).unwrap().len();
    write.replacement.metadata.insert(
        "padding".into(),
        ["x".repeat(MAX_CAS_BATCH_BYTES - base)].into(),
    );
    assert_eq!(
        serde_json::to_vec(&write).unwrap().len(),
        MAX_CAS_BATCH_BYTES
    );
    let unrelated = create_write(state("unrelated"));
    let rejected = store
        .compare_and_set_batch(&[unrelated, write.clone()])
        .await;
    assert_eq!(rejected.len(), 2);
    assert!(
        rejected
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Unknown(Error::Invalid(_))))
    );
    assert!(store.scan(None, 1).await.unwrap().is_empty());
    assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());
    let accepted = store
        .compare_and_set_batch(std::slice::from_ref(&write))
        .await;
    assert!(matches!(accepted[0], CasOutcome::Applied));
    assert_eq!(
        store.get(&write.replacement.entity).await.unwrap(),
        Some(write.replacement)
    );
}

#[tokio::test]
async fn batch_cas_invalid_individual_versions_leave_valid_siblings_usable() {
    let store = SqliteStore::memory().await.unwrap();
    let mut invalid_sequence = state("invalid-sequence");
    invalid_sequence.version.sequence = 2;
    let mut invalid_lifetime = state("invalid-lifetime");
    invalid_lifetime.version.lifetime.clear();
    let mut pending = state("pending");
    impact(&mut pending, "rule-1", 10);
    let settled = state("settled");
    let outcomes = store
        .compare_and_set_batch(&[
            create_write(settled.clone()),
            create_write(invalid_sequence.clone()),
            create_write(pending.clone()),
            create_write(invalid_lifetime.clone()),
        ])
        .await;
    assert!(matches!(outcomes[0], CasOutcome::Applied));
    assert!(matches!(
        outcomes[1],
        CasOutcome::Unknown(Error::Invalid(_))
    ));
    assert!(matches!(outcomes[2], CasOutcome::Applied));
    assert!(matches!(
        outcomes[3],
        CasOutcome::Unknown(Error::Invalid(_))
    ));
    assert_eq!(store.get(&settled.entity).await.unwrap(), Some(settled));
    assert!(store.get(&invalid_sequence.entity).await.unwrap().is_none());
    assert!(store.get(&invalid_lifetime.entity).await.unwrap().is_none());
    assert_eq!(all_pending(&store, 1).await, vec![pending]);
    assert_eq!(
        store.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: 2,
            durable_write_commits: 1
        }
    );
}

#[tokio::test]
async fn native_batch_commit_reduction_is_shared_across_store_clones() {
    let singles = SqliteStore::memory().await.unwrap();
    let batches = SqliteStore::memory().await.unwrap();
    let writes: Vec<_> = (0..4)
        .map(|i| create_write(state(&i.to_string())))
        .collect();
    for write in &writes {
        assert!(
            singles
                .compare_and_set(write.expected.as_ref(), &write.replacement)
                .await
                .unwrap()
        );
    }
    let cloned = batches.clone();
    let outcomes = cloned.compare_and_set_batch(&writes).await;
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Applied))
    );
    assert_eq!(
        singles.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: 4,
            durable_write_commits: 4
        }
    );
    assert_eq!(
        batches.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: 4,
            durable_write_commits: 1
        }
    );
    assert_eq!(cloned.write_metrics(), batches.write_metrics());
    assert_eq!(
        singles.scan(None, 10).await.unwrap(),
        batches.scan(None, 10).await.unwrap()
    );
}

#[tokio::test]
async fn file_batch_success_is_durable_after_reopen_with_pending_projection() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let mut pending = state("pending");
    impact(&mut pending, "rule-1", 10);
    let settled = state("settled");
    let writes = vec![create_write(pending.clone()), create_write(settled.clone())];
    {
        let store = SqliteStore::open(&path).await.unwrap();
        store.initialize(&configuration()).await.unwrap();
        assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());
        assert!(
            store
                .compare_and_set_batch(&writes)
                .await
                .iter()
                .all(|outcome| matches!(outcome, CasOutcome::Applied))
        );
        assert_eq!(
            store.write_metrics(),
            SqliteWriteMetrics {
                applied_writes: 2,
                durable_write_commits: 1
            }
        );
    }
    let store = SqliteStore::open(&path).await.unwrap();
    assert_eq!(
        store.get(&pending.entity).await.unwrap(),
        Some(pending.clone())
    );
    assert_eq!(store.get(&settled.entity).await.unwrap(), Some(settled));
    assert_eq!(all_pending(&store, 1).await, vec![pending]);
    assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());
}

fn rejecting_insert_trigger(
    connection: &rusqlite::Connection,
    record: &EntityState,
    rollback: bool,
) {
    let key = record.entity.key().replace('\'', "''");
    let action = if rollback { "ROLLBACK" } else { "ABORT" };
    connection
        .execute_batch(&format!(
            "CREATE TRIGGER reject_insert BEFORE INSERT ON entities
         WHEN NEW.entity_key='{key}' BEGIN
         SELECT RAISE({action}, 'injected statement failure'); END;"
        ))
        .unwrap();
}

#[tokio::test]
async fn statement_failure_does_not_roll_back_successful_batch_siblings() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let first = state("first");
    let blocked = state("blocked");
    let mut last = state("last");
    refresh(&mut last, "s1", 20);
    let connection = rusqlite::Connection::open(&path).unwrap();
    rejecting_insert_trigger(&connection, &blocked, false);
    let outcomes = store
        .compare_and_set_batch(&[
            create_write(first.clone()),
            create_write(blocked.clone()),
            create_write(last.clone()),
        ])
        .await;
    assert!(matches!(outcomes[0], CasOutcome::Applied));
    assert!(matches!(outcomes[1], CasOutcome::Unknown(Error::Sqlite(_))));
    assert!(matches!(outcomes[2], CasOutcome::Applied));
    assert_eq!(store.get(&first.entity).await.unwrap(), Some(first));
    assert!(store.get(&blocked.entity).await.unwrap().is_none());
    assert_eq!(all_pending(&store, 1).await, vec![last]);
    assert_eq!(
        store.write_metrics(),
        SqliteWriteMetrics {
            applied_writes: 2,
            durable_write_commits: 1
        }
    );
}

#[tokio::test]
async fn transaction_abort_reports_unknown_and_never_runs_later_siblings_in_autocommit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("coordination.sqlite");
    let store = SqliteStore::open(&path).await.unwrap();
    let first = state("first");
    let blocked = state("blocked");
    let last = state("last");
    let connection = rusqlite::Connection::open(&path).unwrap();
    rejecting_insert_trigger(&connection, &blocked, true);
    let outcomes = store
        .compare_and_set_batch(&[
            create_write(first),
            create_write(blocked),
            create_write(last.clone()),
        ])
        .await;
    assert_eq!(outcomes.len(), 3);
    assert!(
        outcomes
            .iter()
            .all(|outcome| matches!(outcome, CasOutcome::Unknown(_)))
    );
    assert!(store.scan(None, 10).await.unwrap().is_empty());
    assert_eq!(store.write_metrics(), SqliteWriteMetrics::default());
    assert!(store.compare_and_set(None, &last).await.unwrap());
}

#[tokio::test]
async fn optional_sqlite_timings_preserve_outcomes_and_share_clone_counters() {
    let store = SqliteStore::memory().await.unwrap();
    assert!(store.timing_snapshot().is_none());
    store.initialize(&configuration()).await.unwrap();
    store.enable_timings(true);
    let clone = store.clone();
    let record = state("timed");
    let outcomes = clone
        .compare_and_set_batch(&[CasWrite {
            expected: None,
            replacement: record.clone(),
        }])
        .await;
    assert!(matches!(outcomes[0], CasOutcome::Applied));
    assert_eq!(store.get(&record.entity).await.unwrap(), Some(record));
    let snapshot = store.timing_snapshot().unwrap();
    assert_eq!(snapshot.executor_wait.calls, 2);
    assert_eq!(snapshot.connection_wait.calls, 2);
    assert_eq!(snapshot.connection_operation.calls, 2);
    assert_eq!(snapshot.batch_commit.calls, 1);
    assert_eq!(snapshot.batch_commit.failures, 0);
    assert_eq!(snapshot.connection_operation.in_flight, 0);
    store.enable_timings(false);
    assert!(clone.timing_snapshot().is_none());
}
