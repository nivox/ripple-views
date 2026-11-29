use ripple_views::{
    model::{
        Bounds, EntityRef, ImpactContinuation, ImpactDemand, Metadata, MetadataLimits,
        RefreshDemand, RefreshTiming, SourceEntityState, ViewCoverage, ViewEntityRef,
        ViewEntityState, ViewStatus, WallTime,
    },
    sqlite::SqliteEntityStore,
    store::{
        ConditionalWrite, EntityStateStore, SourceEntityStore, StoreErrorKind, ViewEntityStore,
        WriteOutcome,
    },
};
use rusqlite::{Connection, TransactionBehavior};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

fn source(id: &str) -> SourceEntityState {
    SourceEntityState {
        entity: EntityRef {
            project_id: "shop".into(),
            entity_type: "Product".into(),
            entity_id: id.into(),
        },
        generation: "source-generation".into(),
        metadata: Metadata::new(),
        impacts: BTreeMap::new(),
        settled_at: None,
    }
}

fn view(id: &str, time: u64) -> ViewEntityState {
    view_with_timing(
        id,
        Bounds::at(time),
        &RefreshTiming {
            stability_period: 0,
            max_latency: 0,
        },
    )
}

fn view_with_timing(id: &str, bounds: Bounds, timing: &RefreshTiming) -> ViewEntityState {
    ViewEntityState {
        entity: ViewEntityRef {
            project_id: "shop".into(),
            view_id: "Product".into(),
            instance_id: "main".into(),
            incarnation: "cluster-a".into(),
            entity_id: id.into(),
        },
        generation: "view-generation".into(),
        status: ViewStatus::Pending {
            demand: RefreshDemand::new(bounds, Metadata::new(), timing),
            coverage: None,
        },
    }
}

fn encode_ts(ts: u64) -> i64 {
    (ts ^ (1u64 << 63)) as i64
}

fn put<K, E>(state: E) -> ConditionalWrite<K, E> {
    ConditionalWrite::Put {
        expected: None,
        state,
    }
}

#[tokio::test]
async fn shared_file_separates_roles_and_fences_replaced_and_recreated_records() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let (sources, views) =
        tokio::try_join!(db.source_builder().build(), db.view_builder().build()).unwrap();
    let source_store: &dyn SourceEntityStore = &sources;
    let view_store: &dyn ViewEntityStore = &views;

    let original = source("a");
    let view = view("a", 30);
    assert_eq!(
        source_store.write(&put(original.clone())).await.unwrap(),
        WriteOutcome::Success
    );
    assert_eq!(
        view_store.write(&put(view.clone())).await.unwrap(),
        WriteOutcome::Success
    );
    let first = source_store.read(&original.entity).await.unwrap().unwrap();
    assert_eq!(first.state, original);
    assert_eq!(first.revision.as_bytes().len(), 8);

    let mut replacement = original.clone();
    replacement
        .metadata
        .insert("hint".into(), 1, 1.into(), &MetadataLimits::default());
    assert_eq!(
        sources
            .write(&ConditionalWrite::Put {
                expected: Some(ripple_views::store::StoreRevision::new(vec![1, 2, 3])),
                state: replacement.clone(),
            })
            .await
            .unwrap(),
        WriteOutcome::Conflict
    );
    assert_eq!(
        sources
            .write(&ConditionalWrite::Put {
                expected: Some(first.revision.clone()),
                state: replacement.clone(),
            })
            .await
            .unwrap(),
        WriteOutcome::Success
    );
    let current = sources.read(&original.entity).await.unwrap().unwrap();
    assert_eq!(current.state, replacement);
    assert_ne!(current.revision, first.revision);
    assert_eq!(
        u64::from_be_bytes(current.revision.as_bytes().try_into().unwrap()),
        u64::from_be_bytes(first.revision.as_bytes().try_into().unwrap()) + 1
    );
    let stale_delete = ConditionalWrite::Delete {
        entity: original.entity.clone(),
        expected: first.revision,
    };
    assert_eq!(
        sources.write(&stale_delete).await.unwrap(),
        WriteOutcome::Conflict
    );
    assert_eq!(
        sources
            .write(&ConditionalWrite::Delete {
                entity: original.entity.clone(),
                expected: current.revision.clone(),
            })
            .await
            .unwrap(),
        WriteOutcome::Success
    );
    assert!(sources.read(&original.entity).await.unwrap().is_none());

    drop((sources, views, db));
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    assert_eq!(
        sources.write(&put(original.clone())).await.unwrap(),
        WriteOutcome::Success
    );
    assert_ne!(
        sources
            .read(&original.entity)
            .await
            .unwrap()
            .unwrap()
            .revision,
        current.revision
    );
    assert_eq!(
        sources.write(&stale_delete).await.unwrap(),
        WriteOutcome::Conflict
    );
    assert_eq!(views.read(&view.entity).await.unwrap().unwrap().state, view);
}

#[tokio::test]
async fn bulk_reads_keep_missing_and_duplicate_keys_across_chunks() {
    let db = SqliteEntityStore::memory().await.unwrap();
    let sources = db.source_builder().build().await.unwrap();
    let other_db = SqliteEntityStore::memory().await.unwrap();
    let other_sources = other_db.source_builder().build().await.unwrap();

    let present = source("present");
    let missing = source("missing").entity;
    assert!(
        sources
            .write_many(&[put(present.clone())])
            .await
            .unwrap()
            .is_success()
    );
    assert!(other_sources.read(&present.entity).await.unwrap().is_none());
    assert!(sources.read_many(&[]).await.unwrap().is_empty());
    assert!(sources.write_many(&[]).await.unwrap().is_success());

    drop(db);
    let mut keys = vec![present.entity.clone(); 257];
    keys.insert(1, missing.clone());
    keys.push(missing.clone());
    let records = sources.read_many(&keys).await.unwrap();
    assert_eq!(records.len(), keys.len());
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| record.is_none())
            .count(),
        2
    );
    for (key, record) in records {
        match record {
            Some(record) => {
                assert_eq!(key, present.entity);
                assert_eq!(record.state, present);
            }
            None => assert_eq!(key, missing),
        }
    }
}

#[tokio::test]
async fn bulk_writes_distinguish_statement_errors_from_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_view BEFORE INSERT ON view_entities
         WHEN NEW.entity_id = 'reject' BEGIN SELECT RAISE(ABORT, 'rejected view'); END;
         CREATE TRIGGER abort_batch BEFORE INSERT ON view_entities
         WHEN NEW.entity_id = 'abort' BEGIN SELECT RAISE(ROLLBACK, 'aborted batch'); END;",
    )
    .unwrap();

    let existing = view("existing", 1);
    let removed = view("removed", 1);
    assert!(
        views
            .write_many(&[put(existing.clone()), put(removed.clone())])
            .await
            .unwrap()
            .is_success()
    );
    let revision = views.read(&removed.entity).await.unwrap().unwrap().revision;
    let good = view("good", 2);
    let rejected = view("reject", 2);
    let outcome = views
        .write_many(&[
            put(existing.clone()),
            put(rejected.clone()),
            put(good.clone()),
            ConditionalWrite::Delete {
                entity: removed.entity.clone(),
                expected: revision,
            },
        ])
        .await
        .unwrap();
    assert_eq!(outcome.successes, [good.entity, removed.entity.clone()]);
    assert_eq!(outcome.conflicts, std::slice::from_ref(&existing.entity));
    assert_eq!(outcome.store_errors.len(), 1);
    assert_eq!(outcome.store_errors[0].0, rejected.entity);
    assert!(
        outcome.store_errors[0]
            .1
            .to_string()
            .contains("rejected view")
    );
    assert!(views.read(&removed.entity).await.unwrap().is_none());

    let tentative = view("tentative", 3);
    let abort = view("abort", 3);
    let skipped = view("skipped", 3);
    let outcome = views
        .write_many(&[
            put(existing.clone()),
            put(tentative.clone()),
            put(abort.clone()),
            put(skipped.clone()),
        ])
        .await
        .unwrap();
    assert!(outcome.successes.is_empty());
    assert_eq!(outcome.conflicts, [existing.entity]);
    assert_eq!(outcome.store_errors.len(), 3);
    for state in [tentative, abort, skipped] {
        assert!(
            outcome
                .store_errors
                .iter()
                .any(|(key, _)| key == &state.entity)
        );
        assert!(views.read(&state.entity).await.unwrap().is_none());
    }
    let duplicate = view("duplicate", 4);
    assert!(
        views
            .write_many(&[put(duplicate.clone()), put(duplicate.clone())])
            .await
            .is_err()
    );
    assert!(views.read(&duplicate.entity).await.unwrap().is_none());
    assert_eq!(
        views.write(&put(view("after", 4))).await.unwrap(),
        WriteOutcome::Success
    );
}

#[tokio::test]
async fn pending_age_indexes_track_conditional_updates_and_unsigned_times() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("age.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let mut pending = source("pending");
    pending.impacts.insert(
        "variants".into(),
        ImpactDemand {
            pending: BTreeMap::from([
                (
                    ImpactContinuation {
                        view_id: "a".into(),
                        view_dependency_id: "variants".into(),
                    },
                    Bounds::at(u64::MAX),
                ),
                (
                    ImpactContinuation {
                        view_id: "b".into(),
                        view_dependency_id: "variants".into(),
                    },
                    Bounds::at(7),
                ),
            ]),
            covered: BTreeMap::new(),
            failure: None,
        },
    );
    sources.write(&put(pending.clone())).await.unwrap();
    views
        .write_many(&[put(view("late", u64::MAX)), put(view("early", 1))])
        .await
        .unwrap();

    let conn = Connection::open(&path).unwrap();
    let source_age = || {
        conn.query_row(
            "SELECT pending_since FROM source_entities WHERE entity_id = 'pending'",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )
        .unwrap()
    };
    assert_eq!(source_age(), Some(encode_ts(7)));

    let mut stmt = conn
        .prepare(
            "SELECT entity_id FROM view_entities INDEXED BY view_entities_by_project_eligibility
         WHERE project_id = 'shop' AND eligible_at IS NOT NULL ORDER BY eligible_at, pending_since, view_id, instance_id, incarnation, entity_id",
        )
        .unwrap();
    let ordered = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(ordered, ["early", "late"]);

    let expected = sources
        .read(&pending.entity)
        .await
        .unwrap()
        .unwrap()
        .revision;
    pending.impacts.clear();
    assert_eq!(
        sources
            .write(&ConditionalWrite::Put {
                expected: Some(expected),
                state: pending.clone(),
            })
            .await
            .unwrap(),
        WriteOutcome::Success
    );
    assert_eq!(source_age(), None);
}

#[tokio::test]
async fn a_locked_source_file_leaves_point_reads_and_a_separate_view_writer_available() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.sqlite");
    let view_path = dir.path().join("view.sqlite");
    let source_db = SqliteEntityStore::open(&source_path).await.unwrap();
    let view_db = SqliteEntityStore::open(&view_path).await.unwrap();
    let sources = source_db.source_builder().build().await.unwrap();
    let views = view_db.view_builder().build().await.unwrap();

    let mut source_connection = Connection::open(&source_path).unwrap();
    let source_tx = source_connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_eq!(
        source_tx
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'view_entities'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        0,
    );
    let key = source("a").entity;
    let write = put(view("a", 1));
    let (source_read, view_write) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(sources.read(&key), views.write(&write))
    })
    .await
    .unwrap();
    assert!(source_read.unwrap().is_none());
    assert_eq!(view_write.unwrap(), WriteOutcome::Success);
    source_tx.rollback().unwrap();
}

#[tokio::test]
async fn read_pool_size_validation_and_concurrent_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pooled.sqlite");
    assert!(
        SqliteEntityStore::open_with_read_pool_size(&path, 0)
            .await
            .is_err()
    );

    let default_db = SqliteEntityStore::open(&path).await.unwrap();
    assert_eq!(
        default_db.read_pool_size(),
        SqliteEntityStore::DEFAULT_READ_POOL_SIZE
    );
    drop(default_db);

    let mem_db = SqliteEntityStore::memory().await.unwrap();
    assert_eq!(mem_db.read_pool_size(), 1);
    drop(mem_db);

    let db = SqliteEntityStore::open_with_read_pool_size(&path, 4)
        .await
        .unwrap();
    assert_eq!(db.read_pool_size(), 4);
    let sources = db.source_builder().build().await.unwrap();
    let item = source("pooled-item");
    assert_eq!(
        sources.write(&put(item.clone())).await.unwrap(),
        WriteOutcome::Success
    );

    let mut reads = Vec::new();
    for _ in 0..8 {
        let sources = sources.clone();
        let key = item.entity.clone();
        reads.push(tokio::spawn(async move {
            let found = sources.read(&key).await.unwrap().unwrap();
            assert_eq!(found.state, source("pooled-item"));
            let bulk = sources.read_many(&[key]).await.unwrap();
            assert_eq!(bulk.len(), 1);
        }));
    }
    for handle in reads {
        handle.await.unwrap();
    }
}

#[tokio::test]
async fn settled_views_and_covered_sources_are_excluded_from_partial_pending_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("partial.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();
    let views = db.view_builder().build().await.unwrap();

    // Insert a settled view entity (pending_since = NULL)
    let settled_view = ViewEntityState {
        entity: ViewEntityRef {
            project_id: "shop".into(),
            view_id: "Product".into(),
            instance_id: "main".into(),
            incarnation: "cluster-a".into(),
            entity_id: "settled".into(),
        },
        generation: "vg1".into(),
        status: ViewStatus::Settled {
            coverage: ViewCoverage {
                covered_through: 11,
            },
            settled_at: WallTime(100),
        },
    };
    assert_eq!(
        views.write(&put(settled_view.clone())).await.unwrap(),
        WriteOutcome::Success
    );

    let conn = Connection::open(&path).unwrap();
    let pending_views: i64 = conn
        .query_row(
            "SELECT count(*) FROM view_entities INDEXED BY view_entities_by_eligibility
             WHERE eligible_at IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending_views, 0);

    // Re-activate the view with uncovered demand
    let rev = views
        .read(&settled_view.entity)
        .await
        .unwrap()
        .unwrap()
        .revision;
    let mut updated_view = settled_view;
    assert!(updated_view.apply_demand(
        Bounds::at(15),
        Metadata::new(),
        &RefreshTiming {
            stability_period: 0,
            max_latency: 0,
        },
        &MetadataLimits::default(),
    ));
    assert_eq!(
        views
            .write(&ConditionalWrite::Put {
                expected: Some(rev),
                state: updated_view,
            })
            .await
            .unwrap(),
        WriteOutcome::Success
    );
    let pending_views: i64 = conn
        .query_row(
            "SELECT count(*) FROM view_entities INDEXED BY view_entities_by_eligibility
             WHERE eligible_at IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending_views, 1);

    // Source with only covered continuations has pending_since = NULL
    let mut src = source("covered-only");
    let c1 = ImpactContinuation {
        view_id: "v1".into(),
        view_dependency_id: "d1".into(),
    };
    let c2 = ImpactContinuation {
        view_id: "v2".into(),
        view_dependency_id: "d2".into(),
    };
    src.impacts.insert(
        "rel".into(),
        ImpactDemand {
            pending: BTreeMap::new(),
            covered: BTreeMap::from([(c1, 11)]),
            failure: None,
        },
    );
    src.settled_at = Some(WallTime(100));
    assert_eq!(
        sources.write(&put(src.clone())).await.unwrap(),
        WriteOutcome::Success
    );
    let pending_sources: i64 = conn
        .query_row(
            "SELECT count(*) FROM source_entities INDEXED BY source_entities_by_eligibility
             WHERE eligible_at IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending_sources, 0);

    // Adding a pending continuation alongside a covered one indexes the pending earliest
    let rev = sources.read(&src.entity).await.unwrap().unwrap().revision;
    assert!(src.apply_demand(
        "rel",
        c2,
        Bounds::at(25),
        Metadata::new(),
        &MetadataLimits::default(),
    ));
    assert_eq!(
        sources
            .write(&ConditionalWrite::Put {
                expected: Some(rev),
                state: src,
            })
            .await
            .unwrap(),
        WriteOutcome::Success
    );
    let pending_since: Option<i64> = conn
        .query_row(
            "SELECT pending_since FROM source_entities INDEXED BY source_entities_by_eligibility
             WHERE eligible_at IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending_since, Some(encode_ts(25)));
}

#[tokio::test]
async fn multi_chunk_read_many_observes_atomic_wal_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();

    let count = 300;
    let initial: Vec<_> = (0..count)
        .map(|i| {
            let mut s = source(&format!("item-{i:04}"));
            s.generation = "v0".into();
            put(s)
        })
        .collect();
    assert!(sources.write_many(&initial).await.unwrap().is_success());

    let keys: Vec<_> = (0..count)
        .map(|i| source(&format!("item-{i:04}")).entity)
        .collect();
    let done = Arc::new(AtomicBool::new(false));

    let writer_sources = sources.clone();
    let writer_keys = keys.clone();
    let writer_done = done.clone();
    let writer = tokio::spawn(async move {
        for round in 1..=40 {
            let current = writer_sources.read_many(&writer_keys).await.unwrap();
            let updates: Vec<_> = current
                .into_iter()
                .map(|(_, record)| {
                    let mut versioned = record.expect("all keys present");
                    versioned.state.generation = format!("v{round}");
                    ConditionalWrite::Put {
                        expected: Some(versioned.revision),
                        state: versioned.state,
                    }
                })
                .collect();
            assert!(
                writer_sources
                    .write_many(&updates)
                    .await
                    .unwrap()
                    .is_success()
            );
        }
        writer_done.store(true, Ordering::Release);
    });

    let mut readers = Vec::new();
    for _ in 0..2 {
        let reader_sources = sources.clone();
        let reader_keys = keys.clone();
        let reader_done = done.clone();
        readers.push(tokio::spawn(async move {
            while !reader_done.load(Ordering::Acquire) {
                let batch = reader_sources.read_many(&reader_keys).await.unwrap();
                assert_eq!(batch.len(), count);
                let first_gen = batch[0]
                    .1
                    .as_ref()
                    .expect("present")
                    .state
                    .generation
                    .clone();
                for (_, record) in &batch {
                    let state = &record.as_ref().expect("present").state;
                    assert_eq!(
                        state.generation, first_gen,
                        "torn read across read_many chunks"
                    );
                }
            }
        }));
    }

    writer.await.unwrap();
    for r in readers {
        r.await.unwrap();
    }
}

#[tokio::test]
async fn corrupt_json_payload_returns_corrupt_record_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();

    let s = source("corrupt-me");
    assert_eq!(
        sources.write(&put(s.clone())).await.unwrap(),
        WriteOutcome::Success
    );

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE source_entities SET payload = 'not-json' WHERE entity_id = 'corrupt-me'",
        [],
    )
    .unwrap();

    let point_err = sources.read(&s.entity).await.unwrap_err();
    assert_eq!(point_err.kind(), StoreErrorKind::CorruptRecord);

    let bulk_err = sources
        .read_many(std::slice::from_ref(&s.entity))
        .await
        .unwrap_err();
    assert_eq!(bulk_err.kind(), StoreErrorKind::CorruptRecord);
}

#[tokio::test]
async fn boundary_timestamps_preserve_unsigned_order_under_shifted_integer_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("boundary-ts.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let timing = RefreshTiming {
        stability_period: 0,
        max_latency: 0,
    };

    let boundaries = [
        ("b0", 0u64),
        ("b1", 1),
        ("b_imax", i64::MAX as u64),
        ("b_sign", 1u64 << 63),
        ("b_umax", u64::MAX),
    ];
    let writes: Vec<_> = boundaries
        .iter()
        .rev()
        .map(|(id, ts)| put(view_with_timing(id, Bounds::at(*ts), &timing)))
        .collect();
    assert!(views.write_many(&writes).await.unwrap().is_success());

    let conn = Connection::open(&path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT entity_id FROM view_entities INDEXED BY view_entities_by_eligibility
             WHERE eligible_at IS NOT NULL ORDER BY eligible_at, pending_since",
        )
        .unwrap();
    let ordered: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(ordered, ["b0", "b1", "b_imax", "b_sign", "b_umax"]);
}

#[tokio::test]
async fn view_eligibility_index_orders_by_eligible_at_then_pending_since() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("eligibility.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let views = db.view_builder().build().await.unwrap();
    let timing = RefreshTiming {
        stability_period: 5,
        max_latency: 20,
    };

    // older pending_since (10), later eligible_at = min(19+5, 10+20) = 24
    let burst = view_with_timing(
        "burst",
        Bounds {
            earliest: 10,
            latest: 19,
        },
        &timing,
    );
    // newer pending_since (15), earlier eligible_at = min(15+5, 15+20) = 20
    let quiet = view_with_timing("quiet", Bounds::at(15), &timing);
    assert!(
        views
            .write_many(&[put(burst), put(quiet)])
            .await
            .unwrap()
            .is_success()
    );

    let conn = Connection::open(&path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT entity_id FROM view_entities INDEXED BY view_entities_by_eligibility
             WHERE eligible_at IS NOT NULL ORDER BY eligible_at, pending_since",
        )
        .unwrap();
    let ordered: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(ordered, ["quiet", "burst"]);
}

#[tokio::test]
async fn padded_bulk_reads_handle_partial_full_and_multi_chunk_batches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("padded.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();

    // 260 items > READ_CHUNK_SIZE (256), exercising full 256-slot chunk + 4-slot remainder
    let items: Vec<_> = (0..260).map(|i| source(&format!("k-{i:04}"))).collect();
    let writes: Vec<_> = items.iter().cloned().map(put).collect();
    assert!(sources.write_many(&writes).await.unwrap().is_success());

    let missing = source("missing-key").entity;

    // Non-power-of-two < 256
    let small = [
        items[0].entity.clone(),
        missing.clone(),
        items[1].entity.clone(),
        items[2].entity.clone(),
        items[0].entity.clone(),
    ];
    let small_res = sources.read_many(&small).await.unwrap();
    assert_eq!(small_res.len(), 5);
    assert_eq!(small_res.iter().filter(|(_, r)| r.is_none()).count(), 1);
    assert_eq!(
        small_res
            .iter()
            .filter(|(k, r)| k == &items[0].entity && r.is_some())
            .count(),
        2
    );

    // Exact 256
    let exact_256: Vec<_> = items[..256].iter().map(|s| s.entity.clone()).collect();
    let exact_res = sources.read_many(&exact_256).await.unwrap();
    assert_eq!(exact_res.len(), 256);
    assert!(exact_res.iter().all(|(_, r)| r.is_some()));

    // > 256
    let mut multi: Vec<_> = items.iter().map(|s| s.entity.clone()).collect();
    multi.insert(3, missing.clone());
    multi.push(items[0].entity.clone());
    let multi_res = sources.read_many(&multi).await.unwrap();
    assert_eq!(multi_res.len(), multi.len());
    assert_eq!(multi_res.iter().filter(|(_, r)| r.is_none()).count(), 1);
    assert_eq!(
        multi_res
            .iter()
            .filter(|(k, r)| k == &items[0].entity && r.is_some())
            .count(),
        2
    );
}

#[tokio::test]
async fn scan_pending_keyset_pagination_scan_failed_and_query_plans() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan_pending.sqlite");
    let db = SqliteEntityStore::open(&path).await.unwrap();
    let sources = db.source_builder().build().await.unwrap();
    let views = db.view_builder().build().await.unwrap();

    // Insert 5 sources with equal-timestamp ties and 1 with FailureState
    let mut s_writes = Vec::new();
    for i in 0..5 {
        let mut s = source(&format!("s{i:02}"));
        let ts = if i < 3 { 10 } else { 20 };
        s.impacts.insert(
            "rel".into(),
            ImpactDemand {
                pending: BTreeMap::from([(
                    ImpactContinuation {
                        view_id: "v".into(),
                        view_dependency_id: "d".into(),
                    },
                    Bounds::at(ts),
                )]),
                covered: BTreeMap::new(),
                failure: None,
            },
        );
        if i == 2 {
            s.record_resolution_failure("rel", 100, Some("boom".into()));
        }
        s_writes.push(put(s));
    }
    sources.write_many(&s_writes).await.unwrap();

    // Keyset pagination in pages of 2 must return all 5 in (eligible_at, pending_since, key) order
    let p1 = sources.scan_pending(None, 2).await.unwrap();
    assert_eq!(p1.len(), 2);
    assert_eq!(p1[0].key.entity_id, "s00");
    assert_eq!(p1[1].key.entity_id, "s01");

    let p2 = sources.scan_pending(p1.last(), 2).await.unwrap();
    assert_eq!(p2.len(), 2);
    assert_eq!(p2[0].key.entity_id, "s03");
    assert_eq!(p2[1].key.entity_id, "s04");

    let p3 = sources.scan_pending(p2.last(), 2).await.unwrap();
    assert_eq!(p3.len(), 1);
    assert_eq!(p3[0].key.entity_id, "s02");
    assert_eq!(p3[0].eligible_at, 100);
    assert_eq!(p3[0].pending_since, 10);

    // Partial failure index returns only failed source
    let failed_sources = sources.scan_failed(Some("shop"), 10).await.unwrap();
    assert_eq!(failed_sources.len(), 1);
    assert_eq!(failed_sources[0].key.entity_id, "s02");

    // Views with failure
    let mut v1 = view("v1", 10);
    v1.record_refresh_failure(50, Some("err".into()));
    let v2 = view("v2", 20);
    views.write_many(&[put(v1), put(v2)]).await.unwrap();

    let vp = views.scan_pending(None, 10).await.unwrap();
    assert_eq!(vp.len(), 2);
    assert_eq!(vp[0].key.entity_id, "v2");
    assert_eq!(vp[1].key.entity_id, "v1");
    assert_eq!(vp[1].eligible_at, 50);

    let failed_views = views
        .scan_failed(Some("shop"), Some("Product"), 10)
        .await
        .unwrap();
    assert_eq!(failed_views.len(), 1);
    assert_eq!(failed_views[0].key.entity_id, "v1");

    // Verify EXPLAIN QUERY PLAN uses covering/partial indexes without TEMP B-TREE
    let conn = Connection::open(&path).unwrap();
    let explain = |sql: &str| -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        stmt.query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join(" | ")
    };

    let src_plan = explain(
        "SELECT project_id, entity_type, entity_id, eligible_at, pending_since
         FROM source_entities
         WHERE eligible_at IS NOT NULL
           AND (eligible_at, pending_since, project_id, entity_type, entity_id) > (0, 0, 'a', 'b', 'c')
         ORDER BY eligible_at ASC, pending_since ASC, project_id ASC, entity_type ASC, entity_id ASC
         LIMIT 10",
    );
    assert!(
        src_plan.contains("source_entities_by_eligibility"),
        "unexpected source scan plan: {src_plan}"
    );
    assert!(
        !src_plan.contains("TEMP B-TREE"),
        "source scan used temp sort: {src_plan}"
    );

    let view_plan = explain(
        "SELECT project_id, view_id, instance_id, incarnation, entity_id, eligible_at, pending_since
         FROM view_entities
         WHERE eligible_at IS NOT NULL
           AND (eligible_at, pending_since, project_id, view_id, instance_id, incarnation, entity_id) > (0, 0, 'a', 'b', 'c', 'd', 'e')
         ORDER BY eligible_at ASC, pending_since ASC, project_id ASC, view_id ASC, instance_id ASC, incarnation ASC, entity_id ASC
         LIMIT 10",
    );
    assert!(
        view_plan.contains("view_entities_by_eligibility"),
        "unexpected view scan plan: {view_plan}"
    );
    assert!(
        !view_plan.contains("TEMP B-TREE"),
        "view scan used temp sort: {view_plan}"
    );

    let failed_src_plan = explain(
        "SELECT project_id, entity_type, entity_id, eligible_at, pending_since
         FROM source_entities
         WHERE failed = 1 AND project_id = 'shop'
         ORDER BY eligible_at ASC
         LIMIT 10",
    );
    assert!(
        failed_src_plan.contains("source_entities_by_failed"),
        "unexpected failed source plan: {failed_src_plan}"
    );

    let failed_view_plan = explain(
        "SELECT project_id, view_id, instance_id, incarnation, entity_id, eligible_at, pending_since
         FROM view_entities
         WHERE failed = 1 AND project_id = 'shop' AND view_id = 'Product'
         ORDER BY eligible_at ASC
         LIMIT 10",
    );
    assert!(
        failed_view_plan.contains("view_entities_by_failed"),
        "unexpected failed view plan: {failed_view_plan}"
    );
}
