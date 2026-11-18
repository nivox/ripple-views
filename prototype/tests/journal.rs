use ripple_views::{
    Configuration, Error, Journal, JournalEntry, JournalEvent, JournalPage,
    MAX_JOURNAL_BATCH_BYTES, MAX_JOURNAL_BATCH_ITEMS, Result,
    journal::{FileJournal, MAX_READ_BYTES, MAX_RECORD_BYTES, MemoryJournal},
};
use std::{
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn entry(id: &str) -> JournalEntry {
    JournalEntry {
        id: id.into(),
        event: JournalEvent::Initialized {
            storage_id: "database".into(),
            configuration: Configuration {
                rules: vec![],
                projects: vec![],
            },
        },
    }
}

async fn contract(journal: Arc<dyn Journal>) {
    assert!(journal.is_empty().await.unwrap());
    assert_eq!(journal.append(&entry("a")).await.unwrap(), 0);
    let second = journal.append(&entry("b")).await.unwrap();
    assert!(
        second > 1,
        "append returns byte offsets, not record numbers"
    );
    let first = journal.read(0, 1).await.unwrap();
    assert_eq!(first.entries, vec![entry("a")]);
    assert_eq!(first.next_offset, second);
    let second_page = journal.read(first.next_offset, 1).await.unwrap();
    assert_eq!(second_page.entries, vec![entry("b")]);
    let end = second_page.next_offset;
    let empty = journal.read(end, 10).await.unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.next_offset, end);
    assert!(journal.read(0, 0).await.unwrap().entries.is_empty());

    let mut handles = Vec::new();
    for index in 0..32 {
        let journal = journal.clone();
        handles.push(tokio::spawn(async move {
            let value = entry(&format!("parallel-{index}"));
            let offset = journal.append(&value).await.unwrap();
            (offset, value)
        }));
    }
    let mut appended = Vec::new();
    for handle in handles {
        appended.push(handle.await.unwrap());
    }
    appended.sort_by_key(|(offset, _)| *offset);
    assert_eq!(appended[0].0, end);
    let mut cursor = end;
    for (offset, value) in appended {
        assert_eq!(offset, cursor);
        let page = journal.read(cursor, 1).await.unwrap();
        assert_eq!(page.entries, vec![value]);
        assert!(page.next_offset > cursor);
        cursor = page.next_offset;
    }
    assert!(journal.read(cursor, 1).await.unwrap().entries.is_empty());
    assert_eq!(journal.len().await.unwrap(), 34);
    assert_eq!(journal.replay().await.unwrap().len(), 34);
}

#[tokio::test]
async fn file_contract_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.log");
    let journal = Arc::new(FileJournal::open(&path).await.unwrap());
    assert!(FileJournal::open(&path).await.is_err());
    contract(journal.clone()).await;
    drop(journal);
    let previous_end = std::fs::metadata(&path).unwrap().len();
    let reopened = FileJournal::open(&path).await.unwrap();
    assert_eq!(reopened.len().await.unwrap(), 34);
    assert_eq!(reopened.replay().await.unwrap().len(), 34);
    // Replay must not leave the writer pointing into old history.
    assert_eq!(
        reopened.append(&entry("new-tail")).await.unwrap(),
        previous_end
    );
    assert_eq!(reopened.len().await.unwrap(), 35);
}

#[tokio::test]
async fn memory_contract() {
    contract(Arc::new(MemoryJournal::default())).await;
}

#[tokio::test]
async fn incomplete_header_and_body_are_repaired() {
    for missing in [1, 8, 16, 24] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.log");
        let journal = FileJournal::open(&path).await.unwrap();
        journal.append(&entry("a")).await.unwrap();
        let committed_length = std::fs::metadata(&path).unwrap().len();
        journal.append(&entry("b")).await.unwrap();
        drop(journal);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        let full_length = file.metadata().unwrap().len();
        let remaining = if missing == 1 {
            3
        } else if missing == 8 {
            11
        } else {
            full_length - committed_length - missing
        };
        file.set_len(committed_length + remaining).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let reopened = FileJournal::open(&path).await.unwrap();
        assert_eq!(reopened.replay().await.unwrap(), vec![entry("a")]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), committed_length);
        assert_eq!(
            reopened.append(&entry("c")).await.unwrap(),
            committed_length
        );
        drop(reopened);
        assert_eq!(
            FileJournal::open(&path)
                .await
                .unwrap()
                .replay()
                .await
                .unwrap(),
            vec![entry("a"), entry("c")]
        );
    }
}

#[tokio::test]
async fn complete_corrupt_payload_and_header_fail_closed() {
    for offset in [0, 4, 8, 12, 20] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.log");
        let journal = FileJournal::open(&path).await.unwrap();
        journal.append(&entry("a")).await.unwrap();
        drop(journal);
        let length = std::fs::metadata(&path).unwrap().len();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        let mut byte = [0];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 1;
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_all().unwrap();
        drop(file);
        assert!(FileJournal::open(&path).await.is_err(), "offset {offset}");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), length);
    }
}

#[tokio::test]
async fn oversized_entry_is_rejected_without_changing_prefix() {
    let journal = MemoryJournal::default();
    assert!(
        journal
            .append(&entry(&"a".repeat(MAX_RECORD_BYTES)))
            .await
            .is_err()
    );
    assert!(journal.is_empty().await.unwrap());
}

#[tokio::test]
async fn malformed_complete_json_is_rejected_even_with_valid_checksums() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.log");
    let payload = b"invalid json";
    let mut frame = b"RVJ1".to_vec();
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&frame).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    frame.extend_from_slice(payload);
    std::fs::write(&path, &frame).unwrap();
    assert!(FileJournal::open(&path).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), frame);
}

#[test]
fn journal_subprocess_helper() {
    let Some(path) = std::env::var_os("RIPPLE_JOURNAL_CHILD_PATH") else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let journal = FileJournal::open(path).await.unwrap();
        journal.append(&entry("committed-in-child")).await.unwrap();
        std::process::exit(0);
    });
}

#[tokio::test]
async fn committed_entry_survives_process_exit_without_destructors() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.log");
    let child_path = path.clone();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "journal_subprocess_helper", "--nocapture"])
            .env("RIPPLE_JOURNAL_CHILD_PATH", child_path)
            .status()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(status.success());
    assert_eq!(
        FileJournal::open(&path)
            .await
            .unwrap()
            .replay()
            .await
            .unwrap(),
        vec![entry("committed-in-child")]
    );
}

#[tokio::test]
async fn byte_cursor_pages_survive_large_history_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("tasks.log");
    let journal = FileJournal::open(&path).await.unwrap();
    for index in 0..1_024 {
        journal
            .append(&JournalEntry {
                id: format!("settled-{index:05}"),
                event: JournalEvent::Reconciled {
                    task_id: format!("task-{index:05}"),
                },
            })
            .await
            .unwrap();
    }
    drop(journal);
    let reopened = FileJournal::open(&path).await.unwrap();
    assert_eq!(reopened.len().await.unwrap(), 1_024);
    let mut offset = 0;
    let mut records = 0;
    loop {
        let page = reopened.read(offset, 7).await.unwrap();
        if page.entries.is_empty() {
            break;
        }
        assert!(page.entries.len() <= 7);
        assert!(page.next_offset > offset);
        for value in &page.entries {
            assert_eq!(value.id, format!("settled-{records:05}"));
            records += 1;
        }
        offset = page.next_offset;
    }
    assert_eq!(records, 1_024);
    assert_eq!(offset, std::fs::metadata(&path).unwrap().len());
    assert_eq!(reopened.append(&entry("new-tail")).await.unwrap(), offset);
    drop(reopened);
    let last = FileJournal::open(&path)
        .await
        .unwrap()
        .read(offset, 1)
        .await
        .unwrap();
    assert_eq!(last.entries, vec![entry("new-tail")]);
}

#[tokio::test]
async fn large_reads_obey_the_serialized_byte_budget_on_both_adapters() {
    let directory = tempfile::tempdir().unwrap();
    let journals: Vec<Arc<dyn Journal>> = vec![
        Arc::new(MemoryJournal::default()),
        Arc::new(
            FileJournal::open(directory.path().join("large.log"))
                .await
                .unwrap(),
        ),
    ];
    for journal in journals {
        let mut final_offset = 0;
        for index in 0..3 {
            final_offset = journal
                .append(&JournalEntry {
                    id: format!("large-{index}"),
                    event: JournalEvent::Reconciled {
                        task_id: "x".repeat(3 * 1024 * 1024),
                    },
                })
                .await
                .unwrap();
        }
        let page = journal.read(0, usize::MAX).await.unwrap();
        assert_eq!(page.entries.len(), 2);
        let bytes: usize = page
            .entries
            .iter()
            .map(|entry| serde_json::to_vec(entry).unwrap().len())
            .sum();
        assert!(bytes <= MAX_READ_BYTES);
        assert_eq!(page.next_offset, final_offset);
        assert_eq!(
            journal
                .read(page.next_offset, usize::MAX)
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
        assert_eq!(journal.len().await.unwrap(), 3);
    }
}

#[tokio::test]
async fn raw_appends_do_not_offer_historical_id_deduplication() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("append.log");
    let journal = FileJournal::open(&path).await.unwrap();
    let value = entry("same-id");
    let first = journal.append(&value).await.unwrap();
    let second = journal.append(&value).await.unwrap();
    assert_eq!(first, 0);
    assert!(second > first);
    assert_eq!(journal.len().await.unwrap(), 2);
    drop(journal);
    let reopened = FileJournal::open(&path).await.unwrap();
    assert_eq!(reopened.replay().await.unwrap(), vec![value.clone(), value]);
    // Engine callers generate unique IDs and stop/recover on ambiguity instead
    // of issuing the second append shown here to exercise the raw contract.
}

#[tokio::test]
async fn corruption_in_old_history_is_validated_during_streaming_recovery() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("history.log");
    let journal = FileJournal::open(&path).await.unwrap();
    for index in 0..128 {
        journal
            .append(&entry(&format!("old-{index}")))
            .await
            .unwrap();
    }
    drop(journal);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.seek(SeekFrom::Start(20)).unwrap();
    file.write_all(b"!").unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert!(FileJournal::open(&path).await.is_err());
}

async fn batch_contract(journal: Arc<dyn Journal>) {
    assert!(journal.append_batch(&[]).await.unwrap().is_empty());
    let values: Vec<_> = (0..MAX_JOURNAL_BATCH_ITEMS)
        .map(|index| entry(&format!("batch-{index}")))
        .collect();
    let offsets = journal.append_batch(&values).await.unwrap();
    assert_eq!(offsets.len(), values.len());
    let mut expected_offset = 0;
    for (value, &offset) in values.iter().zip(&offsets) {
        assert_eq!(offset, expected_offset);
        let page = journal.read(offset, 1).await.unwrap();
        assert_eq!(page.entries, vec![value.clone()]);
        expected_offset = page.next_offset;
    }
    assert_eq!(journal.replay().await.unwrap(), values);
    assert_eq!(journal.len().await.unwrap(), MAX_JOURNAL_BATCH_ITEMS as u64);
    assert_eq!(
        journal.append(&entry("after-batch")).await.unwrap(),
        expected_offset
    );
}

#[tokio::test]
async fn native_batches_keep_separate_ordered_frames_and_physical_cursors() {
    batch_contract(Arc::new(MemoryJournal::default())).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("batches.log");
    let journal = Arc::new(FileJournal::open(&path).await.unwrap());
    batch_contract(journal.clone()).await;
    let metrics = journal.write_metrics().await.unwrap();
    assert_eq!(metrics.append_calls, 2);
    assert_eq!(
        metrics.sync_calls, 2,
        "one sync for 256 records, one for the trailing single append"
    );
    assert_eq!(metrics.entries_appended, 257);
    let cloned_metrics = journal.clone().write_metrics().await.unwrap();
    assert_eq!(cloned_metrics.sync_calls, metrics.sync_calls);
    drop(journal);
    let reopened = FileJournal::open(&path).await.unwrap();
    assert_eq!(reopened.len().await.unwrap(), 257);
    assert_eq!(
        reopened.write_metrics().await.unwrap().sync_calls,
        0,
        "per-open counters exclude startup syncs"
    );
}

async fn invalid_batches_preserve_prefix(journal: Arc<dyn Journal>) {
    journal
        .append(&entry("committed-before-invalid-batch"))
        .await
        .unwrap();
    let oversized_count = vec![entry("small"); MAX_JOURNAL_BATCH_ITEMS + 1];
    assert!(journal.append_batch(&oversized_count).await.is_err());
    let oversized_record = vec![entry("valid-first"), entry(&"x".repeat(MAX_RECORD_BYTES))];
    assert!(journal.append_batch(&oversized_record).await.is_err());
    let payload = "x".repeat(MAX_JOURNAL_BATCH_BYTES / 2);
    let oversized_payload = vec![
        JournalEntry {
            id: "big-first".into(),
            event: JournalEvent::Reconciled {
                task_id: payload.clone(),
            },
        },
        JournalEntry {
            id: "big-second".into(),
            event: JournalEvent::Reconciled { task_id: payload },
        },
    ];
    assert!(journal.append_batch(&oversized_payload).await.is_err());
    assert_eq!(journal.len().await.unwrap(), 1);
    assert_eq!(
        journal.replay().await.unwrap(),
        vec![entry("committed-before-invalid-batch")]
    );
    journal
        .append_batch(&[entry("valid-after-rejection")])
        .await
        .unwrap();
    assert_eq!(journal.len().await.unwrap(), 2);
}

#[tokio::test]
async fn native_batch_limits_are_validated_before_any_frame_is_appended() {
    invalid_batches_preserve_prefix(Arc::new(MemoryJournal::default())).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("validation.log");
    let journal = Arc::new(FileJournal::open(&path).await.unwrap());
    invalid_batches_preserve_prefix(journal.clone()).await;
    let metrics = journal.write_metrics().await.unwrap();
    assert_eq!(metrics.append_calls, 2);
    assert_eq!(metrics.entries_appended, 2);
    assert_eq!(metrics.sync_calls, 2);
    let before_empty = std::fs::metadata(&path).unwrap().len();
    journal.append_batch(&[]).await.unwrap();
    assert_eq!(journal.write_metrics().await.unwrap().sync_calls, 2);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), before_empty);
}

#[tokio::test]
async fn reopen_accepts_a_complete_prefix_of_a_torn_batch() {
    let directory = tempfile::tempdir().unwrap();
    for torn_header in [false, true] {
        let path = directory.path().join(format!("torn-{torn_header}.log"));
        let journal = FileJournal::open(&path).await.unwrap();
        journal.append(&entry("old-record")).await.unwrap();
        let values = vec![entry("batch-a"), entry("batch-b"), entry("batch-c")];
        let positions = journal.append_batch(&values).await.unwrap();
        let length = std::fs::metadata(&path).unwrap().len();
        drop(journal);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        let torn_length = if torn_header {
            positions[2] + 7
        } else {
            length - 9
        };
        file.set_len(torn_length).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let reopened = FileJournal::open(&path).await.unwrap();
        assert_eq!(
            reopened.replay().await.unwrap(),
            vec![entry("old-record"), values[0].clone(), values[1].clone()]
        );
        assert_eq!(std::fs::metadata(&path).unwrap().len(), positions[2]);
        assert_eq!(
            reopened
                .append_batch(&[entry("retry-fresh-id")])
                .await
                .unwrap(),
            vec![positions[2]]
        );
    }
}

async fn concurrent_batch_contract(journal: Arc<dyn Journal>) {
    let mut handles = Vec::new();
    for batch in 0..16 {
        let journal = journal.clone();
        handles.push(tokio::spawn(async move {
            let values: Vec<_> = (0..8)
                .map(|index| entry(&format!("batch-{batch}-entry-{index}")))
                .collect();
            let positions = journal.append_batch(&values).await.unwrap();
            (positions, values)
        }));
    }
    let mut batches = Vec::new();
    for handle in handles {
        batches.push(handle.await.unwrap());
    }
    batches.sort_by_key(|(positions, _)| positions[0]);
    let mut offset = 0;
    for (positions, values) in batches {
        assert_eq!(positions[0], offset);
        let page = journal.read(offset, values.len()).await.unwrap();
        assert_eq!(
            page.entries, values,
            "native batches do not interleave their frames"
        );
        for (position, value) in positions.iter().zip(&values) {
            assert_eq!(*position, offset);
            offset += 16 + serde_json::to_vec(value).unwrap().len() as u64;
        }
        assert_eq!(page.next_offset, offset);
    }
    assert_eq!(journal.len().await.unwrap(), 128);
}

#[tokio::test]
async fn native_batches_serialize_all_members_under_one_writer_lock() {
    concurrent_batch_contract(Arc::new(MemoryJournal::default())).await;
    let directory = tempfile::tempdir().unwrap();
    let journal = Arc::new(
        FileJournal::open(directory.path().join("parallel-batches.log"))
            .await
            .unwrap(),
    );
    concurrent_batch_contract(journal.clone()).await;
    let metrics = journal.write_metrics().await.unwrap();
    assert_eq!(metrics.sync_calls, 16);
    assert_eq!(metrics.entries_appended, 128);
}

struct LostFallbackAcknowledgement {
    inner: MemoryJournal,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl Journal for LostFallbackAcknowledgement {
    async fn append(&self, value: &JournalEntry) -> Result<u64> {
        let offset = self.inner.append(value).await?;
        if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(Error::Backend(
                "injected lost acknowledgement after durable append".into(),
            ));
        }
        Ok(offset)
    }
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}

#[tokio::test]
async fn default_batch_fallback_preserves_a_prefix_when_an_acknowledgement_is_lost() {
    let journal = LostFallbackAcknowledgement {
        inner: MemoryJournal::default(),
        calls: AtomicUsize::new(0),
    };
    let values = vec![entry("a"), entry("b"), entry("c")];
    assert!(journal.append_batch(&values).await.is_err());
    assert_eq!(journal.replay().await.unwrap(), values[..2]);
    // A failed batch has no rollback promise. Its caller must recover rather
    // than interpreting the error as proof that the second record was absent.
}
