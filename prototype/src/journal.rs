//! Exclusive local append journal with checksummed frames and sequential replay.
//!
//! The file adapter keeps only its handle, physical end, record count, and health
//! in memory. Startup validates complete frames and repairs an incomplete tail;
//! replay follows byte offsets without historical lookup or deduplication indices.
use crate::{
    Error, Journal, JournalEntry, JournalPage, MAX_JOURNAL_BATCH_BYTES, MAX_JOURNAL_BATCH_ITEMS,
    Result,
};
use async_trait::async_trait;
use fs2::FileExt;
use std::{
    fs::{File, OpenOptions},
    io::{Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub const MAX_RECORD_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_READ_BYTES: usize = MAX_RECORD_BYTES;
const HEADER_BYTES: usize = 16;
const MAGIC: &[u8; 4] = b"RVJ1";

/// Per-open-instance append diagnostics, shared by clones. Startup and tail
/// repair synchronization are excluded. These count calls, not storage-device
/// flushes or filesystem durability guarantees.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct JournalWriteMetrics {
    /// Validated nonempty append/batch attempts that reached the healthy writer.
    pub append_calls: u64,
    /// Records whose append synchronization completed successfully.
    pub entries_appended: u64,
    /// Attempted append sync_all calls, including a sync which returned an error.
    pub sync_calls: u64,
}

struct FileState {
    // This exact handle retains the exclusive process lock.
    file: File,
    end: u64,
    records: u64,
    poisoned: bool,
    write_metrics: JournalWriteMetrics,
}

#[derive(Clone)]
pub struct FileJournal {
    state: Arc<Mutex<FileState>>,
}

impl FileJournal {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || Self::open_blocking(path)).await?
    }

    /// Snapshot counters even after an uncertain append has poisoned the writer.
    pub async fn write_metrics(&self) -> Result<JournalWriteMetrics> {
        let shared = self.state.clone();
        tokio::task::spawn_blocking(move || {
            Ok(shared
                .lock()
                .map_err(|_| Error::Backend("journal mutex poisoned".into()))?
                .write_metrics)
        })
        .await?
    }

    fn open_blocking(path: PathBuf) -> Result<Self> {
        let mut file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                OpenOptions::new().read(true).write(true).open(&path)?
            }
            Err(error) => return Err(error.into()),
        };
        file.try_lock_exclusive().map_err(|error| {
            Error::Backend(format!(
                "cannot exclusively lock journal {}: {error}",
                path.display()
            ))
        })?;
        // Synchronize on reopen too: another opener may have created the file
        // before we acquired its lock, or its creator may have exited abruptly.
        file.sync_all()?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
        let (end, records) = validate_prefix(&mut file)?;
        Ok(Self {
            state: Arc::new(Mutex::new(FileState {
                file,
                end,
                records,
                poisoned: false,
                write_metrics: JournalWriteMetrics::default(),
            })),
        })
    }
}

fn encode_frame(entry: &JournalEntry) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(entry)?;
    if payload.len() > MAX_RECORD_BYTES {
        return Err(Error::Invalid(format!(
            "journal payload exceeds {MAX_RECORD_BYTES} bytes"
        )));
    }
    let mut frame = Vec::with_capacity(HEADER_BYTES + payload.len());
    frame.extend_from_slice(MAGIC);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&frame).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    Ok(frame)
}

struct EncodedBatch {
    bytes: Vec<u8>,
    /// Relative frame boundaries; converted to physical cursors while locked.
    offsets: Vec<u64>,
}

/// Validate the complete request before acquiring the writer or changing its
/// file. The bounded payload budget excludes the small per-frame headers.
fn encode_batch(entries: &[JournalEntry]) -> Result<EncodedBatch> {
    if entries.len() > MAX_JOURNAL_BATCH_ITEMS {
        return Err(Error::Invalid(format!(
            "journal batch exceeds {MAX_JOURNAL_BATCH_ITEMS} entries"
        )));
    }
    let mut batch = EncodedBatch {
        bytes: Vec::new(),
        offsets: Vec::with_capacity(entries.len()),
    };
    let mut payload_bytes = 0;
    for entry in entries {
        let frame = encode_frame(entry)?;
        payload_bytes += frame.len() - HEADER_BYTES;
        if payload_bytes > MAX_JOURNAL_BATCH_BYTES {
            return Err(Error::Invalid(format!(
                "journal batch payload exceeds {MAX_JOURNAL_BATCH_BYTES} bytes"
            )));
        }
        batch.offsets.push(batch.bytes.len() as u64);
        batch.bytes.extend_from_slice(&frame);
    }
    Ok(batch)
}

struct Frame {
    entry: JournalEntry,
    payload_bytes: usize,
    next_offset: u64,
}

/// None means an incomplete trailing frame. Complete invalid frames fail closed.
fn read_frame(reader: &mut impl Read, offset: u64, end: u64) -> Result<Option<Frame>> {
    if end.saturating_sub(offset) < HEADER_BYTES as u64 {
        return Ok(None);
    }
    let mut header = [0_u8; HEADER_BYTES];
    reader.read_exact(&mut header)?;
    if &header[..4] != MAGIC {
        return Err(Error::Invalid(format!(
            "invalid journal frame magic at byte {offset}"
        )));
    }
    let payload_bytes = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    let header_checksum = u32::from_le_bytes(header[8..12].try_into().unwrap());
    if crc32fast::hash(&header[..8]) != header_checksum || payload_bytes > MAX_RECORD_BYTES {
        return Err(Error::Invalid(format!(
            "corrupt journal frame header at byte {offset}"
        )));
    }
    if end - offset - (HEADER_BYTES as u64) < payload_bytes as u64 {
        return Ok(None);
    }
    let mut payload = vec![0; payload_bytes];
    reader.read_exact(&mut payload)?;
    let expected_checksum = u32::from_le_bytes(header[12..16].try_into().unwrap());
    if crc32fast::hash(&payload) != expected_checksum {
        return Err(Error::Invalid(format!(
            "corrupt journal payload at byte {offset}"
        )));
    }
    Ok(Some(Frame {
        entry: serde_json::from_slice(&payload)?,
        payload_bytes,
        next_offset: offset + HEADER_BYTES as u64 + payload_bytes as u64,
    }))
}

fn validate_prefix(file: &mut File) -> Result<(u64, u64)> {
    let file_end = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;
    let mut offset = 0;
    let mut records = 0;
    while offset < file_end {
        let Some(frame) = read_frame(file, offset, file_end)? else {
            file.set_len(offset)?;
            file.sync_all()?;
            break;
        };
        offset = frame.next_offset;
        records += 1;
    }
    file.seek(SeekFrom::Start(offset))?;
    Ok((offset, records))
}

fn read_page(
    reader: &mut (impl Read + Seek),
    from: u64,
    end: u64,
    limit: usize,
) -> Result<JournalPage> {
    if from > end {
        return Err(Error::Invalid(
            "journal cursor is beyond the committed end".into(),
        ));
    }
    let mut page = JournalPage {
        entries: Vec::new(),
        next_offset: from,
    };
    // One seek per replay page, then read adjacent frames in physical order.
    reader.seek(SeekFrom::Start(from))?;
    let mut bytes = 0;
    while page.next_offset < end && page.entries.len() < limit {
        let frame = read_frame(reader, page.next_offset, end)?
            .ok_or_else(|| Error::Invalid("committed journal frame is incomplete".into()))?;
        if !page.entries.is_empty() && bytes + frame.payload_bytes > MAX_READ_BYTES {
            break;
        }
        bytes += frame.payload_bytes;
        page.next_offset = frame.next_offset;
        page.entries.push(frame.entry);
    }
    Ok(page)
}

fn ensure_healthy(state: &FileState) -> Result<()> {
    if state.poisoned {
        Err(Error::Backend(
            "ambiguous journal operation: reopen before continuing".into(),
        ))
    } else {
        Ok(())
    }
}

#[async_trait]
impl Journal for FileJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        Ok(self
            .append_batch(std::slice::from_ref(entry))
            .await?
            .into_iter()
            .next()
            .expect("one-entry batch has one offset"))
    }

    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        let batch = encode_batch(entries)?;
        if batch.offsets.is_empty() {
            return Ok(Vec::new());
        }
        let shared = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = shared
                .lock()
                .map_err(|_| Error::Backend("journal mutex poisoned".into()))?;
            ensure_healthy(&state)?;
            let offset = state.end;
            let end = offset
                .checked_add(batch.bytes.len() as u64)
                .ok_or_else(|| Error::Invalid("journal byte position exhausted".into()))?;
            let records = state
                .records
                .checked_add(batch.offsets.len() as u64)
                .ok_or_else(|| Error::Invalid("journal record count exhausted".into()))?;
            let positions = batch
                .offsets
                .iter()
                .map(|relative| offset + relative)
                .collect();
            state.write_metrics.append_calls = state.write_metrics.append_calls.saturating_add(1);
            let result = (|| {
                // Replay seeks in the same handle. Always restore the known end.
                state.file.seek(SeekFrom::Start(offset))?;
                state.file.write_all(&batch.bytes)?;
                state.write_metrics.sync_calls = state.write_metrics.sync_calls.saturating_add(1);
                state.file.sync_all()?;
                state.end = end;
                state.records = records;
                state.write_metrics.entries_appended = state
                    .write_metrics
                    .entries_appended
                    .saturating_add(batch.offsets.len() as u64);
                Ok(positions)
            })();
            if result.is_err() {
                state.poisoned = true;
            }
            result
        })
        .await?
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        let shared = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = shared
                .lock()
                .map_err(|_| Error::Backend("journal mutex poisoned".into()))?;
            ensure_healthy(&state)?;
            let end = state.end;
            let result = read_page(&mut state.file, from, end, limit);
            if result.is_err() {
                state.poisoned = true;
            }
            result
        })
        .await?
    }

    async fn len(&self) -> Result<u64> {
        let shared = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let state = shared
                .lock()
                .map_err(|_| Error::Backend("journal mutex poisoned".into()))?;
            ensure_healthy(&state)?;
            Ok(state.records)
        })
        .await?
    }
}

#[derive(Default)]
struct MemoryState {
    bytes: Vec<u8>,
    records: u64,
}

/// Ephemeral framed bytes with the same physical cursor and append semantics.
#[derive(Clone, Default)]
pub struct MemoryJournal {
    state: Arc<Mutex<MemoryState>>,
}

#[async_trait]
impl Journal for MemoryJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        Ok(self
            .append_batch(std::slice::from_ref(entry))
            .await?
            .into_iter()
            .next()
            .expect("one-entry batch has one offset"))
    }

    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        let batch = encode_batch(entries)?;
        if batch.offsets.is_empty() {
            return Ok(Vec::new());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Backend("journal mutex poisoned".into()))?;
        let offset = state.bytes.len() as u64;
        let records = state
            .records
            .checked_add(batch.offsets.len() as u64)
            .ok_or_else(|| Error::Invalid("journal record count exhausted".into()))?;
        let positions = batch
            .offsets
            .iter()
            .map(|relative| offset + relative)
            .collect();
        state.bytes.extend_from_slice(&batch.bytes);
        state.records = records;
        Ok(positions)
    }

    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::Backend("journal mutex poisoned".into()))?;
        read_page(
            &mut Cursor::new(&state.bytes),
            from,
            state.bytes.len() as u64,
            limit,
        )
    }

    async fn len(&self) -> Result<u64> {
        Ok(self
            .state
            .lock()
            .map_err(|_| Error::Backend("journal mutex poisoned".into()))?
            .records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JournalEvent;

    #[tokio::test]
    async fn failed_batch_write_poison_requires_reopen_and_retains_old_prefix() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("write-failure.log");
        let journal = FileJournal::open(&path).await?;
        let entry = JournalEntry {
            id: "before-failure".into(),
            event: JournalEvent::Reconciled {
                task_id: "t".into(),
            },
        };
        journal.append(&entry).await?;
        // A real OS write failure, without relying on a full disk or a specific
        // filesystem: replace this private test writer with a read-only handle.
        journal.state.lock().unwrap().file = File::open(&path)?;
        assert!(
            journal
                .append_batch(std::slice::from_ref(&entry))
                .await
                .is_err()
        );
        assert!(journal.len().await.is_err());
        assert!(journal.read(0, 1).await.is_err());
        assert!(journal.append(&entry).await.is_err());
        let metrics = journal.write_metrics().await?;
        assert_eq!(metrics.append_calls, 2);
        assert_eq!(metrics.entries_appended, 1);
        assert_eq!(metrics.sync_calls, 1);
        drop(journal);
        let reopened = FileJournal::open(&path).await?;
        assert_eq!(reopened.replay().await?, vec![entry]);
        Ok(())
    }
}
