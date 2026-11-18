//! Bounded independent opportunistic read/write combiners. Acceptance transfers ownership to the
//! writer; dropping a reply never cancels an accepted durable operation.
mod reads;
use crate::observations::{self, Context};
use crate::*;
use async_trait::async_trait;
use reads::ReadBatcher;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{mpsc, oneshot};

fn closed() -> Error {
    Error::Backend("batch writer is closed".into())
}
fn fenced() -> Error {
    Error::Backend("journal writer requires reopen after uncertain append".into())
}
fn capacity(value: usize) -> Result<()> {
    if value == 0 || value > 4096 || tokio::runtime::Handle::try_current().is_err() {
        return Err(Error::Invalid(
            "batch writer needs a Tokio runtime and queue capacity 1..=4096".into(),
        ));
    }
    Ok(())
}
#[derive(Clone)]
pub struct BatchedStore {
    inner: Arc<dyn CoordinationStore>,
    sender: mpsc::Sender<StoreCommand>,
    reader: ReadBatcher,
}
enum StoreCommand {
    Write(
        Vec<CasWrite>,
        usize,
        oneshot::Sender<Vec<CasOutcome>>,
        WriteTrace,
    ),
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}
struct WriteTrace {
    context: Context,
    entered_ns: u64,
    accepted_ns: u64,
}
impl BatchedStore {
    pub fn new(inner: Arc<dyn CoordinationStore>, queue_capacity: usize) -> Result<Self> {
        capacity(queue_capacity)?;
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let reader = ReadBatcher::new(inner.clone(), queue_capacity)?;
        tokio::spawn(store_writer(inner.clone(), receiver));
        Ok(Self {
            inner,
            sender,
            reader,
        })
    }
    pub async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(StoreCommand::Flush(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())?;
        self.reader.flush().await
    }
    /// Close and drain both accepted queues. Scans bypass them.
    pub async fn shutdown(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(StoreCommand::Shutdown(tx))
            .await
            .map_err(|_| closed())?;
        // Poll both shutdowns: neither lane waits for the other lane's I/O.
        let (write, read) = tokio::join!(
            async { rx.await.map_err(|_| closed()) },
            self.reader.shutdown()
        );
        write?;
        read
    }
}
#[async_trait]
impl CoordinationStore for BatchedStore {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.inner.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.reader.get(e).await
    }
    async fn multi_get(&self, entities: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
        self.reader.multi_get(entities).await
    }
    async fn compare_and_set(
        &self,
        expected: Option<&Version>,
        replacement: &EntityState,
    ) -> Result<bool> {
        let mut outcomes = self
            .compare_and_set_batch(&[CasWrite {
                expected: expected.cloned(),
                replacement: replacement.clone(),
            }])
            .await;
        match outcomes.remove(0) {
            CasOutcome::Applied => Ok(true),
            CasOutcome::Conflict => Ok(false),
            CasOutcome::Unknown(error) => Err(error),
        }
    }
    async fn compare_and_set_batch(&self, writes: &[CasWrite]) -> Vec<CasOutcome> {
        let failure = |reason: String| {
            writes
                .iter()
                .map(|_| CasOutcome::Unknown(Error::Backend(reason.clone())))
                .collect()
        };
        if let Err(error) = validate_cas_batch(writes) {
            return failure(error.to_string());
        }
        if writes.is_empty() {
            return Vec::new();
        }
        let bytes = match serde_json::to_vec(writes) {
            Ok(value) => value
                .len()
                .saturating_sub(2 + writes.len().saturating_sub(1)),
            Err(error) => return failure(error.to_string()),
        };
        let entered_ns = observations::active().map_or(0, |o| o.now());
        let permit = match self.sender.reserve().await {
            Ok(permit) => permit,
            Err(_) => return failure(closed().to_string()),
        };
        let (tx, rx) = oneshot::channel();
        permit.send(StoreCommand::Write(
            writes.to_vec(),
            bytes,
            tx,
            WriteTrace {
                context: observations::context(),
                entered_ns,
                accepted_ns: observations::active().map_or(0, |o| o.now()),
            },
        ));
        match rx.await {
            Ok(outcomes) => outcomes,
            Err(_) => failure(closed().to_string()),
        }
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.inner.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan(a, n).await
    }
    async fn pending_scan_upper_bound(&self) -> Result<Option<String>> {
        self.inner.pending_scan_upper_bound().await
    }
    async fn scan_upper_bound(&self) -> Result<Option<String>> {
        self.inner.scan_upper_bound().await
    }
    async fn scan_pending_by_age(
        &self,
        after: Option<&PendingAge>,
        limit: usize,
    ) -> Result<Vec<EntityState>> {
        self.inner.scan_pending_by_age(after, limit).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.inner.scan_pending(a, n).await
    }
}
async fn store_writer(inner: Arc<dyn CoordinationStore>, mut rx: mpsc::Receiver<StoreCommand>) {
    let mut carry = None;
    let mut shutdown = Vec::new();
    loop {
        let command = if let Some(command) = carry.take() {
            command
        } else {
            match rx.recv().await {
                Some(command) => command,
                None => break,
            }
        };
        let (mut writes, mut bytes, first, trace) = match command {
            StoreCommand::Write(writes, bytes, reply, trace) => (writes, bytes, reply, trace),
            StoreCommand::Flush(reply) => {
                let _ = reply.send(());
                continue;
            }
            StoreCommand::Shutdown(reply) => {
                rx.close();
                shutdown.push(reply);
                continue;
            }
        };
        let mut traces = vec![trace];
        let mut replies = vec![(writes.len(), first)];
        let mut keys: BTreeSet<_> = writes
            .iter()
            .map(|write| write.replacement.entity.clone())
            .collect();
        while let Ok(command) = rx.try_recv() {
            match command {
                StoreCommand::Write(next, size, reply, trace)
                    if writes.len() + next.len() <= MAX_CAS_BATCH_ITEMS
                        && bytes.saturating_add(size) <= MAX_CAS_BATCH_BYTES
                        && next
                            .iter()
                            .all(|write| !keys.contains(&write.replacement.entity)) =>
                {
                    keys.extend(next.iter().map(|write| write.replacement.entity.clone()));
                    bytes += size;
                    replies.push((next.len(), reply));
                    traces.push(trace);
                    writes.extend(next);
                }
                command => {
                    carry = Some(command);
                    break;
                }
            }
        }
        let batch_id = observations::next_id();
        let started_ns = observations::active().map_or(0, |o| o.now());
        let sampled = observations::active().is_some_and(|o| {
            o.sampled(batch_id)
                || writes
                    .iter()
                    .any(|w| o.entity_sampled(&w.replacement.entity))
        });
        let outcomes = observations::scope(
            Context {
                write_batch: batch_id,
                sampled,
                ..Default::default()
            },
            inner.compare_and_set_batch(&writes),
        )
        .await;
        if let Some(o) = observations::active() {
            o.count("writer_batches", 1);
            o.count("writer_batch_items", writes.len() as u64);
            for t in &traces {
                o.span("writer_queue_ns", started_ns - t.entered_ns);
            }
            o.event("writer_batch",sampled||o.now()-started_ns>=50_000_000,||serde_json::json!({
                "batch":batch_id,"lane":"write","start_ns":started_ns,"end_ns":o.now(),"items":writes.len(),
                "requests":traces.iter().map(|t|serde_json::json!({"context":t.context,"entered_ns":t.entered_ns,"accepted_ns":t.accepted_ns})).collect::<Vec<_>>(),
                "entities":writes.iter().map(|w|&w.replacement.entity).collect::<Vec<_>>()}));
        }
        let mut outcomes = if outcomes.len() == writes.len() {
            outcomes
        } else {
            writes
                .iter()
                .map(|_| {
                    CasOutcome::Unknown(Error::Backend(
                        "backend returned incomplete CAS outcomes".into(),
                    ))
                })
                .collect()
        }
        .into_iter();
        for (length, reply) in replies {
            let _ = reply.send(outcomes.by_ref().take(length).collect());
        }
    }
    drop(inner);
    for reply in shutdown {
        let _ = reply.send(());
    }
}

#[derive(Clone)]
pub struct BatchedJournal {
    inner: Arc<dyn Journal>,
    sender: mpsc::Sender<JournalCommand>,
    poisoned: Arc<AtomicBool>,
}
enum JournalCommand {
    Append(Vec<JournalEntry>, usize, oneshot::Sender<Result<Vec<u64>>>),
    Flush(oneshot::Sender<Result<()>>),
    Shutdown(oneshot::Sender<()>),
}
impl BatchedJournal {
    pub fn new(inner: Arc<dyn Journal>, queue_capacity: usize) -> Result<Self> {
        capacity(queue_capacity)?;
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let poisoned = Arc::new(AtomicBool::new(false));
        tokio::spawn(journal_writer(inner.clone(), receiver, poisoned.clone()));
        Ok(Self {
            inner,
            sender,
            poisoned,
        })
    }
    pub async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(JournalCommand::Flush(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())?
    }
    pub async fn shutdown(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(JournalCommand::Shutdown(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())
    }
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::SeqCst)
    }
}
#[async_trait]
impl Journal for BatchedJournal {
    async fn append(&self, entry: &JournalEntry) -> Result<u64> {
        Ok(self.append_batch(std::slice::from_ref(entry)).await?[0])
    }
    async fn append_batch(&self, entries: &[JournalEntry]) -> Result<Vec<u64>> {
        validate_journal_batch(entries)?;
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        if self.is_poisoned() {
            return Err(fenced());
        }
        let bytes = serde_json::to_vec(entries)?
            .len()
            .saturating_sub(2 + entries.len().saturating_sub(1));
        let permit = self.sender.reserve().await.map_err(|_| closed())?;
        let (tx, rx) = oneshot::channel();
        permit.send(JournalCommand::Append(entries.to_vec(), bytes, tx));
        rx.await.map_err(|_| closed())?
    }
    async fn read(&self, from: u64, limit: usize) -> Result<JournalPage> {
        self.inner.read(from, limit).await
    }
    async fn len(&self) -> Result<u64> {
        self.inner.len().await
    }
}
async fn journal_writer(
    inner: Arc<dyn Journal>,
    mut rx: mpsc::Receiver<JournalCommand>,
    poisoned: Arc<AtomicBool>,
) {
    let mut carry = None;
    let mut shutdown = Vec::new();
    loop {
        let command = if let Some(command) = carry.take() {
            command
        } else {
            match rx.recv().await {
                Some(command) => command,
                None => break,
            }
        };
        let (mut entries, mut bytes, first) = match command {
            JournalCommand::Append(entries, bytes, reply) => (entries, bytes, reply),
            JournalCommand::Flush(reply) => {
                let _ = reply.send(if poisoned.load(Ordering::SeqCst) {
                    Err(fenced())
                } else {
                    Ok(())
                });
                continue;
            }
            JournalCommand::Shutdown(reply) => {
                rx.close();
                shutdown.push(reply);
                continue;
            }
        };
        let mut replies = vec![(entries.len(), first)];
        while let Ok(command) = rx.try_recv() {
            match command {
                JournalCommand::Append(next, size, reply)
                    if entries.len() + next.len() <= MAX_JOURNAL_BATCH_ITEMS
                        && bytes.saturating_add(size) <= MAX_JOURNAL_BATCH_BYTES =>
                {
                    bytes += size;
                    replies.push((next.len(), reply));
                    entries.extend(next);
                }
                command => {
                    carry = Some(command);
                    break;
                }
            }
        }
        let result = if poisoned.load(Ordering::SeqCst) {
            Err(fenced())
        } else {
            inner.append_batch(&entries).await
        };
        let result = result.and_then(|positions| {
            if positions.len() != entries.len()
                || positions.windows(2).any(|pair| pair[0] >= pair[1])
            {
                Err(Error::Backend("invalid journal batch offsets".into()))
            } else {
                Ok(positions)
            }
        });
        match result {
            Ok(positions) => {
                let mut positions = positions.into_iter();
                for (length, reply) in replies {
                    let _ = reply.send(Ok(positions.by_ref().take(length).collect()));
                }
            }
            Err(error) => {
                poisoned.store(true, Ordering::SeqCst);
                let message = format!("journal writer requires reopen: {error}");
                for (_, reply) in replies {
                    let _ = reply.send(Err(Error::Backend(message.clone())));
                }
            }
        }
    }
    drop(inner);
    for reply in shutdown {
        let _ = reply.send(());
    }
}
