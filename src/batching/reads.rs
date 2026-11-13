//! Independent bounded point-read combiner. No cache or cross-request snapshot.
use super::capacity;
fn closed() -> Error {
    Error::Backend("batch reader is closed".into())
}
use crate::*;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

type Reply = oneshot::Sender<Result<Vec<Option<EntityState>>>>;
struct Request {
    keys: Vec<EntityRef>,
    scalar: bool,
    reply: Reply,
}
enum Command {
    Read(Request),
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}
#[derive(Clone)]
pub(super) struct ReadBatcher {
    sender: mpsc::Sender<Command>,
}
impl ReadBatcher {
    pub(super) fn new(inner: Arc<dyn CoordinationStore>, queue_capacity: usize) -> Result<Self> {
        capacity(queue_capacity)?;
        let (sender, receiver) = mpsc::channel(queue_capacity);
        tokio::spawn(reader(inner, receiver));
        Ok(Self { sender })
    }
    pub(super) async fn get(&self, entity: &EntityRef) -> Result<Option<EntityState>> {
        let mut records = self.submit(std::slice::from_ref(entity), true).await?;
        Ok(records.remove(0))
    }
    pub(super) async fn multi_get(
        &self,
        entities: &[EntityRef],
    ) -> Result<Vec<Option<EntityState>>> {
        validate_multi_get(entities)?;
        if entities.is_empty() {
            return Ok(vec![]);
        }
        self.submit(entities, false).await
    }
    async fn submit(&self, keys: &[EntityRef], scalar: bool) -> Result<Vec<Option<EntityState>>> {
        let permit = self.sender.reserve().await.map_err(|_| closed())?;
        let (reply, receiver) = oneshot::channel();
        permit.send(Command::Read(Request {
            keys: keys.to_vec(),
            scalar,
            reply,
        }));
        receiver.await.map_err(|_| closed())?
    }
    pub(super) async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(Command::Flush(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())
    }
    pub(super) async fn shutdown(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send(Command::Shutdown(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())
    }
}
fn key_bytes(keys: &[EntityRef]) -> usize {
    keys.iter()
        .fold(0usize, |bytes, key| bytes.saturating_add(key.key().len()))
}
fn validate_response(keys: &[EntityRef], records: &[Option<EntityState>]) -> Result<()> {
    if records.len() != keys.len() {
        return Err(Error::Backend(
            "backend returned incomplete read outcomes".into(),
        ));
    }
    let mut bytes = 0usize;
    for (key, record) in keys.iter().zip(records) {
        if let Some(record) = record {
            if &record.entity != key {
                return Err(Error::Backend(
                    "backend returned a record for the wrong read key".into(),
                ));
            }
            bytes = bytes.saturating_add(serde_json::to_vec(record)?.len());
            if bytes > MAX_GET_BATCH_BYTES {
                return Err(Error::ReadBatchTooLarge);
            }
        }
    }
    Ok(())
}
async fn dispatch(inner: &dyn CoordinationStore, requests: Vec<Request>) {
    // Split only at caller boundaries: an oversized/erroring caller must not
    // poison siblings or turn a failed authoritative read into absence.
    let mut pending = vec![requests];
    while let Some(mut group) = pending.pop() {
        let keys: Vec<_> = group.iter().flat_map(|r| r.keys.iter().cloned()).collect();
        if group.len() == 1 && group[0].scalar {
            let request = group.pop().unwrap();
            let result = inner.get(&request.keys[0]).await.and_then(|record| {
                if record.as_ref().is_some_and(|r| r.entity != request.keys[0]) {
                    Err(Error::Backend(
                        "backend returned a record for the wrong read key".into(),
                    ))
                } else {
                    Ok(vec![record])
                }
            });
            let _ = request.reply.send(result);
            continue;
        }
        let result = match inner.multi_get(&keys).await {
            Ok(records) => validate_response(&keys, &records).map(|()| records),
            Err(error) => Err(error),
        };
        match result {
            Ok(records) => {
                let mut records = records.into_iter();
                for request in group {
                    let _ = request
                        .reply
                        .send(Ok(records.by_ref().take(request.keys.len()).collect()));
                }
            }
            Err(error) if group.len() == 1 => {
                let _ = group.pop().unwrap().reply.send(Err(error));
            }
            Err(_) => {
                let right = group.split_off(group.len() / 2);
                pending.push(right);
                pending.push(group);
            }
        }
    }
}
async fn reader(inner: Arc<dyn CoordinationStore>, mut receiver: mpsc::Receiver<Command>) {
    let mut carry = None;
    let mut shutdown = vec![];
    loop {
        let command = match carry.take() {
            Some(command) => command,
            None => match receiver.recv().await {
                Some(command) => command,
                None => break,
            },
        };
        let first = match command {
            Command::Read(request) => request,
            Command::Flush(reply) => {
                let _ = reply.send(());
                continue;
            }
            Command::Shutdown(reply) => {
                receiver.close();
                shutdown.push(reply);
                continue;
            }
        };
        let mut count = first.keys.len();
        let mut bytes = key_bytes(&first.keys);
        let mut requests = vec![first];
        while let Ok(command) = receiver.try_recv() {
            match command {
                Command::Read(request)
                    if count + request.keys.len() <= MAX_GET_BATCH_ITEMS
                        && bytes.saturating_add(key_bytes(&request.keys))
                            <= MAX_GET_BATCH_BYTES =>
                {
                    count += request.keys.len();
                    bytes = bytes.saturating_add(key_bytes(&request.keys));
                    requests.push(request);
                }
                command => {
                    carry = Some(command);
                    break;
                }
            }
        }
        dispatch(inner.as_ref(), requests).await;
    }
    for reply in shutdown {
        let _ = reply.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{scenario::commerce_entity, storage::SqliteStore};
    use async_trait::async_trait;
    use std::sync::Mutex;

    struct Probe {
        store: SqliteStore,
        calls: Mutex<Vec<(bool, Vec<EntityRef>)>>,
    }
    fn record(id: &str) -> EntityState {
        EntityState {
            entity: commerce_entity("Product", id),
            version: Version {
                lifetime: "life".into(),
                sequence: 1,
            },
            metadata: Metadata::new(),
            impacts: Default::default(),
            refreshes: Default::default(),
        }
    }
    impl Probe {
        async fn new() -> Arc<Self> {
            Arc::new(Self {
                store: SqliteStore::memory().await.unwrap(),
                calls: Mutex::new(vec![]),
            })
        }
    }
    #[async_trait]
    impl CoordinationStore for Probe {
        async fn initialize(&self, c: &Configuration) -> Result<String> {
            self.store.initialize(c).await
        }
        async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
            self.calls.lock().unwrap().push((false, vec![e.clone()]));
            if e.entity_id == "bad" {
                return Err(Error::Backend("injected read error".into()));
            }
            self.store.get(e).await
        }
        async fn multi_get(&self, keys: &[EntityRef]) -> Result<Vec<Option<EntityState>>> {
            self.calls.lock().unwrap().push((true, keys.to_vec()));
            if keys.iter().any(|e| e.entity_id == "bad") {
                return Err(Error::Backend("injected read error".into()));
            }
            if keys.iter().any(|e| e.entity_id == "malformed") {
                return Ok(vec![]);
            }
            self.store.multi_get(keys).await
        }
        async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
            self.store.compare_and_set(v, s).await
        }
        async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
            self.store.delete(e, v).await
        }
        async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
            self.store.scan(a, n).await
        }
        async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
            self.store.scan_pending(a, n).await
        }
    }
    async fn queued(
        probe: Arc<Probe>,
        requests: Vec<(Vec<EntityRef>, bool)>,
    ) -> (
        ReadBatcher,
        Vec<oneshot::Receiver<Result<Vec<Option<EntityState>>>>>,
    ) {
        let (sender, receiver) = mpsc::channel(512);
        let mut replies = vec![];
        // Prequeue before starting the worker: grouping is deterministic without sleeps.
        for (keys, scalar) in requests {
            let (reply, rx) = oneshot::channel();
            sender
                .send(Command::Read(Request {
                    keys,
                    scalar,
                    reply,
                }))
                .await
                .unwrap();
            replies.push(rx);
        }
        tokio::spawn(reader(probe, receiver));
        (ReadBatcher { sender }, replies)
    }
    #[tokio::test]
    async fn groups_scalar_and_bulk_reads_preserving_duplicates_missing_and_cancelled_offsets() {
        let probe = Probe::new().await;
        let a = record("a");
        let b = record("b");
        let missing = record("missing").entity;
        probe.store.compare_and_set(None, &a).await.unwrap();
        probe.store.compare_and_set(None, &b).await.unwrap();
        let (batcher, mut replies) = queued(
            probe.clone(),
            vec![
                (vec![a.entity.clone()], true),
                (
                    vec![
                        a.entity.clone(),
                        missing,
                        a.entity.clone(),
                        b.entity.clone(),
                    ],
                    false,
                ),
                (vec![b.entity.clone()], true),
            ],
        )
        .await;
        drop(replies.remove(0));
        assert_eq!(
            replies.remove(0).await.unwrap().unwrap(),
            vec![Some(a.clone()), None, Some(a), Some(b.clone())]
        );
        assert_eq!(replies.remove(0).await.unwrap().unwrap(), vec![Some(b)]);
        batcher.flush().await.unwrap();
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(multi, k)| (*multi, k.len()))
                .collect::<Vec<_>>(),
            vec![(true, 6)]
        );
        batcher.shutdown().await.unwrap();
        assert!(batcher.get(&record("a").entity).await.is_err());
    }
    #[tokio::test]
    async fn backend_errors_and_malformed_replies_are_isolated_without_false_absence() {
        let probe = Probe::new().await;
        let a = record("a");
        probe.store.compare_and_set(None, &a).await.unwrap();
        let (batcher, replies) = queued(
            probe,
            vec![
                (vec![a.entity.clone()], true),
                (vec![record("bad").entity], false),
                (vec![a.entity.clone()], true),
                (vec![record("malformed").entity], false),
            ],
        )
        .await;
        for (index, reply) in replies.into_iter().enumerate() {
            let result = reply.await.unwrap();
            if index % 2 == 0 {
                assert_eq!(result.unwrap(), vec![Some(a.clone())]);
            } else {
                assert!(matches!(result, Err(Error::Backend(_))));
            }
        }
        batcher.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn response_budgets_split_callers_and_preserve_unbounded_scalar_get() {
        let probe = Probe::new().await;
        let mut a = record("a");
        let mut b = record("b");
        let mut huge = record("huge");
        for (state, size) in [
            (&mut a, 5 * 1024 * 1024),
            (&mut b, 5 * 1024 * 1024),
            (&mut huge, 9 * 1024 * 1024),
        ] {
            state
                .metadata
                .insert("payload".into(), ["x".repeat(size)].into());
            probe.store.compare_and_set(None, state).await.unwrap();
        }
        let (batcher, replies) = queued(
            probe.clone(),
            vec![
                (vec![a.entity.clone()], true),
                (vec![b.entity.clone()], true),
                (vec![a.entity.clone(), b.entity.clone()], false),
                (vec![huge.entity.clone()], true),
                (vec![huge.entity.clone()], false),
            ],
        )
        .await;
        for (index, reply) in replies.into_iter().enumerate() {
            let result = reply.await.unwrap();
            match index {
                0 => assert_eq!(result.unwrap(), vec![Some(a.clone())]),
                1 => assert_eq!(result.unwrap(), vec![Some(b.clone())]),
                3 => assert_eq!(result.unwrap(), vec![Some(huge.clone())]),
                _ => assert!(matches!(result, Err(Error::ReadBatchTooLarge))),
            }
        }
        batcher.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn physical_batches_respect_key_count_and_input_bytes() {
        let probe = Probe::new().await;
        let requests = (0..257)
            .map(|i| (vec![record(&format!("{i}")).entity], true))
            .collect();
        let (batcher, replies) = queued(probe.clone(), requests).await;
        for reply in replies {
            assert_eq!(reply.await.unwrap().unwrap(), vec![None]);
        }
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(_, k)| k.len())
                .collect::<Vec<_>>(),
            vec![256, 1]
        );
        assert!(
            batcher
                .multi_get(&vec![record("x").entity; 257])
                .await
                .is_err()
        );
        batcher.shutdown().await.unwrap();
        let probe = Probe::new().await;
        let large = record(&"k".repeat(4 * 1024 * 1024)).entity;
        let (batcher, replies) = queued(
            probe.clone(),
            vec![(vec![large.clone()], true), (vec![large], true)],
        )
        .await;
        for reply in replies {
            assert_eq!(reply.await.unwrap().unwrap(), vec![None]);
        }
        assert_eq!(
            probe
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(multi, _)| *multi)
                .collect::<Vec<_>>(),
            vec![false, false]
        );
        batcher.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn shutdown_drains_reads_accepted_after_its_marker() {
        let probe = Probe::new().await;
        let (sender, receiver) = mpsc::channel(8);
        let (first, first_rx) = oneshot::channel();
        sender
            .send(Command::Read(Request {
                keys: vec![record("a").entity],
                scalar: true,
                reply: first,
            }))
            .await
            .unwrap();
        let (stop, stop_rx) = oneshot::channel();
        sender.send(Command::Shutdown(stop)).await.unwrap();
        let (last, last_rx) = oneshot::channel();
        sender
            .send(Command::Read(Request {
                keys: vec![record("b").entity],
                scalar: true,
                reply: last,
            }))
            .await
            .unwrap();
        tokio::spawn(reader(probe, receiver));
        stop_rx.await.unwrap();
        assert_eq!(first_rx.await.unwrap().unwrap(), vec![None]);
        assert_eq!(last_rx.await.unwrap().unwrap(), vec![None]);
        assert!(sender.is_closed());
    }
}
