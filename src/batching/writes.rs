use super::{Inbox, Job};
use crate::store::{
    BulkWriteOutcome, ConditionalWrite, EntityStateStore, StoreError, WriteOutcome,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

type WriteJob<K, E> = Job<ConditionalWrite<K, E>, BulkWriteOutcome<K>>;
type WriteInbox<K, E> = Inbox<ConditionalWrite<K, E>, BulkWriteOutcome<K>>;

pub(super) fn key_of<K, E>(request: &ConditionalWrite<K, E>, state_key: fn(&E) -> &K) -> &K {
    match request {
        ConditionalWrite::Put { state, .. } => state_key(state),
        ConditionalWrite::Delete { entity, .. } => entity,
    }
}

pub(super) async fn run<K, E>(
    inner: Arc<dyn EntityStateStore<K, E>>,
    mut inbox: WriteInbox<K, E>,
    max_items: usize,
    state_key: fn(&E) -> &K,
) where
    K: Clone + Ord + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    while let Some(first) = inbox.next().await {
        let mut count = first.items.len();
        let mut keys: BTreeSet<K> = first
            .items
            .iter()
            .map(|request| key_of(request, state_key).clone())
            .collect();
        let mut jobs = vec![first];
        while count < max_items {
            let Some(next) = inbox.try_next() else { break };
            if next.items.len() > max_items - count
                || next
                    .items
                    .iter()
                    .any(|request| keys.contains(key_of(request, state_key)))
            {
                inbox.carry = Some(next);
                break;
            }
            count += next.items.len();
            keys.extend(
                next.items
                    .iter()
                    .map(|request| key_of(request, state_key).clone()),
            );
            jobs.push(next);
        }
        dispatch(inner.as_ref(), jobs, state_key).await;
    }
}

async fn dispatch<K: Clone + Ord, E>(
    inner: &dyn EntityStateStore<K, E>,
    mut jobs: Vec<WriteJob<K, E>>,
    state_key: fn(&E) -> &K,
) {
    if jobs.len() == 1 && jobs[0].point {
        let job = jobs.pop().expect("one write job");
        let request = &job.items[0];
        let key = key_of(request, state_key).clone();
        let mut outcome = empty_outcome();
        match inner.write(request).await {
            Ok(WriteOutcome::Success) => outcome.successes.push(key),
            Ok(WriteOutcome::Conflict) => outcome.conflicts.push(key),
            Err(error) => outcome.store_errors.push((key, error)),
        }
        let _ = job.reply.send(Ok(outcome));
        return;
    }

    let mut requests = Vec::with_capacity(jobs.iter().map(|job| job.items.len()).sum());
    let mut callers = Vec::with_capacity(jobs.len());
    for job in jobs {
        callers.push((job.items.len(), job.reply));
        requests.extend(job.items);
    }
    let result = match inner.write_many(&requests).await {
        Ok(result) => result,
        Err(error) => {
            let error = Arc::new(error);
            for (_, reply) in callers {
                let _ = reply.send(Err(StoreError::new(error.clone())));
            }
            return;
        }
    };

    let mut requests_by_caller = requests.iter().map(|request| key_of(request, state_key));
    let caller_keys = callers
        .iter()
        .map(|(count, _)| requests_by_caller.by_ref().take(*count).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let replies = route(&caller_keys, result).unwrap_or_else(|| {
        let error = Arc::new(StoreError::new(
            "backend returned invalid keyed write outcomes",
        ));
        caller_keys
            .into_iter()
            .map(|keys| failed_outcome(keys, error.clone()))
            .collect()
    });
    for ((_, reply), outcome) in callers.into_iter().zip(replies) {
        let _ = reply.send(Ok(outcome));
    }
}

fn route<K: Ord>(
    caller_keys: &[Vec<&K>],
    result: BulkWriteOutcome<K>,
) -> Option<Vec<BulkWriteOutcome<K>>> {
    let mut owners = BTreeMap::new();
    let mut replies = Vec::with_capacity(caller_keys.len());
    for (caller, keys) in caller_keys.iter().enumerate() {
        replies.push(empty_outcome());
        for &key in keys {
            owners.insert(key, caller);
        }
    }

    for key in result.successes {
        replies[owners.remove(&key)?].successes.push(key);
    }
    for key in result.conflicts {
        replies[owners.remove(&key)?].conflicts.push(key);
    }
    for (key, error) in result.store_errors {
        replies[owners.remove(&key)?]
            .store_errors
            .push((key, error));
    }
    owners.is_empty().then_some(replies)
}

pub(super) fn failed_outcome<'a, K: Clone + 'a>(
    keys: impl IntoIterator<Item = &'a K>,
    error: Arc<StoreError>,
) -> BulkWriteOutcome<K> {
    BulkWriteOutcome {
        store_errors: keys
            .into_iter()
            .map(|key| (key.clone(), StoreError::new(error.clone())))
            .collect(),
        ..empty_outcome()
    }
}

pub(super) fn empty_outcome<K>() -> BulkWriteOutcome<K> {
    BulkWriteOutcome {
        successes: Vec::new(),
        conflicts: Vec::new(),
        store_errors: Vec::new(),
    }
}
