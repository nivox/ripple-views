use super::{Inbox, Job};
use crate::store::{EntityStateStore, ReadManyOutcome, StoreError};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

type ReadJob<K, E> = Job<K, ReadManyOutcome<K, E>>;
type ReadInbox<K, E> = Inbox<K, ReadManyOutcome<K, E>>;

pub(super) async fn run<K, E>(
    inner: Arc<dyn EntityStateStore<K, E>>,
    mut inbox: ReadInbox<K, E>,
    max_items: usize,
    state_key: fn(&E) -> &K,
) where
    K: Clone + Ord + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    while let Some(first) = inbox.next().await {
        let mut count = first.items.len();
        let mut jobs = vec![first];
        while count < max_items {
            let Some(next) = inbox.try_next() else { break };
            if next.items.len() > max_items - count {
                inbox.carry = Some(next);
                break;
            }
            count += next.items.len();
            jobs.push(next);
        }
        dispatch(inner.as_ref(), jobs, state_key).await;
    }
}

async fn dispatch<K: Clone + Ord, E>(
    inner: &dyn EntityStateStore<K, E>,
    jobs: Vec<ReadJob<K, E>>,
    state_key: fn(&E) -> &K,
) {
    let mut pending = vec![jobs];
    while let Some(mut group) = pending.pop() {
        if group.len() == 1 && group[0].point {
            let mut job = group.pop().expect("one read job");
            let key = job.items.pop().expect("point read key");
            let result = inner.read(&key).await.and_then(|record| {
                if record
                    .as_ref()
                    .is_some_and(|record| state_key(&record.state) != &key)
                {
                    return Err(invalid_reply());
                }
                Ok(vec![(key, record)])
            });
            let _ = job.reply.send(result);
            continue;
        }

        let keys = group
            .iter()
            .flat_map(|job| job.items.iter().cloned())
            .collect::<Vec<_>>();
        let result = inner
            .read_many(&keys)
            .await
            .and_then(|rows| route(&group, rows, state_key));

        match result {
            Ok(replies) => {
                for (job, rows) in group.into_iter().zip(replies) {
                    let _ = job.reply.send(Ok(rows));
                }
            }
            Err(error) if group.len() == 1 => {
                let _ = group.pop().expect("one read job").reply.send(Err(error));
            }
            Err(_) => {
                let right = group.split_off(group.len() / 2);
                pending.push(right);
                pending.push(group);
            }
        }
    }
}

fn route<K: Ord, E>(
    jobs: &[ReadJob<K, E>],
    rows: ReadManyOutcome<K, E>,
    state_key: fn(&E) -> &K,
) -> Result<Vec<ReadManyOutcome<K, E>>, StoreError> {
    let mut owners: BTreeMap<&K, VecDeque<usize>> = BTreeMap::new();
    let mut replies = Vec::with_capacity(jobs.len());
    for (caller, job) in jobs.iter().enumerate() {
        replies.push(Vec::with_capacity(job.items.len()));
        for key in &job.items {
            owners.entry(key).or_default().push_back(caller);
        }
    }
    for (key, record) in rows {
        let caller = owners
            .get_mut(&key)
            .and_then(VecDeque::pop_front)
            .ok_or_else(invalid_reply)?;
        if record
            .as_ref()
            .is_some_and(|record| state_key(&record.state) != &key)
        {
            return Err(invalid_reply());
        }
        replies[caller].push((key, record));
    }
    if owners.values().any(|slots| !slots.is_empty()) {
        return Err(invalid_reply());
    }
    Ok(replies)
}

fn invalid_reply() -> StoreError {
    StoreError::new("backend returned invalid keyed read outcomes")
}
