use super::{CompletedRead, CompletedReadResult, NativeRead, PreparedRead, ReadCaller};
use crate::store::EntityStateStore;
use std::collections::BTreeSet;

pub(super) async fn run_one<K, E>(
    inner: &dyn EntityStateStore<K, E>,
    prepared: PreparedRead<K, E>,
) -> CompletedRead<K, E>
where
    K: Clone + Ord + Send + Sync,
    E: Send + Sync,
{
    let PreparedRead { request, mut span } = prepared;
    let result = match request {
        NativeRead::Point { key, reply } => {
            let result = span.call(inner.read(&key)).await;
            CompletedReadResult::Point { key, reply, result }
        }
        NativeRead::Bulk { keys, callers } => {
            let expected_unique = keys.len();
            let result = span.call(inner.read_many(&keys)).await;
            drop(keys);
            if result.is_ok() || callers.len() == 1 {
                CompletedReadResult::Bulk {
                    expected_unique,
                    callers,
                    result,
                }
            } else {
                split_and_retry(inner, callers).await
            }
        }
    };
    CompletedRead { result, span }
}

async fn split_and_retry<K, E>(
    inner: &dyn EntityStateStore<K, E>,
    callers: Vec<ReadCaller<K, E>>,
) -> CompletedReadResult<K, E>
where
    K: Clone + Ord + Send + Sync,
    E: Send + Sync,
{
    let mut results = Vec::new();
    let mut pending = vec![callers];

    while let Some(mut group) = pending.pop() {
        if group.len() == 1 && matches!(group[0], ReadCaller::Point { .. }) {
            let Some(ReadCaller::Point { key, reply }) = group.pop() else {
                unreachable!("verified single point read caller");
            };
            let result = inner.read(&key).await;
            results.push(CompletedReadResult::Point { key, reply, result });
            continue;
        }

        let sub_keys = unique_keys(&group);
        let expected_unique = sub_keys.len();
        let result = inner.read_many(&sub_keys).await;
        match result {
            Ok(_) => results.push(CompletedReadResult::Bulk {
                expected_unique,
                callers: group,
                result,
            }),
            Err(_) if group.len() == 1 => results.push(CompletedReadResult::Bulk {
                expected_unique,
                callers: group,
                result,
            }),
            Err(_) => {
                let right = group.split_off(group.len() / 2);
                pending.push(right);
                pending.push(group);
            }
        }
    }

    CompletedReadResult::Split(results)
}

fn unique_keys<K: Clone + Ord, E>(callers: &[ReadCaller<K, E>]) -> Vec<K> {
    let mut seen = BTreeSet::new();
    let mut keys = Vec::new();
    for caller in callers {
        match caller {
            ReadCaller::Point { key, .. } => {
                if seen.insert(key.clone()) {
                    keys.push(key.clone());
                }
            }
            ReadCaller::Bulk {
                keys: caller_keys, ..
            } => {
                for key in caller_keys {
                    if seen.insert(key.clone()) {
                        keys.push(key.clone());
                    }
                }
            }
        }
    }
    keys
}
