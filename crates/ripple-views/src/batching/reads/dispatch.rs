use super::{CompletedRead, CompletedReadResult, ReadCaller};
use crate::store::{ReadManyOutcome, StoreError, Versioned};
use std::{collections::BTreeMap, sync::Arc};

pub(super) fn dispatch<K: Clone + Ord, E: Clone>(
    mut completed: CompletedRead<K, E>,
    state_key: fn(&E) -> &K,
) {
    completed.span.reply_started();
    dispatch_result(completed.result, state_key);
    completed.span.finish();
}

fn dispatch_result<K: Clone + Ord, E: Clone>(
    result: CompletedReadResult<K, E>,
    state_key: fn(&E) -> &K,
) {
    match result {
        CompletedReadResult::Point { key, reply, result } => {
            let validated = result.and_then(|record| {
                if record
                    .as_ref()
                    .is_some_and(|record| state_key(&record.state) != &key)
                {
                    return Err(invalid_reply());
                }
                Ok(record)
            });
            let _ = reply.send(validated);
        }
        CompletedReadResult::Bulk {
            expected_unique,
            callers,
            result,
        } => {
            dispatch_bulk(expected_unique, callers, result, state_key);
        }
        CompletedReadResult::Split(results) => {
            for item in results {
                dispatch_result(item, state_key);
            }
        }
    }
}

fn dispatch_bulk<K: Clone + Ord, E: Clone>(
    expected_unique: usize,
    callers: Vec<ReadCaller<K, E>>,
    outcome: Result<ReadManyOutcome<K, E>, StoreError>,
    state_key: fn(&E) -> &K,
) {
    let rows = match outcome {
        Ok(rows) => rows,
        Err(error) => {
            let kind = error.kind();
            let error = Arc::new(error);
            for caller in callers {
                let err = StoreError::with_kind(kind, error.clone());
                match caller {
                    ReadCaller::Point { reply, .. } => {
                        let _ = reply.send(Err(err));
                    }
                    ReadCaller::Bulk { reply, .. } => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
            return;
        }
    };

    let Some(values) = index_rows(expected_unique, &callers, rows, state_key) else {
        for caller in callers {
            match caller {
                ReadCaller::Point { reply, .. } => {
                    let _ = reply.send(Err(invalid_reply()));
                }
                ReadCaller::Bulk { reply, .. } => {
                    let _ = reply.send(Err(invalid_reply()));
                }
            }
        }
        return;
    };

    for caller in callers {
        match caller {
            ReadCaller::Point { key, reply } => {
                let _ = reply.send(Ok(values[&key].clone()));
            }
            ReadCaller::Bulk { keys, reply } => {
                let outcome = keys
                    .into_iter()
                    .map(|key| {
                        let value = values[&key].clone();
                        (key, value)
                    })
                    .collect();
                let _ = reply.send(Ok(outcome));
            }
        }
    }
}

fn index_rows<K: Ord, E>(
    expected_unique: usize,
    callers: &[ReadCaller<K, E>],
    rows: ReadManyOutcome<K, E>,
    state_key: fn(&E) -> &K,
) -> Option<BTreeMap<K, Option<Versioned<E>>>> {
    if rows.len() != expected_unique {
        return None;
    }
    let mut values = BTreeMap::new();
    for (key, record) in rows {
        if record
            .as_ref()
            .is_some_and(|record| state_key(&record.state) != &key)
        {
            return None;
        }
        if values.insert(key, record).is_some() {
            return None;
        }
    }
    for caller in callers {
        match caller {
            ReadCaller::Point { key, .. } => {
                if !values.contains_key(key) {
                    return None;
                }
            }
            ReadCaller::Bulk { keys, .. } => {
                for key in keys {
                    if !values.contains_key(key) {
                        return None;
                    }
                }
            }
        }
    }
    Some(values)
}

fn invalid_reply() -> StoreError {
    StoreError::new("backend returned invalid keyed read outcomes")
}
