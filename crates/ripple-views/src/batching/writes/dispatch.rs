use super::{CompletedResult, CompletedWrite, WriteCaller, WriteRouting, empty_outcome};
use crate::store::{BulkWriteOutcome, StoreError, WriteOutcome};
use std::{collections::BTreeMap, sync::Arc};

pub(super) fn dispatch<K: Clone + Ord>(mut completed: CompletedWrite<K>) {
    completed.span.reply_started();
    match completed.result {
        CompletedResult::Point { reply, result } => {
            let _ = reply.send(result);
        }
        CompletedResult::Bulk { routing, result } => {
            dispatch_bulk(routing, result);
        }
    }
    completed.span.finish();
}

enum CallerOutcome<K> {
    Point(Option<Result<WriteOutcome, StoreError>>),
    Bulk(BulkWriteOutcome<K>),
}

fn dispatch_bulk<K: Clone + Ord>(
    routing: WriteRouting<K>,
    outcome: Result<BulkWriteOutcome<K>, StoreError>,
) {
    let WriteRouting { owners, callers } = routing;
    let result = match outcome {
        Ok(result) => result,
        Err(error) => {
            let error = Arc::new(error);
            for caller in callers {
                let err = StoreError::new(error.clone());
                match caller {
                    WriteCaller::Point(reply) => {
                        let _ = reply.send(Err(err));
                    }
                    WriteCaller::Bulk(reply) => {
                        let _ = reply.send(Err(err));
                    }
                }
            }
            return;
        }
    };

    match route(&owners, &callers, result) {
        Some(outcomes) => {
            for (caller, outcome) in callers.into_iter().zip(outcomes) {
                match (caller, outcome) {
                    (WriteCaller::Point(reply), CallerOutcome::Point(Some(outcome))) => {
                        let _ = reply.send(outcome);
                    }
                    (WriteCaller::Bulk(reply), CallerOutcome::Bulk(outcome)) => {
                        let _ = reply.send(Ok(outcome));
                    }
                    _ => unreachable!("caller variant matches routed outcome"),
                }
            }
        }
        None => {
            let error = Arc::new(StoreError::new(
                "backend returned invalid keyed write outcomes",
            ));
            let mut bulk_keys: Vec<Vec<K>> = vec![Vec::new(); callers.len()];
            for (key, caller) in owners {
                bulk_keys[caller].push(key);
            }
            for (caller, keys) in callers.into_iter().zip(bulk_keys) {
                match caller {
                    WriteCaller::Point(reply) => {
                        let _ = reply.send(Err(StoreError::new(error.clone())));
                    }
                    WriteCaller::Bulk(reply) => {
                        let outcome = BulkWriteOutcome {
                            store_errors: keys
                                .into_iter()
                                .map(|key| (key, StoreError::new(error.clone())))
                                .collect(),
                            ..empty_outcome()
                        };
                        let _ = reply.send(Ok(outcome));
                    }
                }
            }
        }
    }
}

fn route<K: Ord>(
    owners: &BTreeMap<K, usize>,
    callers: &[WriteCaller<K>],
    result: BulkWriteOutcome<K>,
) -> Option<Vec<CallerOutcome<K>>> {
    let mut seen: BTreeMap<&K, (usize, bool)> = owners
        .iter()
        .map(|(key, &caller)| (key, (caller, false)))
        .collect();
    let mut outcomes = Vec::with_capacity(callers.len());
    for caller in callers {
        outcomes.push(match caller {
            WriteCaller::Point(_) => CallerOutcome::Point(None),
            WriteCaller::Bulk(_) => CallerOutcome::Bulk(empty_outcome()),
        });
    }

    for (key, revision) in result.successes {
        let (caller, visited) = seen.get_mut(&key)?;
        if std::mem::replace(visited, true) {
            return None;
        }
        match &mut outcomes[*caller] {
            CallerOutcome::Point(slot) => *slot = Some(Ok(WriteOutcome::Success(revision))),
            CallerOutcome::Bulk(bulk) => bulk.successes.push((key, revision)),
        }
    }
    for key in result.conflicts {
        let (caller, visited) = seen.get_mut(&key)?;
        if std::mem::replace(visited, true) {
            return None;
        }
        match &mut outcomes[*caller] {
            CallerOutcome::Point(slot) => *slot = Some(Ok(WriteOutcome::Conflict)),
            CallerOutcome::Bulk(bulk) => bulk.conflicts.push(key),
        }
    }
    for (key, error) in result.store_errors {
        let (caller, visited) = seen.get_mut(&key)?;
        if std::mem::replace(visited, true) {
            return None;
        }
        match &mut outcomes[*caller] {
            CallerOutcome::Point(slot) => *slot = Some(Err(error)),
            CallerOutcome::Bulk(bulk) => bulk.store_errors.push((key, error)),
        }
    }

    seen.values()
        .all(|(_, visited)| *visited)
        .then_some(outcomes)
}
