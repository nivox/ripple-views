//! Optimistic read-modify-write batch execution over `EntityStateStore`.

use super::demand::DemandWriteError;
use crate::store::{ConditionalWrite, EntityStateStore, StoreError, StoreRevision, Versioned};
use std::{
    collections::{HashMap, HashSet},
    hash::Hash,
};

/// Desired state transition for a single key given its currently observed state.
pub(crate) enum StateTransition<S, M> {
    Unchanged,
    Put { state: S, committed: Option<M> },
    Delete { committed: Option<M> },
}

/// Result of a single conditional read-modify-write batch attempt.
pub(crate) struct AttemptOutcome<K, M> {
    pub no_ops: Vec<K>,
    pub successes: Vec<(K, StoreRevision)>,
    pub succeeded_deletes: usize,
    pub committed: Vec<(StoreRevision, M)>,
    pub conflicts: Vec<K>,
    pub store_errors: Vec<(K, StoreError)>,
}

/// Outer `read_many` or `write_many` failure for an attempt.
pub(crate) struct AttemptError<K> {
    pub keys: Vec<K>,
    pub error: StoreError,
}

/// Accumulated result of a full retry loop (`0..=max_cas_retries`).
pub(crate) struct BatchOutcome<K, M> {
    #[allow(dead_code)]
    pub successes: Vec<(K, StoreRevision)>,
    pub committed: Vec<(StoreRevision, M)>,
    pub store_errors: Vec<(K, StoreError)>,
    pub cas_exhausted: Vec<K>,
}

impl<K, M> BatchOutcome<K, M> {
    pub(crate) fn into_demand_write_result(self) -> Result<(), DemandWriteError<K>> {
        if self.store_errors.is_empty() && self.cas_exhausted.is_empty() {
            Ok(())
        } else {
            Err(DemandWriteError {
                store_errors: self.store_errors,
                cas_exhausted: self.cas_exhausted,
            })
        }
    }
}

/// Fan out a bulk `StoreError` across all keys in the failed batch.
pub(crate) fn expand_batch_store_error<K>(
    keys: Vec<K>,
    error: StoreError,
    out: &mut Vec<(K, StoreError)>,
) {
    let kind = error.kind();
    let msg = error.to_string();
    let mut iter = keys.into_iter();
    if let Some(first) = iter.next() {
        out.push((first, error));
        for key in iter {
            out.push((key, StoreError::with_kind(kind, msg.clone())));
        }
    }
}

/// Single attempt: `read_many` -> `plan_write` -> `write_many` -> partition outcomes.
pub(crate) async fn attempt_write_once<K, S, M, Store, Plan>(
    store: &Store,
    pending_keys: &[K],
    mut plan_write: Plan,
) -> Result<AttemptOutcome<K, M>, AttemptError<K>>
where
    K: Eq + Hash + Clone,
    Store: EntityStateStore<K, S> + ?Sized,
    Plan: FnMut(&K, Option<S>) -> StateTransition<S, M>,
{
    let read_results = store
        .read_many(pending_keys)
        .await
        .map_err(|error| AttemptError {
            keys: pending_keys.to_vec(),
            error,
        })?;

    let mut existing_by_key: HashMap<K, Option<Versioned<S>>> =
        HashMap::with_capacity(read_results.len());
    for (key, value) in read_results {
        existing_by_key.insert(key, value);
    }

    let mut writes: Vec<ConditionalWrite<K, S>> = Vec::new();
    let mut write_keys: Vec<K> = Vec::new();
    let mut delete_keys: HashSet<K> = HashSet::new();
    let mut committed_by_key: HashMap<K, M> = HashMap::new();
    let mut no_ops: Vec<K> = Vec::new();

    for key in pending_keys {
        let (revision, current_state): (Option<StoreRevision>, Option<S>) =
            match existing_by_key.remove(key).flatten() {
                Some(versioned) => (Some(versioned.revision), Some(versioned.state)),
                None => (None, None),
            };

        match plan_write(key, current_state) {
            StateTransition::Unchanged => no_ops.push(key.clone()),
            StateTransition::Put { state, committed } => {
                if let Some(m) = committed {
                    committed_by_key.insert(key.clone(), m);
                }
                write_keys.push(key.clone());
                writes.push(ConditionalWrite::Put {
                    expected: revision,
                    state,
                });
            }
            StateTransition::Delete { committed } => {
                if let Some(expected) = revision {
                    delete_keys.insert(key.clone());
                    if let Some(m) = committed {
                        committed_by_key.insert(key.clone(), m);
                    }
                    write_keys.push(key.clone());
                    writes.push(ConditionalWrite::Delete {
                        entity: key.clone(),
                        expected,
                    });
                } else {
                    debug_assert!(false, "Delete transition returned for absent key");
                    no_ops.push(key.clone());
                }
            }
        }
    }

    if writes.is_empty() {
        return Ok(AttemptOutcome {
            no_ops,
            successes: Vec::new(),
            succeeded_deletes: 0,
            committed: Vec::new(),
            conflicts: Vec::new(),
            store_errors: Vec::new(),
        });
    }

    let outcome = store
        .write_many(&writes)
        .await
        .map_err(|error| AttemptError {
            keys: write_keys,
            error,
        })?;

    let succeeded_deletes = outcome
        .successes
        .iter()
        .filter(|(k, _)| delete_keys.contains(k))
        .count();
    let committed = outcome
        .successes
        .iter()
        .filter_map(|(k, rev)| committed_by_key.remove(k).map(|m| (rev.clone(), m)))
        .collect();

    Ok(AttemptOutcome {
        no_ops,
        successes: outcome.successes,
        succeeded_deletes,
        committed,
        conflicts: outcome.conflicts,
        store_errors: outcome.store_errors,
    })
}

/// Full retry loop (`0..=max_cas_retries`) for conditional batch updates.
pub(crate) async fn attempt_write_with_retries<K, S, M, Store, Plan>(
    store: &Store,
    mut pending_keys: Vec<K>,
    max_cas_retries: usize,
    mut plan_write: Plan,
) -> BatchOutcome<K, M>
where
    K: Eq + Hash + Clone,
    Store: EntityStateStore<K, S> + ?Sized,
    Plan: FnMut(&K, Option<S>) -> StateTransition<S, M>,
{
    let mut successes = Vec::new();
    let mut committed = Vec::new();
    let mut store_errors = Vec::new();

    for attempt in 0..=max_cas_retries {
        if pending_keys.is_empty() {
            break;
        }
        match attempt_write_once(store, &pending_keys, &mut plan_write).await {
            Ok(step) => {
                successes.extend(step.successes);
                committed.extend(step.committed);
                store_errors.extend(step.store_errors);

                if step.conflicts.is_empty() {
                    break;
                }
                if attempt == max_cas_retries {
                    return BatchOutcome {
                        successes,
                        committed,
                        store_errors,
                        cas_exhausted: step.conflicts,
                    };
                }
                pending_keys = step.conflicts;
            }
            Err(err) => {
                expand_batch_store_error(err.keys, err.error, &mut store_errors);
                return BatchOutcome {
                    successes,
                    committed,
                    store_errors,
                    cas_exhausted: Vec::new(),
                };
            }
        }
    }

    BatchOutcome {
        successes,
        committed,
        store_errors,
        cas_exhausted: Vec::new(),
    }
}
