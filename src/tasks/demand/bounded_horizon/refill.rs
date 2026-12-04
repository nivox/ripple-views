//! Generic startup population and async keyset refill pagination for `PendingIndex`.

use super::pending_index::{PendingIndex, SortKey};
use crate::store::{EntityStateStore, PendingEntry, StoreError};
use std::{hash::Hash, sync::Arc};
use tokio::sync::mpsc;

/// Result of a single background `scan_pending` page fetch.
///
/// - `K`: Entity key type stored in the index (e.g., `EntityRef` or `ViewEntityRef`).
/// - `G`: Scheduling group key derived from `&K` (e.g., `SourceGroupKey` or `ViewGroupKey`).
pub(super) enum RefillPageResult<K, G> {
    Page {
        rows: Vec<(K, G, SortKey)>,
        last: Option<PendingEntry<K>>,
    },
    Error,
}

/// Map a page of `PendingEntry<K>` rows into `(key, group, SortKey)` tuples.
///
/// - `K`: Entity key type.
/// - `G`: Scheduling group key derived from `&K`.
pub(super) fn map_pending_page<K, G>(page: Vec<PendingEntry<K>>) -> Vec<(K, G, SortKey)>
where
    G: for<'a> From<&'a K>,
{
    page.into_iter()
        .map(|entry| {
            let group = G::from(&entry.key);
            let sk = SortKey {
                eligible_at: entry.eligible_at,
                pending_since: entry.pending_since,
            };
            (entry.key, group, sk)
        })
        .collect()
}

/// Populate `index` from durable storage during coordinator startup.
///
/// - `K`: Entity key type.
/// - `E`: Stored entity state type.
/// - `G`: Scheduling group key derived from `&K`.
/// - `S`: Entity state store implementing `EntityStateStore<K, E>`.
pub(super) async fn populate_startup<K, E, G, S>(
    store: &S,
    index: &mut PendingIndex<K, G>,
    page_size: usize,
) -> Result<(), StoreError>
where
    K: Clone + Ord + Hash + std::fmt::Debug,
    G: Clone + Ord + Hash + std::fmt::Debug + for<'a> From<&'a K>,
    S: EntityStateStore<K, E> + ?Sized,
{
    if !index.begin_refill() {
        return Ok(());
    }
    let mut cursor: Option<PendingEntry<K>> = None;
    loop {
        let page = store.scan_pending(cursor.as_ref(), page_size).await?;
        let last = page.last().cloned();
        let rows = map_pending_page(page);
        let cont = index.merge_refill_page(rows, page_size);
        if !cont {
            break;
        }
        cursor = last;
    }
    let _ = index.finish_refill();
    Ok(())
}

/// Spawn a background task to fetch one `scan_pending` page and send it to `tx`.
///
/// - `K`: Entity key type.
/// - `E`: Stored entity state type.
/// - `G`: Scheduling group key derived from `&K`.
/// - `S`: Entity state store implementing `EntityStateStore<K, E>`.
pub(super) fn spawn_refill_page<K, E, G, S>(
    store: Arc<S>,
    after: Option<PendingEntry<K>>,
    page_size: usize,
    tx: mpsc::UnboundedSender<RefillPageResult<K, G>>,
) where
    K: Clone + Send + Sync + 'static,
    E: Send + Sync + 'static,
    G: Send + 'static + for<'a> From<&'a K>,
    S: EntityStateStore<K, E> + ?Sized + 'static,
{
    tokio::spawn(async move {
        let msg = match store.scan_pending(after.as_ref(), page_size).await {
            Ok(page) => {
                let last = page.last().cloned();
                let rows = map_pending_page(page);
                RefillPageResult::Page { rows, last }
            }
            Err(_) => RefillPageResult::Error,
        };
        let _ = tx.send(msg);
    });
}
