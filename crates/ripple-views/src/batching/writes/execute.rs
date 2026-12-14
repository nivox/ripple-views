use super::{CompletedResult, CompletedWrite, NativeWrite, PreparedWrite};
use crate::store::EntityStateStore;

pub(super) async fn run_one<K, E>(
    inner: &dyn EntityStateStore<K, E>,
    prepared: PreparedWrite<K, E>,
) -> CompletedWrite<K>
where
    K: Send + Sync,
    E: Send + Sync,
{
    let PreparedWrite { request, mut span } = prepared;
    let result = match request {
        NativeWrite::Point { request, reply } => {
            let result = span.call(inner.write(&request)).await;
            CompletedResult::Point { reply, result }
        }
        NativeWrite::Bulk { requests, routing } => {
            let result = span.call(inner.write_many(&requests)).await;
            // `requests` is dropped here; Phase 3 only needs `routing`.
            CompletedResult::Bulk { routing, result }
        }
    };
    CompletedWrite { result, span }
}
