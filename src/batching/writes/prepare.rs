use super::{NativeWrite, PreparedWrite, WriteCaller, WriteJob, WriteRouting, key_of};
use crate::{
    batching::{
        pipeline::{DemandAcceptor, Inbox, PrepareBatch, run_prepare},
        trace::BatchTracer,
    },
    store::ConditionalWrite,
};
use std::collections::BTreeMap;

struct BatchBuilder<K, E> {
    jobs: Vec<WriteJob<K, E>>,
    owners: BTreeMap<K, usize>,
    items: usize,
    max_items: usize,
    state_key: fn(&E) -> &K,
}

impl<K: Clone + Ord, E> PrepareBatch for BatchBuilder<K, E> {
    type Job = WriteJob<K, E>;
    type Prepared = PreparedWrite<K, E>;

    fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    fn is_full(&self) -> bool {
        self.items >= self.max_items
    }

    fn can_fit(&self, job: &WriteJob<K, E>) -> bool {
        let len = job.len();
        if !self.is_empty() && len > self.max_items.saturating_sub(self.items) {
            return false;
        }
        match job {
            WriteJob::Point { request, .. } => {
                !self.owners.contains_key(key_of(request, self.state_key))
            }
            WriteJob::Bulk { requests, .. } => requests
                .iter()
                .all(|request| !self.owners.contains_key(key_of(request, self.state_key))),
        }
    }

    fn push(&mut self, job: WriteJob<K, E>) {
        let caller = self.jobs.len();
        self.items += job.len();
        match &job {
            WriteJob::Point { request, .. } => {
                self.owners
                    .insert(key_of(request, self.state_key).clone(), caller);
            }
            WriteJob::Bulk { requests, .. } => {
                for request in requests {
                    self.owners
                        .insert(key_of(request, self.state_key).clone(), caller);
                }
            }
        }
        self.jobs.push(job);
    }

    fn seal(
        mut self,
        tracer: &BatchTracer,
        remaining: impl FnOnce() -> usize,
        collection_started: Option<std::time::SystemTime>,
    ) -> PreparedWrite<K, E> {
        let point = self.jobs.len() == 1 && matches!(self.jobs[0], WriteJob::Point { .. });
        let mut span = tracer.start(
            self.jobs.len(),
            self.items,
            point,
            remaining,
            collection_started,
        );

        let request = if point {
            let Some(WriteJob::Point { request, reply }) = self.jobs.pop() else {
                unreachable!("verified single point write job");
            };
            NativeWrite::Point { request, reply }
        } else {
            let mut requests: Vec<ConditionalWrite<K, E>> = Vec::with_capacity(self.items);
            let mut callers = Vec::with_capacity(self.jobs.len());
            for job in self.jobs {
                match job {
                    WriteJob::Point { request, reply } => {
                        requests.push(request);
                        callers.push(WriteCaller::Point(reply));
                    }
                    WriteJob::Bulk {
                        requests: job_requests,
                        reply,
                    } => {
                        requests.extend(job_requests);
                        callers.push(WriteCaller::Bulk(reply));
                    }
                }
            }
            NativeWrite::Bulk {
                requests,
                routing: WriteRouting {
                    owners: self.owners,
                    callers,
                },
            }
        };

        span.prepared();
        PreparedWrite { request, span }
    }
}

impl<K: Clone + Ord, E> BatchBuilder<K, E> {
    fn new(max_items: usize, state_key: fn(&E) -> &K) -> Self {
        Self {
            jobs: Vec::new(),
            owners: BTreeMap::new(),
            items: 0,
            max_items,
            state_key,
        }
    }
}

pub(super) async fn run<K, E>(
    inbox: Inbox<WriteJob<K, E>>,
    demand: DemandAcceptor<PreparedWrite<K, E>>,
    max_items: usize,
    max_deferred: usize,
    state_key: fn(&E) -> &K,
    tracer: BatchTracer,
) where
    K: Clone + Ord + Send + 'static,
    E: Send + 'static,
{
    run_prepare(inbox, demand, max_deferred, tracer, || {
        BatchBuilder::new(max_items, state_key)
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batching::pipeline::demand_channel;
    use tokio::sync::oneshot;

    fn put_point(key: usize) -> WriteJob<usize, usize> {
        let (reply, _) = oneshot::channel();
        WriteJob::Point {
            request: ConditionalWrite::Put {
                expected: None,
                state: key,
            },
            reply,
        }
    }

    fn extract_keys(batch: PreparedWrite<usize, usize>) -> Vec<usize> {
        match batch.request {
            NativeWrite::Point { request, .. } => vec![*key_of(&request, |s| s)],
            NativeWrite::Bulk { requests, .. } => {
                requests.iter().map(|r| *key_of(r, |s| s)).collect()
            }
        }
    }

    #[tokio::test]
    async fn collects_arrivals_until_executor_requests_next_batch() {
        let (intake, inbox) = Inbox::channel(4);
        let (acceptor, requester) = demand_channel(1);
        let task = tokio::spawn(run(
            inbox,
            acceptor,
            3,
            8,
            |state| state,
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "source"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        ));

        // First item ships immediately when an executor requests it.
        intake.submit(|| put_point(1)).await.unwrap();
        let first = requester.request().await.unwrap();
        assert!(matches!(first.request, NativeWrite::Point { .. }));
        assert_eq!(extract_keys(first), [1]);

        // While no executor is requesting, arrivals coalesce into one batch.
        intake.submit(|| put_point(2)).await.unwrap();
        intake.submit(|| put_point(3)).await.unwrap();
        let next = requester.request().await.unwrap();
        assert_eq!(extract_keys(next), [2, 3]);

        intake.close();
        assert!(requester.request().await.is_none());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn defers_conflicting_key_without_blocking_subsequent_disjoint_writes() {
        let (intake, inbox) = Inbox::channel(8);
        let (acceptor, requester) = demand_channel(1);
        let task = tokio::spawn(run(
            inbox,
            acceptor,
            3,
            8,
            |state| state,
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "source"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        ));

        // Queue [1, 1(conflict), 2, 3] before executor asks:
        // Batch 1 should skip the duplicate 1 and take [1, 2, 3];
        // Batch 2 should then drain the deferred [1].
        intake.submit(|| put_point(1)).await.unwrap();
        intake.submit(|| put_point(1)).await.unwrap();
        intake.submit(|| put_point(2)).await.unwrap();
        intake.submit(|| put_point(3)).await.unwrap();

        let first = requester.request().await.unwrap();
        assert_eq!(extract_keys(first), [1, 2, 3]);

        let second = requester.request().await.unwrap();
        assert_eq!(extract_keys(second), [1]);

        intake.close();
        assert!(requester.request().await.is_none());
        task.await.unwrap();
    }
}
