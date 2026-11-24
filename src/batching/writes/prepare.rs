use super::{NativeWrite, PreparedWrite, WriteCaller, WriteJob, WriteRouting, key_of};
use crate::{
    batching::{
        pipeline::{DemandAcceptor, Inbox},
        trace::BatchTracer,
    },
    store::ConditionalWrite,
};
use std::collections::{BTreeMap, VecDeque};

struct BatchBuilder<K, E> {
    jobs: Vec<WriteJob<K, E>>,
    owners: BTreeMap<K, usize>,
    items: usize,
    max_items: usize,
    state_key: fn(&E) -> &K,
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

    fn add_or_defer(&mut self, job: WriteJob<K, E>, deferred: &mut VecDeque<WriteJob<K, E>>) {
        if self.can_fit(&job) {
            self.push(job);
        } else {
            deferred.push_back(job);
        }
    }

    fn seed_from_deferred(&mut self, deferred: &mut VecDeque<WriteJob<K, E>>) {
        let pending = deferred.len();
        for _ in 0..pending {
            let Some(job) = deferred.pop_front() else {
                break;
            };
            if !self.is_full() && self.can_fit(&job) {
                self.push(job);
            } else {
                deferred.push_back(job);
            }
        }
    }

    fn drain_ready(
        &mut self,
        inbox: &mut Inbox<WriteJob<K, E>>,
        deferred: &mut VecDeque<WriteJob<K, E>>,
        max_deferred: usize,
    ) {
        while !self.is_full() && deferred.len() < max_deferred {
            let Some(job) = inbox.try_recv() else { break };
            self.add_or_defer(job, deferred);
        }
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

pub(super) async fn run<K, E>(
    mut inbox: Inbox<WriteJob<K, E>>,
    mut demand: DemandAcceptor<PreparedWrite<K, E>>,
    max_items: usize,
    max_deferred: usize,
    state_key: fn(&E) -> &K,
    tracer: BatchTracer,
) where
    K: Clone + Ord + Send + 'static,
    E: Send + 'static,
{
    let mut deferred: VecDeque<WriteJob<K, E>> = VecDeque::new();
    let mut inbox_closed = false;

    loop {
        let mut batch = BatchBuilder::new(max_items, state_key);
        let mut collection_started = None;

        if !deferred.is_empty() {
            collection_started = tracer.collection_started();
            batch.seed_from_deferred(&mut deferred);
        }

        if batch.is_empty() {
            if inbox_closed {
                break;
            }
            let Some(first) = inbox.recv().await else {
                break;
            };
            collection_started = tracer.collection_started();
            batch.push(first);
        }

        if !inbox_closed {
            batch.drain_ready(&mut inbox, &mut deferred, max_deferred);
        }

        let mut ticket = demand.try_accept();
        if ticket.is_none() && !inbox_closed {
            while !batch.is_full() && deferred.len() < max_deferred {
                tokio::select! {
                    biased;
                    accepted = demand.accept() => {
                        let Some(t) = accepted else { return };
                        batch.drain_ready(&mut inbox, &mut deferred, max_deferred);
                        ticket = Some(t);
                        break;
                    }
                    job = inbox.recv() => {
                        match job {
                            Some(job) => batch.add_or_defer(job, &mut deferred),
                            None => {
                                inbox_closed = true;
                                break;
                            }
                        }
                    }
                }
            }
        }

        let prepared = batch.seal(
            &tracer,
            || inbox.queued_len() + deferred.len(),
            collection_started,
        );

        let ticket = match ticket {
            Some(t) => t,
            None => match demand.accept().await {
                Some(t) => t,
                None => return,
            },
        };
        if !ticket.deliver(prepared) {
            return;
        }
    }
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
