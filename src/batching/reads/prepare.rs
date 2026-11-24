use super::{NativeRead, PreparedRead, ReadCaller, ReadJob};
use crate::batching::{
    pipeline::{DemandAcceptor, Inbox},
    trace::BatchTracer,
};
use std::collections::{BTreeSet, VecDeque};

struct BatchBuilder<K, E> {
    jobs: Vec<ReadJob<K, E>>,
    unique_keys: Vec<K>,
    seen: BTreeSet<K>,
    max_items: usize,
}

impl<K: Clone + Ord, E> BatchBuilder<K, E> {
    fn new(max_items: usize) -> Self {
        Self {
            jobs: Vec::new(),
            unique_keys: Vec::new(),
            seen: BTreeSet::new(),
            max_items,
        }
    }

    fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    fn is_full(&self) -> bool {
        self.unique_keys.len() >= self.max_items
    }

    fn can_fit(&self, job: &ReadJob<K, E>) -> bool {
        if self.is_empty() {
            return true;
        }
        let remaining = self.max_items.saturating_sub(self.unique_keys.len());
        if job.len() <= remaining {
            return true;
        }
        match job {
            ReadJob::Point { key, .. } => self.seen.contains(key),
            ReadJob::Bulk { keys, .. } => {
                let mut added = BTreeSet::new();
                for key in keys {
                    if !self.seen.contains(key) && added.insert(key) && added.len() > remaining {
                        return false;
                    }
                }
                true
            }
        }
    }

    fn push(&mut self, job: ReadJob<K, E>) {
        match &job {
            ReadJob::Point { key, .. } => {
                if self.seen.insert(key.clone()) {
                    self.unique_keys.push(key.clone());
                }
            }
            ReadJob::Bulk { keys, .. } => {
                for key in keys {
                    if self.seen.insert(key.clone()) {
                        self.unique_keys.push(key.clone());
                    }
                }
            }
        }
        self.jobs.push(job);
    }

    fn add_or_defer(&mut self, job: ReadJob<K, E>, deferred: &mut VecDeque<ReadJob<K, E>>) {
        if self.can_fit(&job) {
            self.push(job);
        } else {
            deferred.push_back(job);
        }
    }

    fn seed_from_deferred(&mut self, deferred: &mut VecDeque<ReadJob<K, E>>) {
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
        inbox: &mut Inbox<ReadJob<K, E>>,
        deferred: &mut VecDeque<ReadJob<K, E>>,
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
    ) -> PreparedRead<K, E> {
        let point = self.jobs.len() == 1 && matches!(self.jobs[0], ReadJob::Point { .. });
        let mut span = tracer.start(
            self.jobs.len(),
            self.unique_keys.len(),
            point,
            remaining,
            collection_started,
        );

        let request = if point {
            let Some(ReadJob::Point { key, reply }) = self.jobs.pop() else {
                unreachable!("verified single point read job");
            };
            NativeRead::Point { key, reply }
        } else {
            let mut callers = Vec::with_capacity(self.jobs.len());
            for job in self.jobs {
                match job {
                    ReadJob::Point { key, reply } => {
                        callers.push(ReadCaller::Point { key, reply });
                    }
                    ReadJob::Bulk { keys, reply } => {
                        callers.push(ReadCaller::Bulk { keys, reply });
                    }
                }
            }
            NativeRead::Bulk {
                keys: self.unique_keys,
                callers,
            }
        };

        span.prepared();
        PreparedRead { request, span }
    }
}

pub(super) async fn run<K, E>(
    mut inbox: Inbox<ReadJob<K, E>>,
    mut demand: DemandAcceptor<PreparedRead<K, E>>,
    max_items: usize,
    max_deferred: usize,
    tracer: BatchTracer,
) where
    K: Clone + Ord + Send + 'static,
    E: Send + 'static,
{
    let mut deferred: VecDeque<ReadJob<K, E>> = VecDeque::new();
    let mut inbox_closed = false;

    loop {
        let mut batch = BatchBuilder::new(max_items);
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

    fn read_point(key: usize) -> ReadJob<usize, usize> {
        let (reply, _) = oneshot::channel();
        ReadJob::Point { key, reply }
    }

    fn read_bulk(keys: Vec<usize>) -> ReadJob<usize, usize> {
        let (reply, _) = oneshot::channel();
        ReadJob::Bulk { keys, reply }
    }

    fn extract_keys(batch: PreparedRead<usize, usize>) -> Vec<usize> {
        match batch.request {
            NativeRead::Point { key, .. } => vec![key],
            NativeRead::Bulk { keys, .. } => keys,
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
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "source"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        ));

        intake.submit(|| read_point(1)).await.unwrap();
        let first = requester.request().await.unwrap();
        assert!(matches!(first.request, NativeRead::Point { .. }));
        assert_eq!(extract_keys(first), [1]);

        intake.submit(|| read_point(2)).await.unwrap();
        intake.submit(|| read_point(3)).await.unwrap();
        let next = requester.request().await.unwrap();
        assert_eq!(extract_keys(next), [2, 3]);

        intake.close();
        assert!(requester.request().await.is_none());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn deduplicates_overlapping_keys_without_deferring_and_defers_overflow() {
        let (intake, inbox) = Inbox::channel(8);
        let (acceptor, requester) = demand_channel(1);
        let task = tokio::spawn(run(
            inbox,
            acceptor,
            3,
            8,
            #[cfg(feature = "opentelemetry")]
            BatchTracer::new(None, "source"),
            #[cfg(not(feature = "opentelemetry"))]
            BatchTracer::disabled(),
        ));

        // Batch capacity is 3 unique keys.
        // Queue [1, 2], [2, 1], [3, 4], [3]:
        // [1, 2] -> unique: [1, 2]
        // [2, 1] -> 0 new unique keys -> fits!
        // [3, 4] -> 2 new unique keys -> overflows (2 + 2 > 3) -> deferred
        // [3] -> 1 new unique key -> fits! unique: [1, 2, 3]
        intake.submit(|| read_bulk(vec![1, 2])).await.unwrap();
        intake.submit(|| read_bulk(vec![2, 1])).await.unwrap();
        intake.submit(|| read_bulk(vec![3, 4])).await.unwrap();
        intake.submit(|| read_point(3)).await.unwrap();

        let first = requester.request().await.unwrap();
        assert_eq!(extract_keys(first), [1, 2, 3]);

        let second = requester.request().await.unwrap();
        assert_eq!(extract_keys(second), [3, 4]);

        intake.close();
        assert!(requester.request().await.is_none());
        task.await.unwrap();
    }
}
