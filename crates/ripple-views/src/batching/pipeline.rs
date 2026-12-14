use crate::{batching::trace::BatchTracer, store::StoreError};
use std::{collections::VecDeque, future::Future};
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
};

pub(super) struct Intake<J> {
    sender: mpsc::Sender<J>,
    close: watch::Sender<bool>,
}

impl<J> Intake<J> {
    pub(super) fn check_open(&self) -> Result<(), StoreError> {
        if *self.close.borrow() || self.sender.is_closed() {
            Err(super::closed_error())
        } else {
            Ok(())
        }
    }

    pub(super) async fn submit(&self, make_job: impl FnOnce() -> J) -> Result<(), StoreError> {
        self.check_open()?;
        let permit = self
            .sender
            .reserve()
            .await
            .map_err(|_| super::closed_error())?;
        let job = make_job();
        if *self.close.borrow() {
            return Err(super::closed_error());
        }
        permit.send(job);
        Ok(())
    }

    pub(super) fn close(&self) {
        self.close.send_replace(true);
    }
}

pub(super) struct Inbox<J> {
    receiver: mpsc::Receiver<J>,
    closing: watch::Receiver<bool>,
}

impl<J> Inbox<J> {
    pub(super) fn channel(capacity: usize) -> (Intake<J>, Self) {
        let (sender, receiver) = mpsc::channel(capacity);
        let (close, closing) = watch::channel(false);
        (Intake { sender, close }, Self { receiver, closing })
    }

    pub(super) async fn recv(&mut self) -> Option<J> {
        if *self.closing.borrow() {
            self.receiver.close();
        }
        if self.receiver.is_closed() {
            return self.receiver.recv().await;
        }
        tokio::select! {
            biased;
            _ = self.closing.changed() => {
                self.receiver.close();
                self.receiver.recv().await
            }
            job = self.receiver.recv() => job,
        }
    }

    pub(super) fn try_recv(&mut self) -> Option<J> {
        self.receiver.try_recv().ok()
    }

    pub(super) fn queued_len(&self) -> usize {
        self.receiver.len()
    }
}

/// One-time delivery slot granted by an idle Phase 2 executor.
pub(super) struct DemandTicket<B>(oneshot::Sender<B>);

impl<B> DemandTicket<B> {
    pub(super) fn deliver(self, batch: B) -> bool {
        self.0.send(batch).is_ok()
    }
}

/// Phase 1 side of the demand-driven handoff to Phase 2.
pub(super) struct DemandAcceptor<B> {
    rx: mpsc::Receiver<oneshot::Sender<B>>,
}

impl<B> DemandAcceptor<B> {
    pub(super) fn try_accept(&mut self) -> Option<DemandTicket<B>> {
        self.rx.try_recv().ok().map(DemandTicket)
    }

    pub(super) async fn accept(&mut self) -> Option<DemandTicket<B>> {
        self.rx.recv().await.map(DemandTicket)
    }
}

/// Phase 2 side of the demand-driven handoff from Phase 1.
pub(super) struct DemandRequester<B> {
    tx: mpsc::Sender<oneshot::Sender<B>>,
}

impl<B> Clone for DemandRequester<B> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<B> DemandRequester<B> {
    pub(super) async fn request(&self) -> Option<B> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(tx).await.ok()?;
        rx.await.ok()
    }
}

pub(super) fn demand_channel<B>(max_in_flight: usize) -> (DemandAcceptor<B>, DemandRequester<B>) {
    let (tx, rx) = mpsc::channel(max_in_flight);
    (DemandAcceptor { rx }, DemandRequester { tx })
}

/// Handle to a running lane (either a single-task lane or a 3-phase pipeline).
pub(super) struct LaneHandle<J> {
    intake: Intake<J>,
    direct_threshold: usize,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl<J> LaneHandle<J> {
    pub(super) fn new(
        intake: Intake<J>,
        direct_threshold: usize,
        tasks: Vec<JoinHandle<()>>,
    ) -> Self {
        Self {
            intake,
            direct_threshold,
            tasks: Mutex::new(tasks),
        }
    }

    pub(super) fn direct_threshold(&self) -> usize {
        self.direct_threshold
    }

    pub(super) fn check_open(&self) -> Result<(), StoreError> {
        self.intake.check_open()
    }

    pub(super) async fn submit(&self, make_job: impl FnOnce() -> J) -> Result<(), StoreError> {
        self.intake.submit(make_job).await
    }

    pub(super) async fn shutdown(&self) -> Result<(), StoreError> {
        self.intake.close();
        let mut tasks = self.tasks.lock().await;
        let mut first_error = None;
        for handle in tasks.drain(..) {
            if let Err(error) = handle.await
                && first_error.is_none()
            {
                first_error = Some(StoreError::new(error));
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Spawn a 3-phase concurrent pipeline:
/// 1. `prepare` reads from `Inbox<J>` and delivers `P` when an executor requests work.
/// 2. `max_in_flight` executor tasks pull `P`, run `execute`, and forward `C`.
/// 3. `dispatch` receives `C` and sends caller replies.
pub(super) fn spawn_pipeline<J, P, C, PrepF, ExecFn, ExecF, DispFn>(
    queue_capacity: usize,
    direct_threshold: usize,
    max_in_flight: usize,
    prepare: impl FnOnce(Inbox<J>, DemandAcceptor<P>) -> PrepF,
    execute: ExecFn,
    mut dispatch: DispFn,
) -> LaneHandle<J>
where
    J: Send + 'static,
    P: Send + 'static,
    C: Send + 'static,
    PrepF: Future<Output = ()> + Send + 'static,
    ExecFn: Fn(P) -> ExecF + Clone + Send + 'static,
    ExecF: Future<Output = C> + Send + 'static,
    DispFn: FnMut(C) + Send + 'static,
{
    let (intake, inbox) = Inbox::channel(queue_capacity);
    let (demand_acceptor, demand_requester) = demand_channel(max_in_flight);
    let (completed_tx, mut completed_rx) = mpsc::channel(max_in_flight.saturating_add(1));

    let mut tasks = Vec::with_capacity(max_in_flight + 2);
    tasks.push(tokio::spawn(prepare(inbox, demand_acceptor)));

    for _ in 0..max_in_flight {
        let demand = demand_requester.clone();
        let completed_tx = completed_tx.clone();
        let execute = execute.clone();
        tasks.push(tokio::spawn(async move {
            while let Some(prepared) = demand.request().await {
                let completed = execute(prepared).await;
                if completed_tx.send(completed).await.is_err() {
                    break;
                }
            }
        }));
    }
    drop(demand_requester);
    drop(completed_tx);

    tasks.push(tokio::spawn(async move {
        while let Some(completed) = completed_rx.recv().await {
            dispatch(completed);
        }
    }));

    LaneHandle::new(intake, direct_threshold, tasks)
}

pub(super) trait PrepareBatch {
    type Job;
    type Prepared;

    fn is_empty(&self) -> bool;
    fn is_full(&self) -> bool;
    fn can_fit(&self, job: &Self::Job) -> bool;
    fn push(&mut self, job: Self::Job);
    fn seal(
        self,
        tracer: &BatchTracer,
        remaining: impl FnOnce() -> usize,
        collection_started: Option<std::time::SystemTime>,
    ) -> Self::Prepared;
}

fn add_or_defer<B: PrepareBatch>(batch: &mut B, job: B::Job, deferred: &mut VecDeque<B::Job>) {
    if batch.can_fit(&job) {
        batch.push(job);
    } else {
        deferred.push_back(job);
    }
}

fn seed_from_deferred<B: PrepareBatch>(batch: &mut B, deferred: &mut VecDeque<B::Job>) {
    let pending = deferred.len();
    for _ in 0..pending {
        let Some(job) = deferred.pop_front() else {
            break;
        };
        if !batch.is_full() && batch.can_fit(&job) {
            batch.push(job);
        } else {
            deferred.push_back(job);
        }
    }
}

fn drain_ready<B: PrepareBatch>(
    batch: &mut B,
    inbox: &mut Inbox<B::Job>,
    deferred: &mut VecDeque<B::Job>,
    max_deferred: usize,
) {
    while !batch.is_full() && deferred.len() < max_deferred {
        let Some(job) = inbox.try_recv() else { break };
        add_or_defer(batch, job, deferred);
    }
}

pub(super) async fn run_prepare<B: PrepareBatch>(
    mut inbox: Inbox<B::Job>,
    mut demand: DemandAcceptor<B::Prepared>,
    max_deferred: usize,
    tracer: BatchTracer,
    mut new_batch: impl FnMut() -> B,
) {
    let mut deferred: VecDeque<B::Job> = VecDeque::new();
    let mut inbox_closed = false;

    loop {
        let mut batch = new_batch();
        let mut collection_started = None;

        if !deferred.is_empty() {
            collection_started = tracer.collection_started();
            seed_from_deferred(&mut batch, &mut deferred);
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
            drain_ready(&mut batch, &mut inbox, &mut deferred, max_deferred);
        }

        let mut ticket = demand.try_accept();
        if ticket.is_none() && !inbox_closed {
            while !batch.is_full() && deferred.len() < max_deferred {
                tokio::select! {
                    biased;
                    accepted = demand.accept() => {
                        let Some(t) = accepted else { return };
                        drain_ready(&mut batch, &mut inbox, &mut deferred, max_deferred);
                        ticket = Some(t);
                        break;
                    }
                    job = inbox.recv() => {
                        match job {
                            Some(job) => add_or_defer(&mut batch, job, &mut deferred),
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
