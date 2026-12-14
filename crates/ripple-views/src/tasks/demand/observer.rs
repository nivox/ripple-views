//! Reusable non-blocking `DemandObserver` channel bridge for event-driven `DemandTaskCoordinator`s.

use crate::entities::{DemandObserver, SourceDemandUpdate, ViewDemandUpdate};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Notify, mpsc};

/// Batched durable demand updates forwarded from `DemandObserver`.
pub enum DemandEvent {
    Sources(Vec<SourceDemandUpdate>),
    Views(Vec<ViewDemandUpdate>),
}

/// Non-blocking `DemandObserver` feeding a coordinator over a bounded channel,
/// falling back to `needs_*_rescan` + `Notify` on channel saturation.
#[derive(Clone, Debug)]
pub struct CoordinatorDemandObserver {
    tx: mpsc::Sender<DemandEvent>,
    needs_source_rescan: Arc<AtomicBool>,
    needs_view_rescan: Arc<AtomicBool>,
    rescan_notify: Arc<Notify>,
}

impl DemandObserver for CoordinatorDemandObserver {
    fn on_sources_updated(&self, updates: &[SourceDemandUpdate]) {
        if updates.is_empty() {
            return;
        }
        if let Err(mpsc::error::TrySendError::Full(_)) =
            self.tx.try_send(DemandEvent::Sources(updates.to_vec()))
        {
            self.needs_source_rescan.store(true, Ordering::Release);
            self.rescan_notify.notify_one();
        }
    }

    fn on_views_updated(&self, updates: &[ViewDemandUpdate]) {
        if updates.is_empty() {
            return;
        }
        if let Err(mpsc::error::TrySendError::Full(_)) =
            self.tx.try_send(DemandEvent::Views(updates.to_vec()))
        {
            self.needs_view_rescan.store(true, Ordering::Release);
            self.rescan_notify.notify_one();
        }
    }
}

/// Receiving half paired with `CoordinatorDemandObserver`.
pub struct CoordinatorObserverReceiver {
    pub rx: mpsc::Receiver<DemandEvent>,
    pub needs_source_rescan: Arc<AtomicBool>,
    pub needs_view_rescan: Arc<AtomicBool>,
    pub rescan_notify: Arc<Notify>,
}

/// Create a paired `(CoordinatorDemandObserver, CoordinatorObserverReceiver)` with bounded capacity.
pub fn coordinator_observer_channel(
    capacity: usize,
) -> (CoordinatorDemandObserver, CoordinatorObserverReceiver) {
    let (tx, rx) = mpsc::channel(capacity.max(1));
    let needs_source_rescan = Arc::new(AtomicBool::new(false));
    let needs_view_rescan = Arc::new(AtomicBool::new(false));
    let rescan_notify = Arc::new(Notify::new());
    (
        CoordinatorDemandObserver {
            tx,
            needs_source_rescan: needs_source_rescan.clone(),
            needs_view_rescan: needs_view_rescan.clone(),
            rescan_notify: rescan_notify.clone(),
        },
        CoordinatorObserverReceiver {
            rx,
            needs_source_rescan,
            needs_view_rescan,
            rescan_notify,
        },
    )
}
