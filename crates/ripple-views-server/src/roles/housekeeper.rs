//! `housekeeper` role: periodic `scan_settled` TTL sweeps and internal entity-cleanup lifecycle worker.

use ripple_views::entities::{EntityManager, GcConfig, GcHandle, start_ttl_sweep_background};
use tokio::sync::Mutex;

/// Owns periodic TTL sweeps (and internal cleanup lifecycle worker in multi-step cleanup).
pub struct HousekeeperRole {
    ttl_sweep: Mutex<Option<GcHandle>>,
}

impl HousekeeperRole {
    pub fn start(entities: &EntityManager, gc_config: GcConfig) -> Self {
        let ttl_sweep = start_ttl_sweep_background(entities.gc(), gc_config);
        Self {
            ttl_sweep: Mutex::new(Some(ttl_sweep)),
        }
    }

    pub async fn shutdown(&self) {
        if let Some(handle) = self.ttl_sweep.lock().await.take() {
            handle.shutdown().await;
        }
    }
}
