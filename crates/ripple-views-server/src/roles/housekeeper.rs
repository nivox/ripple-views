//! `housekeeper` role: periodic `scan_settled` TTL sweeps and in-process internal entity-cleanup
//! lifecycle worker (`CleanupViewIncarnationEntities` and `CleanupProjectEntities`).

use ripple_views::{
    entities::{EntityManager, GcConfig, GcHandle, start_ttl_sweep_background},
    store::{SourceEntityStore, ViewEntityStore},
    tasks::{
        HeartbeatOutcome, LifecycleCapabilities, LifecycleClaim, LifecycleTask,
        LifecycleTaskCoordinator,
    },
};
use serde_json::json;
use std::sync::Arc;
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
};

/// Owns periodic TTL sweeps and the internal cleanup lifecycle worker loop.
pub struct HousekeeperRole {
    ttl_sweep: Mutex<Option<GcHandle>>,
    cleanup_shutdown_tx: watch::Sender<bool>,
    cleanup_join: Mutex<Option<JoinHandle<()>>>,
}

impl HousekeeperRole {
    pub fn start(
        entities: &EntityManager,
        gc_config: GcConfig,
        lifecycle: Arc<dyn LifecycleTaskCoordinator>,
        sources: Arc<dyn SourceEntityStore>,
        views: Arc<dyn ViewEntityStore>,
        cleanup_batch_limit: usize,
    ) -> Self {
        let ttl_sweep = start_ttl_sweep_background(entities.gc(), gc_config);
        let (cleanup_shutdown_tx, cleanup_shutdown_rx) = watch::channel(false);
        let batch_limit = cleanup_batch_limit.max(1);
        let cleanup_join = tokio::spawn(async move {
            run_cleanup_worker(lifecycle, sources, views, batch_limit, cleanup_shutdown_rx).await;
        });

        Self {
            ttl_sweep: Mutex::new(Some(ttl_sweep)),
            cleanup_shutdown_tx,
            cleanup_join: Mutex::new(Some(cleanup_join)),
        }
    }

    pub async fn shutdown(&self) {
        let _ = self.cleanup_shutdown_tx.send(true);
        if let Some(join) = self.cleanup_join.lock().await.take() {
            let _ = join.await;
        }
        if let Some(handle) = self.ttl_sweep.lock().await.take() {
            handle.shutdown().await;
        }
    }
}

async fn run_cleanup_worker(
    lifecycle: Arc<dyn LifecycleTaskCoordinator>,
    sources: Arc<dyn SourceEntityStore>,
    views: Arc<dyn ViewEntityStore>,
    batch_limit: usize,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let worker_id: Arc<str> = Arc::from("housekeeper");
    let caps = LifecycleCapabilities::internal_all();

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let claim = tokio::select! {
            _ = shutdown_rx.changed() => break,
            res = lifecycle.acquire(worker_id.clone(), caps.clone()) => match res {
                Ok(claim) => claim,
                Err(_) => break,
            }
        };

        execute_cleanup_claim(
            &lifecycle,
            &sources,
            &views,
            batch_limit,
            claim,
            &mut shutdown_rx,
        )
        .await;
    }
}

#[tracing::instrument(
    skip_all,
    fields(
        role = "housekeeper",
        project_id = %claim.task.project_id(),
        view_id = claim.task.view_id().map(|v| v.as_ref()),
        task_kind = ?claim.task.kind()
    )
)]
async fn execute_cleanup_claim(
    lifecycle: &Arc<dyn LifecycleTaskCoordinator>,
    sources: &Arc<dyn SourceEntityStore>,
    views: &Arc<dyn ViewEntityStore>,
    batch_limit: usize,
    claim: LifecycleClaim,
    shutdown_rx: &mut watch::Receiver<bool>,
) {
    match &claim.task {
        LifecycleTask::CleanupViewIncarnationEntities {
            project_id,
            view_id,
            instance_id,
            incarnation,
        } => {
            let mut deleted_views: u64 = 0;
            loop {
                if *shutdown_rx.borrow() {
                    let _ = lifecycle.abandon(&claim.token).await;
                    return;
                }
                match views
                    .delete_incarnation_batch(
                        project_id,
                        view_id,
                        instance_id,
                        incarnation,
                        batch_limit,
                    )
                    .await
                {
                    Ok(0) => {
                        let _ = lifecycle.complete(&claim.token, None).await;
                        return;
                    }
                    Ok(n) => {
                        deleted_views = deleted_views.saturating_add(n as u64);
                        if matches!(
                            lifecycle
                                .heartbeat(
                                    &claim.token,
                                    Some(json!({ "deleted_views": deleted_views }))
                                )
                                .await,
                            Ok(HeartbeatOutcome::CancelRequested { .. })
                        ) {
                            let _ = lifecycle.abandon(&claim.token).await;
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = lifecycle
                            .fail(
                                &claim.token,
                                Some(err.to_string()),
                                Some(json!({ "deleted_views": deleted_views })),
                            )
                            .await;
                        return;
                    }
                }
            }
        }
        LifecycleTask::CleanupProjectEntities { project_id } => {
            let mut deleted_sources: u64 = 0;
            loop {
                if *shutdown_rx.borrow() {
                    let _ = lifecycle.abandon(&claim.token).await;
                    return;
                }
                match sources.delete_project_batch(project_id, batch_limit).await {
                    Ok(0) => break,
                    Ok(n) => {
                        deleted_sources = deleted_sources.saturating_add(n as u64);
                        if matches!(
                            lifecycle
                                .heartbeat(
                                    &claim.token,
                                    Some(json!({ "stage": "sources", "deleted_sources": deleted_sources })),
                                )
                                .await,
                            Ok(HeartbeatOutcome::CancelRequested { .. })
                        ) {
                            let _ = lifecycle.abandon(&claim.token).await;
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = lifecycle
                            .fail(
                                &claim.token,
                                Some(err.to_string()),
                                Some(json!({ "stage": "sources", "deleted_sources": deleted_sources })),
                            )
                            .await;
                        return;
                    }
                }
            }

            let mut deleted_views: u64 = 0;
            loop {
                if *shutdown_rx.borrow() {
                    let _ = lifecycle.abandon(&claim.token).await;
                    return;
                }
                match views.delete_project_batch(project_id, batch_limit).await {
                    Ok(0) => {
                        let _ = lifecycle.complete(&claim.token, None).await;
                        return;
                    }
                    Ok(n) => {
                        deleted_views = deleted_views.saturating_add(n as u64);
                        if matches!(
                            lifecycle
                                .heartbeat(
                                    &claim.token,
                                    Some(json!({
                                        "stage": "views",
                                        "deleted_sources": deleted_sources,
                                        "deleted_views": deleted_views,
                                    })),
                                )
                                .await,
                            Ok(HeartbeatOutcome::CancelRequested { .. })
                        ) {
                            let _ = lifecycle.abandon(&claim.token).await;
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = lifecycle
                            .fail(
                                &claim.token,
                                Some(err.to_string()),
                                Some(json!({
                                    "stage": "views",
                                    "deleted_sources": deleted_sources,
                                    "deleted_views": deleted_views,
                                })),
                            )
                            .await;
                        return;
                    }
                }
            }
        }
        _ => {
            let _ = lifecycle.abandon(&claim.token).await;
        }
    }
}
