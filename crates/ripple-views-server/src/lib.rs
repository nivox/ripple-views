//! Ripple Views server library: four-role composition (`control_plane`, `ingestor`, `scheduler`,
//! `housekeeper`), REST/gRPC transport wiring, and ordered graceful shutdown.

pub mod config;
pub mod error;
pub mod grpc;
pub mod http;
pub mod observability;
pub mod roles;

pub use config::{CatalogConfig, ObservabilityConfig, ServerConfig, StorageMode};
pub use error::ServerError;
pub use observability::ObservabilityHandles;

use crate::{
    grpc::{
        DemandStreamRegistry, GrpcDemandWorkerService, GrpcLifecycleWorkerService,
        WorkerAuthInterceptor,
    },
    http::{
        auth::{BearerAuthState, require_bearer_auth},
        error::ApiError,
    },
    roles::{
        control_plane::ControlPlaneRole, diagnostics::TracingDiagnosticReporter,
        housekeeper::HousekeeperRole, ingestor::IngestorRole, scheduler::SchedulerRole,
    },
};
use axum::{Json, Router, extract::State, middleware, routing::get};
use ripple_views::{
    batching::{BatchedSourceEntityStore, BatchedViewEntityStore},
    entities::{EntityManager, EntityManagerDeps},
    model::{SourceClock, SystemWallClock, WallClock, WallClockSourceClock},
    sqlite::SqliteEntityStore,
    store::{SourceEntityStore, ViewEntityStore},
    tasks::{
        BoundedHorizonIndexStats, DemandTaskCoordinatorDeps, DemandTaskCoordinatorStats,
        LifecycleCoordinatorStats,
    },
};
use ripple_views_proto::ripple::v1::{
    demand_worker_service_server::DemandWorkerServiceServer,
    lifecycle_worker_service_server::LifecycleWorkerServiceServer,
};
use serde::Serialize;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tower_http::trace::TraceLayer;

/// Entry point for booting a single-instance four-role Ripple Views server.
pub struct RippleServer;

impl RippleServer {
    pub async fn start(config: ServerConfig) -> Result<RunningServer, ServerError> {
        let wall_clock: Arc<dyn WallClock> = Arc::new(SystemWallClock);
        let source_clock: Arc<dyn SourceClock> =
            Arc::new(WallClockSourceClock::millis(wall_clock.clone()));
        Self::start_with_clocks(config, wall_clock, source_clock).await
    }

    pub async fn start_with_clocks(
        config: ServerConfig,
        wall_clock: Arc<dyn WallClock>,
        source_clock: Arc<dyn SourceClock>,
    ) -> Result<RunningServer, ServerError> {
        config.validate()?;
        let observability = ObservabilityHandles::from_config(&config.observability)?;
        Self::start_with_observability(config, wall_clock, source_clock, observability).await
    }

    pub async fn start_with_observability(
        config: ServerConfig,
        wall_clock: Arc<dyn WallClock>,
        source_clock: Arc<dyn SourceClock>,
        observability: ObservabilityHandles,
    ) -> Result<RunningServer, ServerError> {
        config.validate()?;

        let (control_db, sources_db, views_db) = open_storage(&config).await?;

        // 1. Control-plane role: exclusively loads static catalog + control.sqlite.
        let control_plane = Arc::new(
            ControlPlaneRole::start(
                control_db,
                &config.catalog,
                config.lifecycle,
                wall_clock.clone(),
            )
            .await?,
        );
        let catalog_handle = control_plane.catalog_provider().catalog_handle();
        let project_store = control_plane.project_store();

        // 2. Entity stores (separate SQLite files, wrapped in Batched*EntityStore).
        let raw_sources: Arc<dyn SourceEntityStore> =
            Arc::new(sources_db.source_builder().build().await?);
        let raw_views: Arc<dyn ViewEntityStore> = Arc::new(views_db.view_builder().build().await?);
        let batched_sources = build_batched_sources(
            raw_sources,
            config.storage.source_batching.to_batching_options(),
            &observability,
        )?;
        let batched_views = build_batched_views(
            raw_views,
            config.storage.view_batching.to_batching_options(),
            &observability,
        )?;
        let sources: Arc<dyn SourceEntityStore> = batched_sources.clone();
        let views: Arc<dyn ViewEntityStore> = batched_views.clone();

        // 3. EntityManager shared in-process by ingestor, scheduler, and housekeeper.
        let mut em_deps = EntityManagerDeps::new(
            catalog_handle.clone(),
            project_store.clone(),
            sources.clone(),
            views.clone(),
        );
        em_deps.diagnostics = Arc::new(TracingDiagnosticReporter);
        em_deps.clock = wall_clock.clone();
        em_deps.metadata_limits = config.metadata_limits();
        em_deps.max_cas_retries = config.lifecycle.max_cas_retries;
        em_deps.coalescing = config.coalescer_config();
        #[cfg(feature = "opentelemetry")]
        if let Some(meter) = observability.meter("ripple_views.entities") {
            em_deps = em_deps.with_meter(meter);
        }
        let entities = Arc::new(EntityManager::new(em_deps));

        // 4. Ingestor, Scheduler, and Housekeeper roles.
        let ingestor = Arc::new(IngestorRole::new(entities.ingestor(), config.ingest));
        #[allow(unused_mut)]
        let mut demand_deps = DemandTaskCoordinatorDeps::new(
            entities.clone(),
            catalog_handle,
            project_store,
            sources.clone(),
            views.clone(),
        )
        .with_source_clock(source_clock);
        #[cfg(feature = "opentelemetry")]
        if let Some(meter) = observability.meter("ripple_views.demand") {
            demand_deps = demand_deps.with_meter(meter);
        }
        let scheduler = Arc::new(
            SchedulerRole::start(
                demand_deps,
                config.bounded_horizon_config(),
                &entities,
                config.gc.batch_limit,
            )
            .await?,
        );
        let housekeeper = Arc::new(HousekeeperRole::start(
            &entities,
            config.gc.to_gc_config(),
            control_plane.lifecycle(),
            sources,
            views,
            config.lifecycle.cleanup_batch_limit,
        ));

        // 5. Compose HTTP router and bind HTTP + gRPC listeners.
        let stats_state = StatsHttpState {
            control_plane: control_plane.clone(),
            scheduler: scheduler.clone(),
        };
        let admin_auth = BearerAuthState::new(config.auth.admin_tokens.clone());
        let stats_router = Router::new()
            .route("/v1/stats", get(get_stats))
            .with_state(stats_state)
            .layer(middleware::from_fn_with_state(
                admin_auth,
                require_bearer_auth,
            ));

        let app = Router::new()
            .route("/healthz", get(healthz))
            .route("/readyz", get(readyz))
            .merge(stats_router)
            .merge(control_plane.router(config.auth.admin_tokens.clone()))
            .merge(scheduler.router(config.auth.admin_tokens.clone()))
            .merge(ingestor.router(config.auth.ingest_tokens.clone()))
            .layer(TraceLayer::new_for_http());

        let http_listener = TcpListener::bind(config.network.http_addr).await?;
        let http_addr = http_listener.local_addr()?;
        let grpc_listener = TcpListener::bind(config.network.grpc_addr).await?;
        let grpc_addr = grpc_listener.local_addr()?;

        let (http_shutdown_tx, mut http_shutdown_rx) = watch::channel(false);
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(http_listener, app)
                .with_graceful_shutdown(async move {
                    let _ = http_shutdown_rx.changed().await;
                })
                .await;
        });

        let stream_registry = Arc::new(DemandStreamRegistry::new());
        let demand_svc = GrpcDemandWorkerService::new(
            scheduler.coordinator(),
            config.demand,
            stream_registry.clone(),
        );
        let lifecycle_svc =
            GrpcLifecycleWorkerService::new(control_plane.lifecycle(), config.lifecycle);
        let worker_auth = WorkerAuthInterceptor::new(config.auth.worker_tokens.clone());

        let (grpc_shutdown_tx, mut grpc_shutdown_rx) = watch::channel(false);
        let grpc_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(DemandWorkerServiceServer::with_interceptor(
                    demand_svc,
                    worker_auth.clone(),
                ))
                .add_service(LifecycleWorkerServiceServer::with_interceptor(
                    lifecycle_svc,
                    worker_auth,
                ))
                .serve_with_incoming_shutdown(TcpListenerStream::new(grpc_listener), async move {
                    let _ = grpc_shutdown_rx.changed().await;
                })
                .await;
        });

        Ok(RunningServer {
            http_addr,
            grpc_addr,
            drain_grace: Duration::from_millis(config.demand.drain_grace_ms),
            http_shutdown_tx,
            http_task,
            grpc_shutdown_tx,
            grpc_task,
            stream_registry,
            control_plane,
            scheduler,
            housekeeper,
            batched_sources,
            batched_views,
            observability,
        })
    }
}

/// Handle to a running `RippleServer` supporting ordered graceful shutdown.
pub struct RunningServer {
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
    drain_grace: Duration,
    http_shutdown_tx: watch::Sender<bool>,
    http_task: JoinHandle<()>,
    grpc_shutdown_tx: watch::Sender<bool>,
    grpc_task: JoinHandle<()>,
    stream_registry: Arc<DemandStreamRegistry>,
    control_plane: Arc<ControlPlaneRole>,
    scheduler: Arc<SchedulerRole>,
    housekeeper: Arc<HousekeeperRole>,
    batched_sources: Arc<BatchedSourceEntityStore>,
    batched_views: Arc<BatchedViewEntityStore>,
    observability: ObservabilityHandles,
}

impl RunningServer {
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    pub fn grpc_addr(&self) -> SocketAddr {
        self.grpc_addr
    }

    /// Ordered graceful shutdown:
    /// 1. Signal HTTP & gRPC shutdown and drain active demand worker streams.
    /// 2. Wait for HTTP & gRPC servers to finish draining in-flight requests.
    /// 3. Stop scheduler reactive GC, housekeeper (TTL sweep + cleanup worker), and control-plane reconciler.
    /// 4. Shut down `BoundedHorizonCoordinator` and `DurableLifecycleTaskCoordinator`
    ///    (leaving external `Running` lifecycle tasks intact for `Reattach`).
    /// 5. Shut down `BatchedSourceEntityStore` and `BatchedViewEntityStore` last.
    pub async fn shutdown(self) -> Result<(), ServerError> {
        let _ = self.http_shutdown_tx.send(true);
        let _ = self.grpc_shutdown_tx.send(true);
        self.stream_registry.drain_and_wait(self.drain_grace).await;
        let _ = self.http_task.await;
        let _ = self.grpc_task.await;

        self.scheduler.shutdown_reactive_gc().await;
        self.housekeeper.shutdown().await;
        self.control_plane.shutdown_reconciler().await;

        self.scheduler.shutdown_coordinator().await?;
        self.control_plane.shutdown_lifecycle().await?;

        self.batched_sources.shutdown().await?;
        self.batched_views.shutdown().await?;
        self.observability.shutdown().await;
        Ok(())
    }
}

fn build_batched_sources(
    raw: Arc<dyn SourceEntityStore>,
    opts: ripple_views::batching::BatchingOptions,
    observability: &ObservabilityHandles,
) -> Result<Arc<BatchedSourceEntityStore>, ServerError> {
    #[cfg(feature = "opentelemetry")]
    if let Some(tracer) = observability.boxed_tracer("ripple_views.store.sources") {
        return Ok(Arc::new(BatchedSourceEntityStore::new_with_tracer(
            raw, opts, tracer,
        )?));
    }
    #[cfg(not(feature = "opentelemetry"))]
    let _ = observability;
    Ok(Arc::new(BatchedSourceEntityStore::new(raw, opts)?))
}

fn build_batched_views(
    raw: Arc<dyn ViewEntityStore>,
    opts: ripple_views::batching::BatchingOptions,
    observability: &ObservabilityHandles,
) -> Result<Arc<BatchedViewEntityStore>, ServerError> {
    #[cfg(feature = "opentelemetry")]
    if let Some(tracer) = observability.boxed_tracer("ripple_views.store.views") {
        return Ok(Arc::new(BatchedViewEntityStore::new_with_tracer(
            raw, opts, tracer,
        )?));
    }
    #[cfg(not(feature = "opentelemetry"))]
    let _ = observability;
    Ok(Arc::new(BatchedViewEntityStore::new(raw, opts)?))
}

async fn open_storage(
    config: &ServerConfig,
) -> Result<(SqliteEntityStore, SqliteEntityStore, SqliteEntityStore), ServerError> {
    match &config.storage.mode {
        StorageMode::Sqlite { data_dir } => {
            std::fs::create_dir_all(data_dir)?;
            let pool = config.storage.read_pool_size;
            let control =
                SqliteEntityStore::open_with_read_pool_size(data_dir.join("control.sqlite"), pool)
                    .await?;
            let sources =
                SqliteEntityStore::open_with_read_pool_size(data_dir.join("sources.sqlite"), pool)
                    .await?;
            let views =
                SqliteEntityStore::open_with_read_pool_size(data_dir.join("views.sqlite"), pool)
                    .await?;
            Ok((control, sources, views))
        }
        StorageMode::Memory => Ok((
            SqliteEntityStore::memory().await?,
            SqliteEntityStore::memory().await?,
            SqliteEntityStore::memory().await?,
        )),
    }
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn readyz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

#[derive(Clone)]
struct StatsHttpState {
    control_plane: Arc<ControlPlaneRole>,
    scheduler: Arc<SchedulerRole>,
}

#[derive(Serialize)]
struct LifecycleStatsDto {
    pending_tasks: usize,
    in_flight_tasks: usize,
    unacked_terminal_tasks: usize,
    completed_tasks: u64,
    cancelled_tasks: u64,
    failed_tasks: u64,
    abandoned_tasks: u64,
    expired_leases: u64,
}

impl From<LifecycleCoordinatorStats> for LifecycleStatsDto {
    fn from(s: LifecycleCoordinatorStats) -> Self {
        Self {
            pending_tasks: s.pending_tasks,
            in_flight_tasks: s.in_flight_tasks,
            unacked_terminal_tasks: s.unacked_terminal_tasks,
            completed_tasks: s.completed_tasks,
            cancelled_tasks: s.cancelled_tasks,
            failed_tasks: s.failed_tasks,
            abandoned_tasks: s.abandoned_tasks,
            expired_leases: s.expired_leases,
        }
    }
}

#[derive(Serialize)]
struct DemandStatsDto {
    in_flight_resolutions: usize,
    in_flight_refreshes: usize,
    completed_resolutions: u64,
    failed_resolutions: u64,
    abandoned_resolutions: u64,
    completed_refreshes: u64,
    failed_refreshes: u64,
    abandoned_refreshes: u64,
}

impl From<DemandTaskCoordinatorStats> for DemandStatsDto {
    fn from(s: DemandTaskCoordinatorStats) -> Self {
        Self {
            in_flight_resolutions: s.in_flight_resolutions,
            in_flight_refreshes: s.in_flight_refreshes,
            completed_resolutions: s.completed_resolutions,
            failed_resolutions: s.failed_resolutions,
            abandoned_resolutions: s.abandoned_resolutions,
            completed_refreshes: s.completed_refreshes,
            failed_refreshes: s.failed_refreshes,
            abandoned_refreshes: s.abandoned_refreshes,
        }
    }
}

#[derive(Serialize)]
struct IndexStatsDto {
    ready_sources: usize,
    in_flight_sources: usize,
    source_has_overflow: bool,
    ready_views: usize,
    in_flight_views: usize,
    view_has_overflow: bool,
}

impl From<BoundedHorizonIndexStats> for IndexStatsDto {
    fn from(s: BoundedHorizonIndexStats) -> Self {
        Self {
            ready_sources: s.ready_sources,
            in_flight_sources: s.in_flight_sources,
            source_has_overflow: s.source_has_overflow,
            ready_views: s.ready_views,
            in_flight_views: s.in_flight_views,
            view_has_overflow: s.view_has_overflow,
        }
    }
}

#[derive(Serialize)]
struct StatsResponse {
    lifecycle: LifecycleStatsDto,
    demand: DemandStatsDto,
    index: IndexStatsDto,
}

async fn get_stats(State(state): State<StatsHttpState>) -> Result<Json<StatsResponse>, ApiError> {
    let lifecycle = state
        .control_plane
        .stats()
        .await
        .map_err(|e| ApiError::service_unavailable(e.to_string()))?;
    let demand = state
        .scheduler
        .demand_stats()
        .await
        .map_err(|e| ApiError::service_unavailable(e.to_string()))?;
    let index = state
        .scheduler
        .index_stats()
        .await
        .map_err(|e| ApiError::service_unavailable(e.to_string()))?;
    Ok(Json(StatsResponse {
        lifecycle: lifecycle.into(),
        demand: demand.into(),
        index: index.into(),
    }))
}
