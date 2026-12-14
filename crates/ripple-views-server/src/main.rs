use clap::Parser;
use ripple_views::model::{SourceClock, SystemWallClock, WallClock, WallClockSourceClock};
use ripple_views_server::{
    CatalogConfig, ObservabilityHandles, RippleServer, ServerConfig, StorageMode,
};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[command(
    name = "ripple-views-server",
    about = "Ripple Views coordination server"
)]
struct Cli {
    /// Path to TOML server configuration file.
    #[arg(long, env = "RIPPLE_CONFIG")]
    config: Option<PathBuf>,

    /// Override HTTP REST bind address.
    #[arg(long, env = "RIPPLE_HTTP_ADDR")]
    http_addr: Option<SocketAddr>,

    /// Override gRPC worker bind address.
    #[arg(long, env = "RIPPLE_GRPC_ADDR")]
    grpc_addr: Option<SocketAddr>,

    /// Override SQLite data directory.
    #[arg(long, env = "RIPPLE_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// Override static catalog directory containing source_types.json, relationships.json, views.json.
    #[arg(long, env = "RIPPLE_CATALOG_DIR")]
    catalog_dir: Option<PathBuf>,

    /// Override OTLP gRPC endpoint (e.g. http://127.0.0.1:4317).
    #[arg(long, env = "RIPPLE_OTLP_ENDPOINT")]
    otlp_endpoint: Option<String>,

    /// Override node identifier emitted on OpenTelemetry resources.
    #[arg(long, env = "RIPPLE_NODE_ID")]
    node_id: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let cfg = load_config(&cli)?;
    let obs = ObservabilityHandles::from_config(&cfg.observability)?;
    init_tracing(&obs);

    let wall_clock: Arc<dyn WallClock> = Arc::new(SystemWallClock);
    let source_clock: Arc<dyn SourceClock> =
        Arc::new(WallClockSourceClock::millis(wall_clock.clone()));
    let server = RippleServer::start_with_observability(cfg, wall_clock, source_clock, obs).await?;
    tracing::info!(
        http_addr = %server.http_addr(),
        grpc_addr = %server.grpc_addr(),
        "ripple-views-server started"
    );

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received; draining server");
    server.shutdown().await?;
    tracing::info!("ripple-views-server stopped cleanly");
    Ok(())
}

fn load_config(cli: &Cli) -> Result<ServerConfig, Box<dyn std::error::Error>> {
    let mut cfg = match &cli.config {
        Some(path) => ServerConfig::from_toml_file(path)?,
        None => ServerConfig::default(),
    };
    if let Some(addr) = cli.http_addr {
        cfg.network.http_addr = addr;
    }
    if let Some(addr) = cli.grpc_addr {
        cfg.network.grpc_addr = addr;
    }
    if let Some(dir) = &cli.data_dir {
        cfg.storage.mode = StorageMode::Sqlite {
            data_dir: dir.clone(),
        };
    }
    if let Some(dir) = &cli.catalog_dir {
        cfg.catalog = CatalogConfig::from_dir(dir);
    }
    if let Some(ep) = &cli.otlp_endpoint {
        cfg.observability.otlp_endpoint = Some(ep.clone());
    }
    if let Some(node_id) = &cli.node_id {
        cfg.observability.node_id = Some(node_id.clone());
    }
    cfg.validate()?;
    Ok(cfg)
}

fn init_tracing(obs: &ObservabilityHandles) {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer();
    let registry = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt_layer);

    #[cfg(feature = "opentelemetry")]
    {
        let otel_layer = obs
            .sdk_tracer("ripple_views.server")
            .map(|tracer| tracing_opentelemetry::layer().with_tracer(tracer));
        registry.with(otel_layer).init();
    }
    #[cfg(not(feature = "opentelemetry"))]
    {
        let _ = obs;
        registry.init();
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
