use clap::Parser;
use ripple_views_server::{CatalogConfig, RippleServer, ServerConfig, StorageMode};
use std::{net::SocketAddr, path::PathBuf};
use tracing_subscriber::EnvFilter;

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
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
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
    if let Some(dir) = cli.data_dir {
        cfg.storage.mode = StorageMode::Sqlite { data_dir: dir };
    }
    if let Some(dir) = cli.catalog_dir {
        cfg.catalog = CatalogConfig::from_dir(dir);
    }

    let server = RippleServer::start(cfg).await?;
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
