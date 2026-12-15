use clap::Parser;
use ripple_views_lua_worker::{LuaWorker, LuaWorkerConfig};
use std::path::PathBuf;
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser, Debug)]
#[command(
    name = "ripple-views-lua-worker",
    about = "LuaJIT-powered worker for Ripple Views"
)]
struct Cli {
    /// Path to TOML worker configuration file.
    #[arg(long, env = "RIPPLE_WORKER_CONFIG")]
    config: Option<PathBuf>,

    /// Path to Lua entrypoint script (overrides worker.script).
    #[arg(long, env = "RIPPLE_WORKER_SCRIPT")]
    script: Option<PathBuf>,

    /// Scheduler gRPC endpoint(s) (overrides worker.demand_endpoints).
    #[arg(long, env = "RIPPLE_DEMAND_ENDPOINT")]
    demand_endpoint: Vec<String>,

    /// Control-plane gRPC endpoint (overrides worker.lifecycle_endpoint).
    #[arg(long, env = "RIPPLE_LIFECYCLE_ENDPOINT")]
    lifecycle_endpoint: Option<String>,

    /// Bearer auth token (overrides worker.token).
    #[arg(long, env = "RIPPLE_WORKER_TOKEN")]
    token: Option<String>,

    /// Worker ID (overrides worker.worker_id).
    #[arg(long, env = "RIPPLE_WORKER_ID")]
    worker_id: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cli = Cli::parse();
    let cfg = load_config(&cli)?;
    let worker = LuaWorker::start(cfg)?;
    tracing::info!("ripple-views-lua-worker started");

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received; draining worker");
    worker.shutdown().await;
    tracing::info!("ripple-views-lua-worker stopped cleanly");
    Ok(())
}

fn load_config(cli: &Cli) -> Result<LuaWorkerConfig, Box<dyn std::error::Error>> {
    let mut cfg = match (&cli.config, &cli.script) {
        (Some(path), _) => LuaWorkerConfig::from_toml_file(path)?,
        (None, Some(script)) => LuaWorkerConfig::from_script(
            script.clone(),
            cli.demand_endpoint
                .first()
                .cloned()
                .unwrap_or_else(|| "http://127.0.0.1:50051".into()),
        ),
        (None, None) => {
            return Err("either --config or --script must be provided".into());
        }
    };

    if let Some(script) = &cli.script {
        cfg.worker.script = script.clone();
    }
    if !cli.demand_endpoint.is_empty() {
        cfg.worker.demand_endpoints = cli.demand_endpoint.clone();
    }
    if let Some(ep) = &cli.lifecycle_endpoint {
        cfg.worker.lifecycle_endpoint = Some(ep.clone());
    }
    if let Some(tok) = &cli.token {
        cfg.worker.token = Some(tok.clone());
    }
    if let Some(id) = &cli.worker_id {
        cfg.worker.worker_id = Some(id.clone());
    }
    Ok(cfg)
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
