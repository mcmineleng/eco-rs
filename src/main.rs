use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use economy_server::auth::AuthManager;
use economy_server::bind::BindBus;
use economy_server::config;
use economy_server::server::{self, AppState};
use economy_server::storage;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    init_tracing();
    if let Err(err) = run().await {
        error!(error = %err, "fatal error");
        eprintln!("fatal: {err}");
        std::process::exit(1);
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("economy_server=info,tower_http=warn,sqlx=warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_thread_ids(true)
        .with_thread_names(true)
        .try_init();
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let Some(config_path) = resolve_config_path()? else {
        return Ok(());
    };

    // The default layout always has config/ and data/ directories.
    // Also create /run/economy for the default control socket.
    tokio::fs::create_dir_all("config").await.map_err(|err| {
        format!("Failed to create config directory (./config): {}", err)
    })?;
    tokio::fs::create_dir_all("data").await.map_err(|err| {
        format!("Failed to create data directory (./data): {}", err)
    })?;
    tokio::fs::create_dir_all("/run/economy").await.map_err(|err| {
        format!("Failed to create /run/economy directory: {}", err)
    })?;

    let cfg = config::load_or_init(&config_path)?;
    info!(config = %config_path.display(), "configuration loaded");

    let listener_specs = server::parse_listener_specs(&cfg.effective_listeners())?;

    let storage_path = cfg.storage.effective_path();
    info!(storage = %cfg.storage.kind, path = %storage_path, "creating storage backend");
    let storage = storage::create_storage(&cfg.storage.kind, storage_path).await?;
    if let Some(main_currency) = cfg.main_currency.as_deref() {
        if !main_currency.trim().is_empty() {
            storage.set_main_currency(main_currency).await?;
            info!(main_currency, "main currency seeded from configuration");
        }
    }

    let auth = Arc::new(AuthManager::new(cfg.auth.token.clone()));
    let bind = Arc::new(BindBus::new(&cfg.bind).map_err(|msg| {
        format!("invalid bind configuration: {msg}")
    })?);

    let bound = server::bind_listeners(listener_specs).await?;
    info!(
        storage = %cfg.storage.kind,
        path = %cfg.storage.effective_path(),
        listeners = cfg.effective_listeners().len(),
        "economy server starting"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Periodic Bind Bus cleanup. Codes are only in memory and expire on their own;
    // this task also keeps by_uid in sync with expired entries.
    let cleanup_period = Duration::from_secs((cfg.bind.code_ttl / 2).clamp(1, 30));
    let cleanup_bind = bind.clone();
    let mut cleanup_shutdown = shutdown_rx.clone();
    let cleanup_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(cleanup_period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await; // consume the immediate first tick
        loop {
            tokio::select! {
                _ = ticker.tick() => cleanup_bind.cleanup(),
                _ = cleanup_shutdown.changed() => break,
            }
        }
    });

    let state = AppState::new(storage, bind, auth);

    let signal_shutdown = shutdown_tx.clone();
    let signal_task = tokio::spawn(async move {
        server::shutdown_signal().await;
        let _ = signal_shutdown.send(true);
    });

    // Blocks until the signal task flips the shutdown flag, then closes
    // connections and removes Unix socket files.
    server::serve_bound(bound, state, shutdown_rx).await;

    let _ = signal_task.await;
    let _ = cleanup_task.await;
    drop(shutdown_tx);
    warn!("economy server exited");
    Ok(())
}

fn resolve_config_path() -> Result<Option<PathBuf>, String> {
    let mut explicit: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!("Usage: economy-server [--config <path>]");
                println!("  --config <path>   Path to config.json (default: ./config/config.json)");
                println!("Environment: ECONOMY_CONFIG, RUST_LOG");
                return Ok(None);
            }
            "--config" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--config requires a path argument".to_string())?;
                explicit = Some(PathBuf::from(value));
            }
            other if other.starts_with("--config=") => {
                explicit = Some(PathBuf::from(&other["--config=".len()..]));
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    if let Some(path) = explicit {
        return Ok(Some(path));
    }
    if let Ok(path) = std::env::var("ECONOMY_CONFIG") {
        if !path.trim().is_empty() {
            return Ok(Some(PathBuf::from(path)));
        }
    }
    let cwd = std::env::current_dir()
        .map_err(|err| format!("cannot determine current directory: {err}"))?;
    Ok(Some(cwd.join("config").join("config.json")))
}
