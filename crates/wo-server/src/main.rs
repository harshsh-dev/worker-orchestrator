//! Worker orchestrator server.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wo_store::{PgStore, Store};

use wo_core::{QueueConfig, Scheduler};

use wo_server::api;
use wo_server::state::AppState;

/// The system allocator keeps the memory of a backlog long after the backlog is gone.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let _telemetry = wo_telemetry::init("wo-orchestrator");

    let bind = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let default_config = QueueConfig {
        max_running: env_or("DEFAULT_MAX_RUNNING", QueueConfig::default().max_running),
        ..QueueConfig::default()
    };
    let retention = Duration::from_secs(env_or("RETENTION_SECS", 300));
    let tick = Duration::from_millis(env_or("TICK_MS", 100));

    let state = match std::env::var("DATABASE_URL") {
        Ok(url) => {
            let pool_size = env_or("DATABASE_POOL_SIZE", 8);
            let store = connect_with_retry(&url, pool_size).await;
            let started = Instant::now();
            let snapshot = match store.load().await {
                Ok(s) => s,
                Err(err) => {
                    tracing::error!(%err, "cannot load state from the store");
                    return Err(std::io::Error::other(err.to_string()));
                }
            };
            let (queues, tasks, graphs) = (
                snapshot.queues.len(),
                snapshot.tasks.len(),
                snapshot.graphs.len(),
            );
            let sched = match Scheduler::restore(
                default_config,
                retention,
                snapshot.queues,
                snapshot.tasks,
                snapshot.graphs,
                Instant::now(),
            ) {
                Ok(s) => s,
                Err(err) => {
                    tracing::error!(%err, "cannot rebuild state from the store");
                    return Err(std::io::Error::other(err.to_string()));
                }
            };
            tracing::info!(
                queues,
                tasks,
                graphs,
                took_ms = started.elapsed().as_millis() as u64,
                "state restored from PostgreSQL"
            );
            AppState::with_store(sched, store)
        }
        Err(_) => {
            tracing::warn!("DATABASE_URL not set: running in memory, nothing survives a restart");
            AppState::in_memory(Scheduler::new(default_config, retention))
        }
    };

    let ticker = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                state.tick();
            }
        })
    };

    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!(%bind, "orchestrator listening");
    axum::serve(listener, api::router(Arc::clone(&state)))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    ticker.abort();
    if state.flush().await.is_err() {
        tracing::error!("final flush to the store did not complete");
    }
    tracing::info!("orchestrator stopped");
    Ok(())
}

/// The database may start after the orchestrator (e.g. in Compose), so keep trying.
async fn connect_with_retry(url: &str, pool_size: u32) -> PgStore {
    let mut delay = Duration::from_millis(500);
    loop {
        match PgStore::connect(url, pool_size).await {
            Ok(store) => return store,
            Err(err) => {
                tracing::warn!(%err, ?delay, "cannot connect to PostgreSQL; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(10));
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(%err, "cannot listen for ctrl-c");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(err) => tracing::error!(%err, "cannot listen for SIGTERM"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    tracing::info!("shutdown signal received");
}
