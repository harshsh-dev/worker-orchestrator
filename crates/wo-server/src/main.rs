//! Worker orchestrator server.

use std::future::IntoFuture;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use tower::ServiceExt;
use wo_core::{QueueConfig, Scheduler};
use wo_server::api;
use wo_server::state::{AppState, Lease};
use wo_store::{Leader, PgStore, Standby, Store};

/// The system allocator keeps the memory of a backlog long after the backlog is gone.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// How long requests in progress, mostly workers waiting for tasks, may go on at shutdown.
/// Well below the 10 s `docker stop` allows, so the final flush still happens.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);
/// Waiting tasks held in memory per queue; the rest wait in PostgreSQL until loaded.
/// `HOT_TASKS_PER_QUEUE=0` keeps everything in memory.
const DEFAULT_HOT_PER_QUEUE: usize = 10_000;
/// Unfinished executions and multi-block tasks held in memory at most. Beyond it, new work
/// waits in PostgreSQL, or (in memory or with paging off) submits get 429.
const DEFAULT_MAX_IN_MEMORY: usize = 1_000_000;
/// Finished tasks kept in memory (queryable) at most, besides `RETENTION_SECS`.
const DEFAULT_MAX_FINISHED: usize = 100_000;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let _telemetry = wo_telemetry::init("wo-orchestrator");

    let token = std::env::var("API_TOKEN").ok();
    if token.as_ref().is_some_and(|t| t.trim().is_empty()) {
        // Do not run open by accident when the secret was not filled in.
        return Err(std::io::Error::other("API_TOKEN is set but empty"));
    }
    if token.is_none() {
        tracing::warn!("API_TOKEN not set: anyone who can reach this port can use the API");
    }

    let bind = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let default_config = QueueConfig {
        max_running: env_or("DEFAULT_MAX_RUNNING", QueueConfig::default().max_running),
        ..QueueConfig::default()
    };
    let retention = Duration::from_secs(env_or("RETENTION_SECS", 300));
    let tick = Duration::from_millis(env_or("TICK_MS", 100));

    // Serves at once: a standby answers its probes while it waits to lead.
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!(%bind, "orchestrator listening");
    let active: Arc<OnceLock<Router>> = Arc::default();
    let stopping = Arc::new(tokio::sync::Notify::new());
    let signal = {
        let stopping = Arc::clone(&stopping);
        async move {
            shutdown_signal().await;
            stopping.notify_one(); // kept until someone waits for it
        }
    };
    let server = axum::serve(listener, dispatcher(Arc::clone(&active)))
        .with_graceful_shutdown(signal)
        .into_future();
    let mut server = tokio::spawn(server);

    let started = async {
        match std::env::var("DATABASE_URL") {
            Ok(url) => lead(&url, default_config, retention)
                .await
                .map(|(state, leading)| (state, Some(leading))),
            Err(_) => {
                tracing::warn!(
                    "DATABASE_URL not set: running in memory, nothing survives a restart"
                );
                let mut sched = Scheduler::new(default_config, retention);
                sched.limit_unfinished(env_or("MAX_TASKS_IN_MEMORY", DEFAULT_MAX_IN_MEMORY));
                sched.limit_finished(env_or("MAX_FINISHED_IN_MEMORY", DEFAULT_MAX_FINISHED));
                Ok((
                    AppState::in_memory(sched).map_err(std::io::Error::other)?,
                    None,
                ))
            }
        }
    };
    let (state, renewal) = tokio::select! {
        r = started => r?,
        () = stopping.notified() => {
            tracing::info!("stopped before leading");
            return Ok(());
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
    let _ = active.set(api::router_with_token(Arc::clone(&state), token));
    tracing::info!("serving as leader");

    tokio::select! {
        served = &mut server => served.map_err(std::io::Error::other)??,
        () = async {
            stopping.notified().await;
            tokio::time::sleep(SHUTDOWN_GRACE).await;
        } => tracing::info!("closing requests still in progress"),
    }
    ticker.abort();
    if state.flush().await.is_err() {
        tracing::error!("final flush to the store did not complete");
    }
    if let Some(renewal) = renewal {
        // Hands over at once instead of letting a standby wait for the lease to run out.
        renewal.resign().await;
    }
    tracing::info!("orchestrator stopped");
    Ok(())
}

/// Leadership of a database: the task that renews the lease.
struct Leading {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Option<Leader>>,
}

impl Leading {
    async fn resign(self) {
        let _ = self.stop.send(());
        if let Ok(Some(leader)) = self.task.await {
            leader.resign().await;
            tracing::info!("resigned; a standby can take over at once");
        }
    }
}

/// Waits to lead the database at `url` as a warm standby, takes over and restores the state.
async fn lead(
    url: &str,
    default_config: QueueConfig,
    retention: Duration,
) -> std::io::Result<(Arc<AppState>, Leading)> {
    let pool_size = env_or("DATABASE_POOL_SIZE", 8);
    let lease = Duration::from_millis(env_or("LEADER_LEASE_MS", 5_000).max(500));
    let node = std::env::var("NODE_ID").unwrap_or_else(|_| {
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "orchestrator".into());
        format!("{host}-{}", std::process::id())
    });
    let standby = standby_with_retry(url, pool_size, &node, lease).await;
    let asked = Instant::now();
    let (store, leader) = standby.lead(Duration::from_millis(250)).await;
    let store = store.write_timeout(Duration::from_millis(env_or(
        "STORE_WRITE_TIMEOUT_MS",
        wo_store::DEFAULT_WRITE_TIMEOUT.as_millis() as u64,
    )));
    let lease_state = Lease::until(asked + lease_margin(lease));
    // Renew while loading: restoring a large state can take longer than the lease.
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let state_slot: Arc<OnceLock<Arc<AppState>>> = Arc::default();
    let task = tokio::spawn(renew(
        leader,
        Arc::clone(&lease_state),
        Arc::clone(&state_slot),
        stopped,
    ));

    let started = Instant::now();
    let hot = env_or("HOT_TASKS_PER_QUEUE", DEFAULT_HOT_PER_QUEUE);
    let snapshot = if hot > 0 {
        store.load_paged().await
    } else {
        store.load().await
    }
    .map_err(|err| {
        tracing::error!(%err, "cannot load state from the store");
        std::io::Error::other(err.to_string())
    })?;
    let (queues, tasks, graphs) = (
        snapshot.queues.len(),
        snapshot.tasks.len(),
        snapshot.graphs.len(),
    );
    let paged: u64 = snapshot.paged.iter().map(|p| p.count).sum();
    let (paged_counts, max_seq) = (snapshot.paged, snapshot.max_seq);
    let mut sched = Scheduler::restore(
        default_config,
        retention,
        snapshot.queues,
        snapshot.tasks,
        snapshot.graphs,
        Instant::now(),
    )
    .map_err(|err| {
        tracing::error!(%err, "cannot rebuild state from the store");
        std::io::Error::other(err.to_string())
    })?;
    for (name, config) in snapshot.resources {
        sched.restore_resource(name, config);
    }
    sched.raise_seq(max_seq);
    for count in paged_counts {
        sched.add_paged(count);
    }
    if hot > 0 {
        sched.enable_paging(hot);
    }
    sched.limit_unfinished(env_or("MAX_TASKS_IN_MEMORY", DEFAULT_MAX_IN_MEMORY));
    sched.limit_finished(env_or("MAX_FINISHED_IN_MEMORY", DEFAULT_MAX_FINISHED));
    tracing::info!(
        queues,
        tasks,
        graphs,
        paged,
        took_ms = started.elapsed().as_millis() as u64,
        "state restored from PostgreSQL"
    );
    let state =
        AppState::with_store_and_lease(sched, store, lease_state).map_err(std::io::Error::other)?;
    let _ = state_slot.set(Arc::clone(&state));
    Ok((state, Leading { stop, task }))
}

/// Serves a little less than the lease, so the clocks of this host and the database may
/// differ in rate a bit before a standby could take over while this one still serves.
fn lease_margin(lease: Duration) -> Duration {
    lease - lease / 10
}

/// Renews the lease every third of it. Exits the process when another orchestrator took
/// over (unless `EXIT_WHEN_REPLACED=false`), so its supervisor restarts it as a standby.
/// Returns the leadership when asked to stop, to resign it.
async fn renew(
    mut leader: Leader,
    lease: Arc<Lease>,
    state: Arc<OnceLock<Arc<AppState>>>,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) -> Option<Leader> {
    let every = leader.lease() / 3;
    loop {
        tokio::select! {
            _ = &mut stop => return Some(leader),
            () = tokio::time::sleep(every) => {}
        }
        let asked = Instant::now();
        // Replaced, or a background task failed: stop renewing, so a standby takes over.
        let stop = state.get().and_then(|s| s.stop_reason());
        let renewed = if stop.is_some() {
            Ok(false)
        } else {
            leader.renew().await
        };
        match renewed {
            Ok(true) => lease.extend_to(asked + lease_margin(leader.lease())),
            Ok(false) => {
                if let Some(s) = state.get() {
                    if stop.is_none() {
                        s.mark_replaced(); // the lease was lost
                    }
                    s.metrics.set_leader(false);
                }
                let why = stop
                    .unwrap_or_else(|| "another orchestrator has taken over the database".into());
                if env_or("EXIT_WHEN_REPLACED", true) {
                    tracing::error!(%why, "exiting so this one restarts as a standby");
                    std::process::exit(EXIT_REPLACED);
                }
                tracing::error!(%why, "no longer serving");
                return None;
            }
            Err(err) => tracing::warn!(%err, "cannot renew the leader lease; retrying"),
        }
    }
}

/// Exit code of an orchestrator that another one replaced.
const EXIT_REPLACED: i32 = 3;

/// The API once leading; before that, standby answers.
fn dispatcher(active: Arc<OnceLock<Router>>) -> Router {
    Router::new().fallback(move |req: Request| {
        let active = Arc::clone(&active);
        async move {
            match active.get() {
                Some(app) => match app.clone().oneshot(req).await {
                    Ok(res) => res,
                    Err(never) => match never {},
                },
                None => standby_answer(req.uri().path()),
            }
        }
    })
}

fn standby_answer(path: &str) -> Response {
    match path {
        "/healthz" => (StatusCode::OK, "standby").into_response(),
        "/readyz" => (StatusCode::SERVICE_UNAVAILABLE, "standby").into_response(),
        _ => api::not_leader(),
    }
}

/// The database may start after the orchestrator (e.g. in Compose), so keep trying.
async fn standby_with_retry(url: &str, pool_size: u32, node: &str, lease: Duration) -> Standby {
    let mut delay = Duration::from_millis(500);
    loop {
        match PgStore::standby(url, pool_size, node, lease).await {
            Ok(standby) => return standby,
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
