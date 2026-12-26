//! End to end on PostgreSQL: a durable sleep and a delayed start survive restarts of both
//! the orchestrator and the worker, hold no worker slot or permit, and report their lag.
//! Skipped unless `DATABASE_URL` is set. `SLEEP_MS` sets the sleep (default 3 s; the
//! acceptance run uses 600000 for ten minutes).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler};
use wo_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskState, Worker, WorkerConfig,
};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_timer_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// An orchestrator restored from the database at `url`, ticking like the real server.
async fn start(url: &str) -> (Client, tokio::task::JoinHandle<()>, String) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let sched = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(600),
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    let state = AppState::with_store(sched, store).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    let handle = tokio::spawn(async move {
        let ticker = async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                state.tick();
            }
        };
        tokio::select! {
            served = axum::serve(listener, app).into_future() => served.unwrap(),
            () = ticker => {}
        }
    });
    let base = format!("http://{addr}");
    (Client::new(base.clone()).unwrap(), handle, base)
}

#[derive(Default)]
struct Counts {
    runs: AtomicU32,
    charges: AtomicU32,
}

/// "nap": charges once (a sub-block), sleeps, then answers. Anything else answers at once.
struct Napper {
    counts: Arc<Counts>,
    sleep: Duration,
}

impl Handler for Napper {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        if ctx.payload != json!("nap") {
            return Ok(json!("quick"));
        }
        self.counts.runs.fetch_add(1, Ordering::SeqCst);
        let counts = Arc::clone(&self.counts);
        let charge: String = ctx
            .sub_block("charge", |key| async move {
                counts.charges.fetch_add(1, Ordering::SeqCst);
                Ok(key)
            })
            .await?;
        ctx.sleep("cool-down", self.sleep).await?;
        Ok(json!({ "charge": charge, "attempt": ctx.attempt }))
    }
}

fn worker(client: &Client, napper: Napper) -> tokio::task::JoinHandle<()> {
    let config = WorkerConfig {
        concurrency: 1, // one slot: a sleeping task must not take it
        poll_wait: Duration::from_secs(1),
        ..WorkerConfig::new("q")
    };
    tokio::spawn(Worker::new(client.clone(), config).run(Arc::new(napper), std::future::pending()))
}

async fn wait_for(client: &Client, id: wo_core::TaskId, state: TaskState, within: Duration) {
    let until = Instant::now() + within;
    loop {
        let v = client.get(id).await.unwrap();
        if v.state == state {
            return;
        }
        assert!(
            Instant::now() < until,
            "still {:?}, want {state:?}",
            v.state
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_sleep_survives_restarts_of_orchestrator_and_worker() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let sleep = Duration::from_millis(
        std::env::var("SLEEP_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3_000),
    );
    let counts = Arc::new(Counts::default());
    let napper = || Napper {
        counts: Arc::clone(&counts),
        sleep,
    };
    let (client, server, _) = start(&url).await;
    client
        .configure_queue(
            "q",
            &QueueConfig {
                max_running: 1, // one permit: a sleeping task must not hold it
                lease_ms: 2_000,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let w = worker(&client, napper());
    let submit = |payload: &str, delay_ms: Option<u64>| SubmitRequest {
        queue: "q".into(),
        payload: json!(payload),
        delay_ms,
        ..SubmitRequest::default()
    };
    let started = Instant::now();
    let nap = client.submit(&submit("nap", None)).await.unwrap();
    let delayed = client
        .submit(&submit("later", Some(sleep.as_millis() as u64 / 2)))
        .await
        .unwrap();
    assert_eq!(delayed.state, TaskState::Sleeping);
    wait_for(&client, nap.id, TaskState::Sleeping, Duration::from_secs(5)).await;

    // The only permit and the worker's only slot are free while it sleeps.
    let quick = client
        .submit_and_wait(&submit("quick", None), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(quick.state, TaskState::Succeeded);
    let stats = client.queues().await.unwrap();
    let q = stats.iter().find(|q| q.name == "q").unwrap();
    assert_eq!((q.running, q.sleeping), (0, 2), "{q:?}");

    // Kill both while it sleeps, and keep them down for a while.
    server.abort();
    w.abort();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (client, _server, base) = start(&url).await;
    let _w = worker(&client, napper());

    wait_for(
        &client,
        nap.id,
        TaskState::Succeeded,
        sleep + Duration::from_secs(10),
    )
    .await;
    let took = started.elapsed();
    let done = client.get(nap.id).await.unwrap();
    assert!(took >= sleep, "woke after {took:?}, before {sleep:?}");
    assert_eq!(done.attempt, 1, "a sleep is not a retry");
    assert_eq!(done.result.unwrap()["attempt"], 1);
    assert_eq!(counts.charges.load(Ordering::SeqCst), 1, "charged once");
    assert_eq!(
        counts.runs.load(Ordering::SeqCst),
        2,
        "before and after the sleep"
    );
    wait_for(
        &client,
        delayed.id,
        TaskState::Succeeded,
        Duration::from_secs(5),
    )
    .await;

    // Both wake-ups were counted by the restarted orchestrator, with a small lag.
    let metrics = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let value = |name: &str| -> f64 {
        metrics
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{name}{{queue=\"q\"}} ")))
            .unwrap_or_else(|| panic!("{name} missing:\n{metrics}"))
            .parse()
            .unwrap()
    };
    assert_eq!(value("wo_timer_wake_lag_seconds_count"), 2.0);
    let lag = value("wo_timer_wake_lag_seconds_sum");
    assert!(lag < 0.5, "wake-up lag {lag} s");
    eprintln!("slept {sleep:?}; done after {took:?}; total wake-up lag {lag:.3} s");
}
