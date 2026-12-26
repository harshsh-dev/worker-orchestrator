//! End to end on PostgreSQL: a worker that hangs but keeps heartbeating loses its attempt
//! at `timeout_ms`, also across an orchestrator restart, and the task's key is freed.
//! Skipped unless `DATABASE_URL` is set.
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
    let name = format!("wo_timeout_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// An orchestrator restored from the database at `url`, with a fast ticker.
async fn start(url: &str) -> (Client, tokio::task::JoinHandle<()>, String) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let sched = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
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
                tokio::time::sleep(Duration::from_millis(20)).await;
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

/// Hangs on payload "hang" (while the SDK keeps heartbeating), answers otherwise.
struct Hang(Arc<AtomicU32>);

impl Handler for Hang {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if ctx.payload == json!("hang") {
            std::future::pending::<()>().await;
        }
        Ok(json!("done"))
    }
}

#[tokio::test]
async fn a_hung_attempt_times_out_and_frees_its_key() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let (client, server, _) = start(&url).await;
    // Leases of 3 s with heartbeats every second: only the timeout can end the attempt.
    client
        .configure_queue(
            "q",
            &QueueConfig {
                lease_ms: 3_000,
                retry_backoff_ms: 100,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    let worker = tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new("q"))
            .run(Arc::new(Hang(Arc::clone(&runs))), std::future::pending()),
    );
    let request = |payload: &str| SubmitRequest {
        queue: "q".into(),
        payload: json!(payload),
        concurrency_key: Some("account-1".into()),
        timeout_ms: Some(1_500),
        max_attempts: Some(2),
        ..SubmitRequest::default()
    };
    let started = Instant::now();
    let hung = client.submit(&request("hang")).await.unwrap();
    let next = client.submit(&request("ok")).await.unwrap();

    // Restart the orchestrator during the first attempt: the deadline is in the database.
    tokio::time::sleep(Duration::from_millis(500)).await;
    server.abort();
    worker.abort();
    let (client, _server, base) = start(&url).await;
    tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new("q"))
            .run(Arc::new(Hang(Arc::clone(&runs))), std::future::pending()),
    );

    let done = loop {
        let v = client.get(hung.id).await.unwrap();
        if v.state.is_terminal() {
            break v;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{v:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let took = started.elapsed();
    assert_eq!(done.state, TaskState::Failed);
    assert_eq!(done.attempt, 2);
    assert!(done.error.unwrap().contains("timeout_ms (1500 ms)"));
    assert!(
        took >= Duration::from_millis(3_000) && took < Duration::from_millis(5_000),
        "two attempts of 1.5 s, not leases of 3 s or more: {took:?}"
    );

    let after = client
        .submit_and_wait(&request("ok"), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(after.state, TaskState::Succeeded);
    let next = client.get(next.id).await.unwrap();
    assert_eq!(next.state, TaskState::Succeeded, "the key was freed");
    // Counted after the restart: the second attempt's timeout, by block and kind.
    let metrics = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics.contains(r#"wo_task_timeouts_total{block="q",kind="attempt",queue="q"} "#),
        "{metrics}"
    );
}
