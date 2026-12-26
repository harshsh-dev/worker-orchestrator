//! End to end on PostgreSQL: an idempotency key keeps returning its task after the task was
//! removed by retention, also after a restart, and runs again only once its TTL is over.
//! Skipped unless `DATABASE_URL` is set.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler, Step};
use wo_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskState, Worker, WorkerConfig,
};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

const RETENTION: Duration = Duration::from_millis(300);

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_idem_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// An orchestrator on the database at `url`, restored from it, with a ticker.
async fn start(url: &str) -> (Client, Arc<AppState>, tokio::task::JoinHandle<()>) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let sched = Scheduler::restore(
        QueueConfig::default(),
        RETENTION,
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
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let ticker = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                state.tick();
            }
        })
    };
    let both = tokio::spawn(async move {
        let _ = tokio::join!(server, ticker);
    });
    (Client::new(format!("http://{addr}")).unwrap(), state, both)
}

struct Count(Arc<AtomicU32>);

impl Handler for Count {
    async fn handle(&self, _ctx: TaskContext) -> Result<Value, HandlerError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!("paid"))
    }
}

fn pay(key: &str, plan: bool) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({"amount": 10}),
        idempotency_key: Some(key.into()),
        plan: plan.then(|| Step::Sequence(vec![Step::block("q")])),
        ..SubmitRequest::default()
    }
}

#[tokio::test]
async fn a_key_returns_its_task_after_retention_and_restart() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let (mut client, state, server) = start(&url).await;
    let runs = Arc::new(AtomicU32::new(0));
    let worker = tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new("q"))
            .run(Arc::new(Count(Arc::clone(&runs))), std::future::pending()),
    );

    let mut first = Vec::new();
    for plan in [false, true] {
        let done = client
            .submit_and_wait(&pay("pay-1", plan), Duration::from_secs(10))
            .await
            .unwrap();
        assert_eq!(done.state, TaskState::Succeeded);
        first.push(done.id);
    }
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    // Past retention the tasks are gone, from memory and from the database.
    tokio::time::sleep(RETENTION + Duration::from_millis(300)).await;
    state.flush().await.unwrap();
    for id in &first {
        assert!(client.get(*id).await.is_err(), "task {id} is removed");
    }

    // Same answer from memory, and after a restart from the database.
    for round in ["memory", "database"] {
        for (i, plan) in [false, true].into_iter().enumerate() {
            let again = client.submit(&pay("pay-1", plan)).await.unwrap();
            assert_eq!(again.id, first[i], "{round}: no new task");
            assert_eq!(again.state, TaskState::Succeeded, "{round}");
            assert!(again.archived, "{round}");
        }
        if round == "memory" {
            worker.abort();
            server.abort();
            (client, _, _) = start(&url).await;
            tokio::spawn(
                Worker::new(client.clone(), WorkerConfig::new("q"))
                    .run(Arc::new(Count(Arc::clone(&runs))), std::future::pending()),
            );
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 2, "nothing ran a second time");
}

/// Expired keys run again and are deleted from the database.
#[tokio::test]
async fn an_expired_key_runs_again() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let (client, state, _server) = start(&url).await;
    client
        .configure_queue(
            "q",
            &QueueConfig {
                idempotency_ttl_ms: 1_000,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new("q"))
            .run(Arc::new(Count(Arc::clone(&runs))), std::future::pending()),
    );
    let first = client
        .submit_and_wait(&pay("k", false), Duration::from_secs(10))
        .await
        .unwrap();
    tokio::time::sleep(RETENTION + Duration::from_millis(300)).await;
    state.flush().await.unwrap();
    let again = client.submit(&pay("k", false)).await.unwrap();
    assert!(again.archived && again.id == first.id);

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let second = client
        .submit_and_wait(&pay("k", false), Duration::from_secs(10))
        .await
        .unwrap();
    assert_ne!(
        second.id, first.id,
        "past its TTL the key starts a new task"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    drop(state);
}
