//! The outbox relay on PostgreSQL, against an orchestrator on PostgreSQL. Skipped unless
//! `DATABASE_URL` is set.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
#![cfg(unix)]

use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::{Connection, PgConnection};
use wo_core::{QueueConfig, Scheduler};
use wo_outbox::{PgOutbox, Relay};
use wo_sdk::{Client, Handler, HandlerError, SubmitRequest, TaskContext, Worker, WorkerConfig};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn fresh_db(prefix: &str) -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
    let mut admin = PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// An orchestrator on its own database; returns its address.
async fn orchestrator() -> Option<String> {
    let url = fresh_db("wo_orch").await?;
    let store = PgStore::connect(&url, 4).await.unwrap();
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
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    Some(format!("http://{addr}"))
}

/// The service's database, with the outbox table.
async fn service_db() -> (String, PgConnection) {
    let url = fresh_db("wo_service").await.unwrap();
    let mut conn = PgConnection::connect(&url).await.unwrap();
    wo_outbox::setup(&mut conn, "wo_outbox").await.unwrap();
    sqlx::query("CREATE TABLE orders (id BIGINT PRIMARY KEY, key TEXT NOT NULL)")
        .execute(&mut conn)
        .await
        .unwrap();
    (url, conn)
}

fn order(n: i64, key: &str) -> SubmitRequest {
    SubmitRequest {
        queue: "orders".into(),
        payload: json!({"order": n, "key": key}),
        concurrency_key: Some(key.into()),
        ..SubmitRequest::default()
    }
}

/// Writes an order and its task in one transaction, as a service does.
async fn place(conn: &mut PgConnection, n: i64, key: &str, commit: bool) {
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("INSERT INTO orders (id, key) VALUES ($1, $2)")
        .bind(n)
        .bind(key)
        .execute(&mut *tx)
        .await
        .unwrap();
    wo_outbox::enqueue(&mut *tx, "wo_outbox", &order(n, key))
        .await
        .unwrap();
    if commit {
        tx.commit().await.unwrap();
    } else {
        tx.rollback().await.unwrap();
    }
}

/// Records every run of each order, and the start order per key.
#[derive(Default)]
struct Seen {
    runs: Mutex<HashMap<i64, u32>>,
    per_key: Mutex<HashMap<String, Vec<i64>>>,
}

struct Record(Arc<Seen>);

impl Handler for Record {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let seen = &self.0;
        let n = ctx.payload["order"].as_i64().unwrap();
        let key = ctx.payload["key"].as_str().unwrap().to_owned();
        *seen.runs.lock().unwrap().entry(n).or_default() += 1;
        seen.per_key.lock().unwrap().entry(key).or_default().push(n);
        tokio::time::sleep(Duration::from_millis(1)).await;
        Ok(json!(n))
    }
}

async fn outbox_len(conn: &mut PgConnection, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
        .fetch_one(conn)
        .await
        .unwrap()
}

#[tokio::test]
async fn only_committed_rows_become_tasks_and_refused_ones_are_set_aside() {
    let Some(orch) = orchestrator().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let (url, mut conn) = service_db().await;
    place(&mut conn, 1, "a", true).await;
    place(&mut conn, 2, "a", false).await; // rolled back: no task
    place(&mut conn, 3, "b", true).await;
    // Not a task, and a task the orchestrator refuses.
    sqlx::query("INSERT INTO wo_outbox (task) VALUES ('{\"nope\": 1}'), ($1)")
        .bind(json!({"queue": "orders", "on_failure": {"block": {"name": "x"}}}))
        .execute(&mut conn)
        .await
        .unwrap();

    let client = Client::new(&orch).unwrap();
    let mut relay = Relay::new(PgOutbox::new(&url, "wo_outbox").unwrap(), client.clone());
    assert_eq!(relay.step().await.unwrap(), 4);
    assert_eq!(outbox_len(&mut conn, "wo_outbox").await, 0);
    assert_eq!(outbox_len(&mut conn, "wo_outbox_failed").await, 2);
    let queued = client.queues().await.unwrap();
    let orders = queued.iter().find(|q| q.name == "orders").unwrap();
    assert_eq!(orders.ready + orders.key_blocked, 2, "orders 1 and 3 only");
}

#[tokio::test]
async fn a_second_relay_waits_for_the_first() {
    let Some(orch) = orchestrator().await else {
        return;
    };
    let (url, mut conn) = service_db().await;
    let client = Client::new(&orch).unwrap();
    let mut first = Relay::new(PgOutbox::new(&url, "wo_outbox").unwrap(), client.clone());
    place(&mut conn, 1, "a", true).await;
    assert_eq!(first.step().await.unwrap(), 1);
    let mut second = Relay::new(PgOutbox::new(&url, "wo_outbox").unwrap(), client);
    place(&mut conn, 2, "a", true).await;
    let waiting = tokio::time::timeout(Duration::from_millis(500), second.step()).await;
    assert!(
        waiting.is_err(),
        "the second relay must wait while the first is active"
    );
    drop(first); // its connection, and so its lock, goes away
    let took = tokio::time::timeout(Duration::from_secs(5), second.step()).await;
    assert_eq!(took.unwrap().unwrap(), 1);
}

/// A relay process, killed when dropped.
struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn relay_process(url: &str, orch: &str) -> Proc {
    Proc(
        Command::new(env!("CARGO_BIN_EXE_wo-relay"))
            .env("OUTBOX_DATABASE_URL", url)
            .env("ORCH_URL", orch)
            .env("OUTBOX_BATCH", "50")
            .env("RUST_LOG", "warn")
            .env_remove("API_TOKEN")
            .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_relays_never_run_an_order_twice_and_keep_key_order() {
    const ORDERS: i64 = 3_000;
    let Some(orch) = orchestrator().await else {
        return;
    };
    let (url, mut conn) = service_db().await;
    let client = Client::new(&orch).unwrap();
    client
        .configure_queue(
            "orders",
            &QueueConfig {
                max_running: 200,
                max_per_key: 1,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let seen = Arc::new(Seen::default());
    let worker = tokio::spawn(
        Worker::new(
            client.clone(),
            WorkerConfig {
                concurrency: 100,
                poll_wait: Duration::from_millis(200),
                ..WorkerConfig::new("orders")
            },
        )
        .run(Arc::new(Record(Arc::clone(&seen))), std::future::pending()),
    );

    // Two relays, one active; the active one is killed now and then, and replaced.
    let mut relays = vec![relay_process(&url, &orch), relay_process(&url, &orch)];
    let writer = {
        let url = url.clone();
        tokio::spawn(async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            for n in 0..ORDERS {
                place(&mut conn, n, &format!("k{}", n % 20), true).await;
            }
        })
    };
    let mut kills = 0;
    while !writer.is_finished() || outbox_len(&mut conn, "wo_outbox").await > 0 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut killed = relays.remove(0);
        let _ = killed.0.kill(); // SIGKILL, mid-batch or not
        let _ = killed.0.wait();
        kills += 1;
        relays.push(relay_process(&url, &orch));
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while (seen.runs.lock().unwrap().len() as i64) < ORDERS {
        assert!(
            Instant::now() < deadline,
            "only {} orders ran",
            seen.runs.lock().unwrap().len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await; // anything running twice shows now
    worker.abort();
    let runs = seen.runs.lock().unwrap();
    let twice: Vec<_> = runs.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "ran twice: {twice:?}");
    for (key, orders) in seen.per_key.lock().unwrap().iter() {
        assert!(
            orders.windows(2).all(|w| w[0] < w[1]),
            "key {key}: {orders:?}"
        );
    }
    eprintln!("{ORDERS} orders, each ran once, in key order, across {kills} relay kills");
    assert!(kills >= 3, "the test must kill relays: {kills}");
}
