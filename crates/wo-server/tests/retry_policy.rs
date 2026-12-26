//! Retry policies over HTTP: set per task and per block, shown in task details with the next
//! retry time, refused when invalid, and kept across a restart (PostgreSQL, skipped unless
//! `DATABASE_URL` is set).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_retry_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

async fn serve(state: Arc<AppState>) -> String {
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
    format!("http://{addr}")
}

fn sched() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

async fn on_postgres(url: &str) -> String {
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
    serve(AppState::with_store(sched, store).unwrap()).await
}

async fn post(base: &str, path: &str, body: Value) -> (u16, Value) {
    let res = reqwest::Client::new()
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    (
        res.status().as_u16(),
        res.json().await.unwrap_or(Value::Null),
    )
}

async fn get(base: &str, path: &str) -> Value {
    let res = reqwest::get(format!("{base}{path}")).await.unwrap();
    assert_eq!(res.status().as_u16(), 200);
    res.json().await.unwrap()
}

async fn submit(base: &str, body: Value) -> String {
    let (s, b) = post(base, "/v1/tasks", body).await;
    assert_eq!(s, 201, "{b}");
    b["id"].as_str().unwrap().to_owned()
}

/// Leases one task of queue q.
async fn lease(base: &str) -> Value {
    let (_, p) = post(
        base,
        "/v1/workers/poll",
        json!({"queue": "q", "max_tasks": 1, "wait_ms": 0}),
    )
    .await;
    p["tasks"][0].clone()
}

async fn fail(base: &str, task: &Value, error: &str) -> Value {
    let (s, b) = post(
        base,
        &format!("/v1/tasks/{}/complete", task["id"].as_str().unwrap()),
        json!({
            "lease_token": task["lease_token"],
            "outcome": {"status": "failure", "error": error, "retryable": true},
        }),
    )
    .await;
    assert_eq!(s, 200, "{b}");
    b
}

async fn configure(base: &str) {
    let res = reqwest::Client::new()
        .put(format!("{base}/v1/queues/q"))
        .json(&json!({"retry_backoff_ms": 100, "max_attempts": 3}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 200);
}

async fn details_and_errors(base: &str) {
    configure(base).await;
    let policy = json!({
        "initial_ms": 60_000, "multiplier": 1.5, "max_ms": 600_000, "max_attempts": 4,
        "non_retryable_errors": ["ValidationError"],
    });
    let id = submit(base, json!({"queue": "q", "retry": policy})).await;
    let task = lease(base).await;
    assert_eq!(task["id"], id.as_str());
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    fail(base, &task, "Timeout: slow").await;
    let view = get(base, &format!("/v1/tasks/{id}")).await;
    assert_eq!(view["state"], "retry_wait");
    assert_eq!(view["max_attempts"], 4);
    assert_eq!(
        view["retry"],
        json!({"initial_ms": 60_000, "multiplier": 1.5, "max_ms": 600_000, "max_attempts": 4,
               "non_retryable_errors": ["ValidationError"]})
    );
    let wait = view["next_retry_at_ms"].as_i64().unwrap() - before;
    assert!(
        (59_000..61_000).contains(&wait),
        "waits a minute, not {wait} ms"
    );

    // An error the policy names is final, even though the worker called it retryable.
    let id = submit(base, json!({"queue": "q", "retry": policy})).await;
    let task = lease(base).await;
    assert_eq!(task["id"], id.as_str());
    assert_eq!(
        fail(base, &task, "ValidationError: amount < 0").await["state"],
        "failed"
    );
    let view = get(base, &format!("/v1/tasks/{id}")).await;
    assert_eq!(
        (view["attempt"].clone(), view.get("next_retry_at_ms")),
        (json!(1), None)
    );

    // Without a policy, details show what the queue gives.
    let id = submit(base, json!({"queue": "q"})).await;
    assert_eq!(
        get(base, &format!("/v1/tasks/{id}")).await["retry"],
        json!({"initial_ms": 100, "multiplier": 2.0, "max_ms": 60_000, "max_attempts": 3})
    );
}

#[tokio::test]
async fn in_memory_details_and_errors() {
    details_and_errors(&serve(AppState::in_memory(sched()).unwrap()).await).await;
}

#[tokio::test]
async fn postgres_details_and_errors() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    details_and_errors(&on_postgres(&url).await).await;
}

#[tokio::test]
async fn invalid_policies_are_refused() {
    let base = serve(AppState::in_memory(sched()).unwrap()).await;
    for (body, message) in [
        (
            json!({"queue": "q", "retry": {"multiplier": 0.5}}),
            "retry.multiplier must be between 1 and 100",
        ),
        (
            json!({"queue": "q", "max_attempts": 2, "retry": {"max_attempts": 3}}),
            "retry.max_attempts and max_attempts differ; set one",
        ),
        (
            json!({"queue": "q", "plan": {"block": {"name": "a", "retry": {"non_retryable_errors": [""]}}}}),
            "block retry.non_retryable_errors may not contain an empty text",
        ),
    ] {
        let (s, b) = post(&base, "/v1/tasks", body).await;
        assert_eq!(
            (s, b["error"]["code"].clone()),
            (400, json!("invalid_request")),
            "{b}"
        );
        assert_eq!(b["error"]["message"], format!("invalid request: {message}"));
    }
}

#[tokio::test]
async fn policies_survive_a_takeover() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let base = on_postgres(&url).await;
    configure(&base).await;
    let single = submit(
        &base,
        json!({"queue": "q", "retry": {"initial_ms": 120_000, "non_retryable_errors": ["Bad"]}}),
    )
    .await;
    let task = lease(&base).await;
    fail(&base, &task, "boom").await;
    let before = get(&base, &format!("/v1/tasks/{single}")).await;
    let graph = submit(
        &base,
        json!({
            "queue": "q",
            "retry": {"multiplier": 3.0},
            "plan": {"sequence": [
                {"block": {"name": "a", "retry": {"initial_ms": 5_000, "max_attempts": 2}}},
            ]},
        }),
    )
    .await;

    // The policy is stored with the task, beside the queue's settings.
    let mut db = sqlx::PgConnection::connect(&url).await.unwrap();
    let (stored,): (Value,) = sqlx::query_as("SELECT retry FROM wo_tasks WHERE id = $1::uuid")
        .bind(&single)
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(
        stored,
        json!({"initial_ms": 120_000, "non_retryable_errors": ["Bad"]})
    );

    // Another orchestrator takes over the database.
    let base2 = on_postgres(&url).await;
    let after = get(&base2, &format!("/v1/tasks/{single}")).await;
    assert_eq!(after["retry"], before["retry"]);
    let drift =
        after["next_retry_at_ms"].as_i64().unwrap() - before["next_retry_at_ms"].as_i64().unwrap();
    assert!(drift.abs() <= 1, "next retry moved by {drift} ms");
    assert_eq!(
        get(&base2, &format!("/v1/tasks/{graph}")).await["retry"]["multiplier"],
        3.0
    );

    // The block's policy, merged with its task's, holds after the takeover.
    let block = lease(&base2).await;
    assert_eq!(block["block"], "a");
    let view = get(
        &base2,
        &format!("/v1/tasks/{}", block["id"].as_str().unwrap()),
    )
    .await;
    assert_eq!(
        view["retry"],
        json!({"initial_ms": 5_000, "multiplier": 3.0, "max_ms": 60_000, "max_attempts": 2})
    );
}
