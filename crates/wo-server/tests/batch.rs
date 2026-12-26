//! Batch submit: per-task results, idempotency within and across batches, refusals of single
//! tasks, limits, and durability on PostgreSQL (skipped unless `DATABASE_URL` is set).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler, Step};
use wo_sdk::{Client, SubmitRequest, TaskState};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_batch_{}", uuid::Uuid::new_v4().simple());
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

async fn on_postgres(url: &str) -> (String, Arc<AppState>) {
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
    (serve(Arc::clone(&state)).await, state)
}

async fn post(base: &str, body: Value) -> (u16, Value) {
    post_to(base, "/v1/tasks:batch", body).await
}

async fn post_to(base: &str, path: &str, body: Value) -> (u16, Value) {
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

fn task(i: usize) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!(i),
        ..SubmitRequest::default()
    }
}

#[tokio::test]
async fn each_task_of_a_batch_has_its_own_result() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let (base, _state) = on_postgres(&url).await;
    let client = Client::new(&base).unwrap();
    let earlier = client
        .submit(&SubmitRequest {
            idempotency_key: Some("old".into()),
            ..task(0)
        })
        .await
        .unwrap();

    let (status, body) = post(
        &base,
        json!({"tasks": [
            {"queue": "q", "payload": 1},
            {"queue": "q", "payload": 2, "idempotency_key": "new"},
            {"queue": "q", "payload": 3, "idempotency_key": "new"},
            {"queue": "q", "payload": 4, "idempotency_key": "old"},
            {"queue": "q", "payload": 5, "on_failure": {"block": {"name": "undo"}}},
            {"queue": "q", "payload": 6, "plan": {"block": {"name": "x"}}},
        ]}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let r = body["results"].as_array().unwrap();
    let statuses: Vec<_> = r.iter().map(|x| x["status"].as_u64().unwrap()).collect();
    assert_eq!(statuses, [201, 201, 200, 200, 400, 201], "{body}");
    assert_eq!(
        r[1]["task"]["id"], r[2]["task"]["id"],
        "same key, same task"
    );
    assert_eq!(r[2]["created"], false);
    assert_eq!(r[3]["task"]["id"], json!(earlier.id), "a key from before");
    assert_eq!(r[4]["error"]["code"], "invalid_request");
    assert!(r[4].get("task").is_none());

    // Accepted tasks were committed: a new orchestrator on the database has them.
    let (base2, _state2) = on_postgres(&url).await;
    let again = Client::new(&base2).unwrap();
    for i in [0, 1, 5] {
        let id = r[i]["task"]["id"].as_str().unwrap().parse().unwrap();
        let state = again.get(id).await.unwrap().state;
        assert!(
            matches!(state, TaskState::Queued | TaskState::Running),
            "{state:?}"
        );
    }
}

#[tokio::test]
async fn limits_and_refusals() {
    let mut sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    sched.limit_unfinished(3);
    let base = serve(AppState::in_memory(sched).unwrap()).await;
    assert_eq!(post(&base, json!({"tasks": []})).await.0, 400);
    let too_many: Vec<_> = (0..1_001)
        .map(|i| json!({"queue": "q", "payload": i}))
        .collect();
    assert_eq!(post(&base, json!({"tasks": too_many})).await.0, 400);

    // Memory holds three: the rest of the batch is refused one by one, not as a whole.
    let five: Vec<_> = (0..5)
        .map(|i| json!({"queue": "q", "payload": i}))
        .collect();
    let (status, body) = post(&base, json!({"tasks": five})).await;
    assert_eq!(status, 200);
    let statuses: Vec<_> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["status"].as_u64().unwrap())
        .collect();
    assert_eq!(statuses, [201, 201, 201, 429, 429]);
    assert_eq!(body["results"][3]["error"]["code"], "overloaded");
}

#[tokio::test]
async fn the_sdk_splits_large_batches_and_keeps_order() {
    let base = serve(
        AppState::in_memory(Scheduler::new(
            QueueConfig::default(),
            Duration::from_secs(60),
        ))
        .unwrap(),
    )
    .await;
    let client = Client::new(&base).unwrap();
    client
        .configure_queue(
            "q",
            &QueueConfig {
                max_running: 10_000,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let mut requests: Vec<_> = (0..2_500).map(task).collect();
    requests[1_200].on_failure = Some(Step::block("undo")); // invalid: no plan
    let results = client.submit_batch(&requests).await.unwrap();
    assert_eq!(results.len(), 2_500);
    // Each result belongs to its request: lease everything back and match payloads.
    let mut payload_of = std::collections::HashMap::new();
    loop {
        let (_, polled) = post_to(
            &base,
            "/v1/workers/poll",
            json!({"queue": "q", "max_tasks": 1000, "wait_ms": 0}),
        )
        .await;
        let tasks = polled["tasks"].as_array().unwrap().clone();
        if tasks.is_empty() {
            break;
        }
        for t in tasks {
            payload_of.insert(t["id"].as_str().unwrap().to_owned(), t["payload"].clone());
        }
    }
    assert_eq!(payload_of.len(), 2_499);
    for (i, r) in results.iter().enumerate() {
        match r {
            Ok(view) => assert_eq!(payload_of[&view.id.to_string()], json!(i)),
            Err(wo_sdk::ClientError::Api { status, .. }) => {
                assert_eq!((i, status.as_u16()), (1_200, 400));
            }
            Err(err) => panic!("{err}"),
        }
    }
    // Sent again, tasks with keys are not created twice.
    let keyed: Vec<_> = (0..10)
        .map(|i| SubmitRequest {
            idempotency_key: Some(format!("k{i}")),
            ..task(i)
        })
        .collect();
    let first = client.submit_batch(&keyed).await.unwrap();
    let second = client.submit_batch(&keyed).await.unwrap();
    for (a, b) in first.iter().zip(&second) {
        assert_eq!(a.as_ref().unwrap().id, b.as_ref().unwrap().id);
    }
}
