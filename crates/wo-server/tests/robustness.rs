//! End to end: brief outages do not lose finished work, and input the store cannot hold
//! is refused instead of blocking every later write.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler};
use wo_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskState, TaskView, Worker,
    WorkerConfig,
};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

/// Answers 503 to the first `failures` completion reports.
struct Outage {
    failures: Mutex<u32>,
    /// Apply the report before failing, as when only the response is lost.
    applied: bool,
}

impl Outage {
    fn take(&self) -> bool {
        let mut left = self.failures.lock().unwrap();
        let fail = *left > 0;
        *left = left.saturating_sub(1);
        fail
    }
}

async fn outage(State(o): State<Arc<Outage>>, req: Request, next: Next) -> Response {
    let hit = req.uri().path().ends_with("/complete") && o.take();
    if !hit {
        return next.run(req).await;
    }
    if o.applied {
        next.run(req).await;
    }
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}

fn scheduler() -> Scheduler {
    Scheduler::new(wo_core::QueueConfig::default(), Duration::from_secs(60))
}

async fn serve(state: Arc<AppState>, o: Outage) -> Client {
    let app = api::router(state).layer(middleware::from_fn_with_state(Arc::new(o), outage));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Client::new(format!("http://{addr}")).unwrap()
}

struct Work {
    runs: Arc<AtomicU32>,
}

impl Handler for Work {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        match ctx.payload.as_str() {
            Some("nul-result") => Ok(json!("a\0b")),
            Some("nul-error") => Err(HandlerError::fatal("a\0b")),
            Some("nul-checkpoint") => ctx.sub_block("s", |_| async { Ok(json!("a\0b")) }).await,
            _ => Ok(json!("done")),
        }
    }
}

/// Runs one task to its end; returns it and how often the handler ran.
async fn run_one(payload: &str, failures: u32, applied: bool) -> (TaskView, u32) {
    let o = Outage {
        failures: Mutex::new(failures),
        applied,
    };
    let client = serve(AppState::in_memory(scheduler()).unwrap(), o).await;
    let runs = Arc::new(AtomicU32::new(0));
    let work = Arc::new(Work {
        runs: Arc::clone(&runs),
    });
    let worker = tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new("q")).run(work, std::future::pending()),
    );
    let started = Instant::now();
    let req = SubmitRequest {
        queue: "q".into(),
        payload: json!(payload),
        ..SubmitRequest::default()
    };
    let view = client
        .submit_and_wait(&req, Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "must not wait for the 30 s lease"
    );
    // Leave time for a wrong second run to show up.
    tokio::time::sleep(Duration::from_millis(300)).await;
    worker.abort();
    (view, runs.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_completion_is_reported_again_after_an_outage() {
    for applied in [false, true] {
        let (view, runs) = run_one("ok", 2, applied).await;
        assert_eq!(view.state, TaskState::Succeeded, "applied: {applied}");
        assert_eq!(view.result, Some(json!("done")));
        assert_eq!(runs, 1);
    }
}

#[tokio::test]
async fn unstorable_handler_output_fails_the_task_at_once() {
    for (payload, error) in [
        ("nul-result", "outcome rejected"),
        ("nul-checkpoint", "was rejected"),
        ("nul-error", "a\u{FFFD}b"),
    ] {
        let (view, runs) = run_one(payload, 0, false).await;
        assert_eq!(view.state, TaskState::Failed, "{payload}");
        assert!(view.error.unwrap().contains(error), "{payload}");
        assert_eq!(runs, 1, "{payload}");
    }
}

#[tokio::test]
async fn unstorable_input_does_not_block_the_store() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let name = format!("wo_input_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    let store = PgStore::connect(&format!("{base}/{name}"), 4)
        .await
        .unwrap();
    store.load().await.unwrap();
    let o = Outage {
        failures: Mutex::new(0),
        applied: false,
    };
    let client = serve(AppState::with_store(scheduler(), store).unwrap(), o).await;
    // Random, so PostgreSQL cannot compress it to fit its index.
    let key = |len: usize| {
        let mut k = String::new();
        while k.len() < len {
            k.push_str(&uuid::Uuid::new_v4().simple().to_string());
        }
        k.truncate(len);
        Some(k)
    };
    let req = |payload: Value, idempotency_key| SubmitRequest {
        queue: "q".repeat(128),
        payload,
        idempotency_key,
        ..SubmitRequest::default()
    };
    for bad in [req(json!("a\0b"), None), req(json!(1), key(8_000))] {
        let err = client.submit(&bad).await.unwrap_err().to_string();
        assert!(err.contains("invalid_request"), "{err}");
    }
    // Acknowledged only once committed, so this fails if the writer is stuck.
    client.submit(&req(json!(1), key(2_048))).await.unwrap();
}

#[tokio::test]
async fn with_a_token_only_its_holders_can_use_the_api() {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let app = api::router_with_token(AppState::in_memory(sched).unwrap(), Some("s3cret".into()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let request = SubmitRequest {
        queue: "q".into(),
        ..SubmitRequest::default()
    };

    let open = Client::new(&base).unwrap();
    for client in [
        open.clone(),
        open.clone().with_token("s3cre").unwrap(),
        open.clone().with_token("s3cret2").unwrap(),
    ] {
        let err = client.submit(&request).await.unwrap_err().to_string();
        assert!(err.contains("401"), "{err}");
    }
    let client = open.with_token("s3cret").unwrap();
    let task = client.submit(&request).await.unwrap();
    assert_eq!(client.get(task.id).await.unwrap().id, task.id);
    assert_eq!(client.queues().await.unwrap().len(), 1);
    assert!(!format!("{client:?}").contains("s3cret"));

    for path in ["healthz", "metrics"] {
        let r = reqwest::get(format!("{base}/{path}")).await.unwrap();
        assert_eq!(r.status(), 200, "{path} needs no token");
    }
}

#[tokio::test]
async fn polling_made_up_queues_adds_no_metrics() {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let st = AppState::in_memory(sched).unwrap();
    let app = api::router(std::sync::Arc::clone(&st));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/workers/poll", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for i in 0..3 {
        let body = serde_json::json!({ "queue": format!("junk{i}"), "max_tasks": 1 });
        let r = reqwest::Client::new().post(&url).json(&body).send().await;
        assert_eq!(r.unwrap().status(), 200);
    }
    let page = st.metrics.render();
    assert!(!page.contains("junk"), "{page}");
    assert!(page.contains("(unknown)"));
}
