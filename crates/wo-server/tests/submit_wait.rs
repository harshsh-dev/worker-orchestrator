//! A submit with `wait_ms` answers with the outcome if the task ends in time, and with
//! 202 and the task as it is otherwise.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::Duration;

use serde_json::{Value, json};
use wo_core::{QueueConfig, Scheduler};
use wo_server::{api, state::AppState};

async fn server() -> String {
    let st = AppState::in_memory(Scheduler::new(
        QueueConfig::default(),
        Duration::from_secs(60),
    ))
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, api::router(st)).await.unwrap() });
    format!("http://{addr}")
}

async fn post(base: &str, path: &str, body: Value) -> (u16, Value) {
    let r = reqwest::Client::new()
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    (r.status().as_u16(), r.json().await.unwrap())
}

#[tokio::test]
async fn a_waiting_submit_answers_in_time() {
    let base = server().await;
    // Nobody works: after the wait, the task is still queued.
    let (s, t) = post(
        &base,
        "/v1/tasks",
        json!({"queue": "q", "payload": 1, "wait_ms": 100}),
    )
    .await;
    assert_eq!((s, t["state"].as_str()), (202, Some("queued")), "{t}");
    assert_eq!(t["created"], true);

    // A worker finishes it while the submit waits.
    let worker = {
        let base = base.clone();
        tokio::spawn(async move {
            loop {
                let (_, p) = post(
                    &base,
                    "/v1/workers/poll",
                    json!({"queue": "q", "max_tasks": 10, "wait_ms": 1000}),
                )
                .await;
                for t in p["tasks"].as_array().unwrap() {
                    let id = t["id"].as_str().unwrap();
                    post(
                        &base,
                        &format!("/v1/tasks/{id}/complete"),
                        json!({"lease_token": t["lease_token"],
                               "outcome": {"status": "success", "result": t["payload"]}}),
                    )
                    .await;
                    if t["payload"] == 2 {
                        return;
                    }
                }
            }
        })
    };
    let (s, t) = post(
        &base,
        "/v1/tasks",
        json!({"queue": "q", "payload": 2, "wait_ms": 10000}),
    )
    .await;
    assert_eq!((s, t["state"].as_str()), (200, Some("succeeded")), "{t}");
    assert_eq!(t["result"], 2);
    worker.await.unwrap();
}
