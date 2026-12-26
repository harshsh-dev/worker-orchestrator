//! Dead letters with stores that cannot keep them or fail: answers stay clear, nothing is
//! made twice, and a takeover is noticed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use wo_core::{Change, DeadLetter, QueueConfig, Scheduler, SubmitRequest, TaskId};
use wo_server::{api, state::AppState};
use wo_store::{DeadLetterEntry, DeadLetterQuery, Snapshot, Store, StoreError};

async fn serve(state: Arc<AppState>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(state);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

async fn call(base: &str, post: bool, path: &str) -> (u16, Value) {
    let http = reqwest::Client::new();
    let url = format!("{base}{path}");
    let req = if post {
        http.post(url).json(&json!({}))
    } else {
        http.get(url)
    };
    let res = req.send().await.unwrap();
    (
        res.status().as_u16(),
        res.json().await.unwrap_or(Value::Null),
    )
}

/// Leases one task and fails it for good; returns its id.
async fn fail_one(base: &str) -> String {
    let http = reqwest::Client::new();
    let t: Value = http
        .post(format!("{base}/v1/tasks"))
        .json(&json!({"queue": "q", "payload": 1, "max_attempts": 1}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = t["id"].as_str().unwrap().to_owned();
    let polled: Value = http
        .post(format!("{base}/v1/workers/poll"))
        .json(&json!({"queue": "q", "max_tasks": 1}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = polled["tasks"][0]["lease_token"].clone();
    let r = http
        .post(format!("{base}/v1/tasks/{id}/complete"))
        .json(&json!({"lease_token": token, "outcome": {"status": "failure", "error": "x"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    id
}

/// Keeps tasks but no dead letters: only what `Store` does by default.
#[derive(Clone)]
struct Plain;

impl Store for Plain {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        Ok(())
    }
}

#[tokio::test]
async fn without_dead_letters_a_failed_task_says_why_it_cannot_be_replayed() {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let base = serve(AppState::with_store(sched, Plain).unwrap()).await;
    let id = fail_one(&base).await;
    let (s, page) = call(&base, false, "/v1/queues/q/failed").await;
    assert_eq!((s, page["tasks"].clone()), (200, json!([])));
    let (s, e) = call(&base, true, &format!("/v1/tasks/{id}/replay")).await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (409, Some("no_dead_letter")),
        "{e}"
    );
    assert!(
        e["error"]["message"]
            .as_str()
            .unwrap()
            .contains("submit it again")
    );
    let (s, lin) = call(&base, false, &format!("/v1/tasks/{id}/lineage")).await;
    assert_eq!((s, lin["replays"].clone()), (200, json!([])));

    // What the defaults answer.
    let any = TaskId::new_v4();
    assert!(
        Plain
            .dead_letters(DeadLetterQuery::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(Plain.record_replay(any, any, 0).await.is_ok());
    assert_eq!(Plain.purge_dead_letters(u64::MAX, 10).await.unwrap(), 0);
}

/// Store calls for dead letters fail. Knows one dead letter, `letter`, if set; recording a
/// replay of it finds another orchestrator in charge.
#[derive(Clone)]
struct Failing {
    letter: Option<TaskId>,
}

fn unreachable_db() -> StoreError {
    StoreError::Database(sqlx::Error::PoolTimedOut)
}

impl Store for Failing {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        Ok(())
    }

    async fn dead_letters(&self, _: DeadLetterQuery) -> Result<Vec<DeadLetterEntry>, StoreError> {
        Err(unreachable_db())
    }

    async fn dead_letter(&self, id: TaskId) -> Result<Option<DeadLetterEntry>, StoreError> {
        match self.letter {
            None => Err(unreachable_db()),
            Some(l) if l == id => Ok(Some(DeadLetterEntry {
                letter: DeadLetter {
                    id,
                    queue: "q".into(),
                    graph: false,
                    error: None,
                    attempts: 1,
                    created_at_ms: 0,
                    failed_at_ms: 0,
                    request: SubmitRequest {
                        queue: "q".into(),
                        idempotency_ttl_ms: Some(0),
                        ..SubmitRequest::default()
                    },
                },
                replays: Vec::new(),
                replay_of: None,
            })),
            Some(_) => Ok(None),
        }
    }

    async fn record_replay(&self, _: TaskId, _: TaskId, _: u64) -> Result<(), StoreError> {
        Err(StoreError::NotOwner)
    }

    async fn replay_of(&self, _: TaskId) -> Result<Option<TaskId>, StoreError> {
        Err(unreachable_db())
    }

    async fn purge_dead_letters(&self, _: u64, _: u32) -> Result<u64, StoreError> {
        Err(unreachable_db())
    }
}

#[tokio::test]
async fn store_failures_answer_503() {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let base = serve(AppState::with_store(sched, Failing { letter: None }).unwrap()).await;
    let id = fail_one(&base).await;
    for (post, path) in [
        (false, "/v1/queues/q/failed".to_owned()),
        (true, format!("/v1/tasks/{id}/replay")),
        (false, format!("/v1/tasks/{id}/lineage")),
    ] {
        let (s, e) = call(&base, post, &path).await;
        assert_eq!(
            (s, e["error"]["code"].as_str()),
            (503, Some("store_unavailable")),
            "{path}"
        );
    }
    let (s, e) = call(&base, true, "/v1/queues/q/failed:replay").await;
    assert_eq!(s, 503, "{e}");
}

#[tokio::test]
async fn a_replay_that_cannot_be_recorded_stops_the_orchestrator() {
    let letter = TaskId::new_v4();
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let st = AppState::with_store(
        sched,
        Failing {
            letter: Some(letter),
        },
    )
    .unwrap();
    let base = serve(Arc::clone(&st)).await;
    // Lineage of a task that is no dead letter asks the store, which fails.
    let other = fail_one(&base).await;
    let (s, _) = call(&base, false, &format!("/v1/tasks/{other}/lineage")).await;
    assert_eq!(s, 503);

    let (s, e) = call(&base, true, &format!("/v1/tasks/{letter}/replay")).await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (503, Some("store_unavailable"))
    );
    assert!(st.is_replaced(), "another orchestrator owns the database");
}
