//! Workers only get tasks whose submit a crash can no longer undo.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::watch;
use wo_core::{Change, Outcome, QueueConfig, Scheduler, Step, SubmitRequest, TaskId};
use wo_server::{api, state::AppState};
use wo_store::{Snapshot, Store, StoreError};

/// Commits only while the gate is open.
struct GatedStore(watch::Receiver<bool>);

impl Store for GatedStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        self.0.clone().wait_for(|open| *open).await.unwrap();
        Ok(())
    }
}

fn server(open: bool) -> (Arc<AppState>, watch::Sender<bool>) {
    let (gate, rx) = watch::channel(open);
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    (AppState::with_store(sched, GatedStore(rx)), gate)
}

fn submit(st: &AppState, plan: Option<Step>) -> TaskId {
    let req = SubmitRequest {
        queue: "q".into(),
        plan,
        ..SubmitRequest::default()
    };
    st.run(|inner, now| inner.sched.submit(req, now).unwrap().0.id)
}

#[tokio::test]
async fn an_uncommitted_task_reaches_a_waiting_worker_once_committed() {
    let (st, gate) = server(false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/workers/poll", listener.local_addr().unwrap());
    let app = api::router(Arc::clone(&st));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let id = submit(&st, None);
    let poll = tokio::spawn(async move {
        let body = json!({"queue": "q", "max_tasks": 10, "wait_ms": 20_000});
        let r = reqwest::Client::new().post(url).json(&body).send().await;
        r.unwrap().json::<Value>().await.unwrap()
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!poll.is_finished(), "the submit is not committed yet");

    let opened = Instant::now();
    gate.send(true).unwrap();
    let got = poll.await.unwrap();
    assert_eq!(got["tasks"][0]["id"], json!(id));
    assert!(
        opened.elapsed() < Duration::from_secs(5),
        "the commit must wake the worker"
    );
}

#[tokio::test]
async fn committed_work_continues_while_the_store_is_stuck() {
    let (st, gate) = server(true);
    let plan = Step::sequence([Step::block("a"), Step::block("b")]);
    submit(&st, Some(plan));
    st.flush().await.unwrap();
    gate.send(false).unwrap();
    submit(&st, None); // not committed

    let mut tasks = st.lease("q", 10);
    assert_eq!(tasks.len(), 1);
    let a = tasks.remove(0);
    let done = Outcome::Success {
        result: Value::Null,
    };
    st.run(|inner, now| {
        inner
            .sched
            .complete(a.id, a.lease_token, done, now)
            .unwrap();
    });
    let tasks = st.lease("q", 10);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].block.as_deref(), Some("b"));
}
