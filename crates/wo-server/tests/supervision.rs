//! A background task that panics does not leave a leader that only looks healthy: the
//! orchestrator reports itself failed, so it is restarted and a standby takes over.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use wo_core::{Change, QueueConfig, Scheduler};
use wo_server::{api, state::AppState};
use wo_store::{Snapshot, Store, StoreError};

/// Panics in the method named by `fails`.
#[derive(Clone)]
struct PanickingStore {
    fails: &'static str,
}

impl Store for PanickingStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        assert_ne!(self.fails, "apply", "store writer bug");
        Ok(())
    }

    async fn purge_keys(&self, _: u64, _: u32) -> Result<u64, StoreError> {
        assert_ne!(self.fails, "purge_keys", "purge bug");
        Ok(0)
    }
}

async fn serve(state: Arc<AppState>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(state);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

async fn status(base: &str, path: &str) -> (u16, String) {
    let res = reqwest::get(format!("{base}{path}")).await.unwrap();
    (res.status().as_u16(), res.text().await.unwrap())
}

/// Waits until `/healthz` answers 503, at most 5 s.
async fn until_unhealthy(base: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (code, body) = status(base, "/healthz").await;
        if code == 503 {
            return body;
        }
        assert!(Instant::now() < deadline, "still healthy: {code} {body}");
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn state(fails: &'static str) -> Arc<AppState> {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    AppState::with_store(sched, PanickingStore { fails }).unwrap()
}

#[tokio::test]
async fn a_panicking_store_writer_makes_the_orchestrator_unhealthy() {
    let st = state("apply");
    let base = serve(Arc::clone(&st)).await;
    assert_eq!(status(&base, "/healthz").await.0, 200);
    assert_eq!(status(&base, "/readyz").await.0, 200);

    // The submit's changes reach the writer, which panics.
    let res = reqwest::Client::new()
        .post(format!("{base}/v1/tasks"))
        .json(&json!({"queue": "q"}))
        .send()
        .await
        .unwrap();
    assert_ne!(res.status().as_u16(), 201, "not durable, so not accepted");

    let why = until_unhealthy(&base).await;
    assert!(why.contains("store writer"), "{why}");
    assert_eq!(status(&base, "/readyz").await.0, 503);
    assert_eq!(st.failed_task(), Some("store writer"));
    assert!(!st.is_serving());
}

#[tokio::test(start_paused = true)]
async fn any_panicking_background_task_is_reported() {
    let st = state("purge_keys");
    assert_eq!(st.failed_task(), None);
    // The purge runs on its first tick; paused time lets it run at once.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    while st.failed_task().is_none() {
        assert!(tokio::time::Instant::now() < deadline, "never reported");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(st.failed_task(), Some("key purge"));
    assert!(!st.is_serving());
}
