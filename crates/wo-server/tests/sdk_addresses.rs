//! The Rust SDK fails over between addresses however they are written: a default port,
//! upper-case scheme or host, or a trailing slash must not change the path it sends.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::Duration;

use wo_core::{QueueConfig, Scheduler, SubmitRequest};
use wo_server::{api, state::AppState};

async fn serve() -> u16 {
    let state = AppState::in_memory(Scheduler::new(
        QueueConfig::default(),
        Duration::from_secs(60),
    ))
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = api::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    port
}

#[tokio::test]
async fn failover_keeps_the_path_whatever_the_first_address_looks_like() {
    if std::net::TcpStream::connect("127.0.0.1:80").is_ok() {
        eprintln!("skipped: something listens on port 80");
        return;
    }
    let port = serve().await;
    // Nothing listens on port 80, so each request moves on to the live address. A URL
    // drops the default port (":80") and lower-cases the scheme, so its text is shorter
    // than the address it was built from.
    for first in [
        "http://127.0.0.1:80",
        "HTTP://127.0.0.1:80/",
        "http://127.0.0.1:80//",
    ] {
        let client = wo_sdk::Client::new(format!("{first},http://127.0.0.1:{port}")).unwrap();
        let task = client
            .submit(&SubmitRequest {
                queue: "q".into(),
                ..SubmitRequest::default()
            })
            .await
            .unwrap_or_else(|e| panic!("{first}: {e}"));
        let again = client.get(task.id).await.unwrap();
        assert_eq!(again.id, task.id, "{first}");
    }
}
