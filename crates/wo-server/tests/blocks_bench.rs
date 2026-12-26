//! Cost of blocks and sub-blocks against a real PostgreSQL, in-process.
//! `DATABASE_URL=postgres://wo:wo@localhost:5432/wo cargo test --release -p wo-server --test blocks_bench -- --ignored --nocapture`
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::Scheduler;
use wo_sdk::{
    Client, Handler, HandlerError, QueueConfig, Step, SubmitRequest, TaskContext, Worker,
    WorkerConfig,
};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn server_with_store(url: &str) -> String {
    let name = format!("wo_bench_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').map_or(url, |(b, _)| b);
    let store = PgStore::connect(&format!("{base}/{name}"), 8)
        .await
        .unwrap();
    store.load().await.unwrap();
    let state = AppState::with_store(
        Scheduler::new(QueueConfig::default(), Duration::from_secs(600)),
        store,
    )
    .unwrap();
    let ticker = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            ticker.tick();
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, api::router(state)).await.unwrap();
    });
    format!("http://{addr}")
}

/// Every block records `subs` sub-blocks.
struct Steps {
    subs: usize,
}

impl Handler for Steps {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        for i in 0..self.subs {
            ctx.sub_block(&format!("s{i}"), |_| async move { Ok(i) })
                .await?;
        }
        Ok(Value::Null)
    }
}

async fn run(
    base: &str,
    queue: &str,
    n: usize,
    callers: usize,
    plan: Option<Step>,
    subs: usize,
) -> f64 {
    let client = Client::new(base).unwrap();
    client
        .configure_queue(
            queue,
            &QueueConfig {
                max_running: 1_000,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let cfg = WorkerConfig {
            concurrency: 250,
            poll_wait: Duration::from_millis(500),
            ..WorkerConfig::new(queue)
        };
        workers.push(tokio::spawn(
            Worker::new(client.clone(), cfg).run(Arc::new(Steps { subs }), std::future::pending()),
        ));
    }
    let t0 = Instant::now();
    let mut joins = Vec::new();
    for chunk in 0..callers {
        let client = client.clone();
        let plan = plan.clone();
        let queue = queue.to_owned();
        joins.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            for i in 0..n / callers {
                let t = Instant::now();
                let v = client
                    .submit_and_wait(
                        &SubmitRequest {
                            queue: queue.clone(),
                            payload: json!({"c": chunk, "i": i}),
                            plan: plan.clone(),
                            ..SubmitRequest::default()
                        },
                        Duration::from_secs(30),
                    )
                    .await
                    .unwrap();
                assert!(v.state.is_terminal(), "{v:?}");
                lat.push(t.elapsed());
            }
            lat
        }));
    }
    let mut lat = Vec::new();
    for j in joins {
        lat.extend(j.await.unwrap());
    }
    let took = t0.elapsed();
    lat.sort();
    let p = |q: f64| lat[((lat.len() as f64 * q) as usize).min(lat.len() - 1)];
    let rate = n as f64 / took.as_secs_f64();
    eprintln!(
        "{queue:>22} x{callers:<3}: {n} tasks in {took:.2?} = {rate:>6.0} tasks/s, end-to-end p50 {:.1?} p99 {:.1?}",
        p(0.5),
        p(0.99)
    );
    for w in workers {
        w.abort();
    }
    rate
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark; needs DATABASE_URL"]
async fn blocks_overhead() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    let base = server_with_store(&url).await;
    let seq3 = || Step::sequence([Step::block("a"), Step::block("b"), Step::block("c")]);
    let fan = || {
        Step::sequence([
            Step::block("a"),
            Step::parallel([Step::block("p1"), Step::block("p2"), Step::block("p3")]),
            Step::block("b"),
        ])
    };
    // Latency with one caller (no queueing), then throughput with 200 callers.
    for (callers, n) in [(1, 300), (200, 4_000)] {
        run(&base, "plain", n, callers, None, 0).await;
        run(&base, "plain-2-subblocks", n, callers, None, 2).await;
        run(&base, "seq-3-blocks", n, callers, Some(seq3()), 0).await;
        run(&base, "seq-3-blocks-2-subs", n, callers, Some(seq3()), 2).await;
        run(&base, "a-then-par3-then-b", n, callers, Some(fan()), 0).await;
    }
}
