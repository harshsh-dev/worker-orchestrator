//! End to end: a handler spawns child tasks at run time and waits for them, through the HTTP
//! API and the Rust SDK. The restart test runs on PostgreSQL and is skipped unless
//! `DATABASE_URL` is set; `FANOUT_CHILDREN` sets its size (default 10,000).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use tokio::sync::Notify;
use wo_core::{QueueConfig, Scheduler};
use wo_sdk::{
    Client, Handler, HandlerError, NodeStatus, SubmitRequest, TaskContext, TaskId, TaskState,
    Worker, WorkerConfig,
};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

/// Spawns one child per number up to `payload.n`, in calls of `payload.chunk`, waits for all
/// of them, and answers with the sum of their results. On its first run it can stop after
/// half of the calls, so the test can crash the orchestrator mid-fan-out.
struct Parent {
    crash: Option<Arc<Notify>>,
    runs: Arc<Mutex<u32>>,
}

impl Handler for Parent {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        let n = ctx.payload["n"].as_u64().unwrap() as u32;
        let chunk = ctx.payload["chunk"].as_u64().unwrap() as u32;
        let first_run = {
            let mut runs = self.runs.lock().unwrap();
            *runs += 1;
            *runs == 1
        };
        for start in (0..n).step_by(chunk as usize) {
            if first_run
                && start == n / 2
                && let Some(crash) = &self.crash
            {
                crash.notify_one();
                std::future::pending::<()>().await; // the orchestrator dies now
            }
            let kids = (start..(start + chunk).min(n))
                .map(|i| SubmitRequest {
                    queue: "kids".into(),
                    payload: json!(i),
                    ..SubmitRequest::default()
                })
                .collect();
            ctx.spawn("rows", kids).await?;
        }
        let group = ctx.await_all("rows").await?;
        assert_eq!(group.outcome, Some(NodeStatus::Succeeded));
        let sum: u64 = ctx
            .children("rows")
            .await?
            .iter()
            .map(|c| c.result.as_ref().and_then(Value::as_u64).unwrap_or(0))
            .sum();
        Ok(json!({ "sum": sum, "children": group.succeeded }))
    }
}

/// Doubles its number; records every run.
struct Kid {
    seen: Arc<Mutex<Vec<u64>>>,
}

impl Handler for Kid {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let n = ctx.payload.as_u64().unwrap();
        self.seen.lock().unwrap().push(n);
        Ok(json!(n * 2))
    }
}

fn workers(
    client: &Client,
    parent: Parent,
    seen: &Arc<Mutex<Vec<u64>>>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let config = |queue: &str, concurrency| WorkerConfig {
        concurrency,
        poll_wait: Duration::from_millis(500),
        ..WorkerConfig::new(queue)
    };
    vec![
        tokio::spawn(
            Worker::new(client.clone(), config("parents", 4))
                .run(Arc::new(parent), std::future::pending()),
        ),
        tokio::spawn(Worker::new(client.clone(), config("kids", 200)).run(
            Arc::new(Kid {
                seen: Arc::clone(seen),
            }),
            std::future::pending(),
        )),
    ]
}

async fn configure(client: &Client) {
    for queue in ["parents", "kids"] {
        client
            .configure_queue(
                queue,
                &QueueConfig {
                    max_running: 1_000,
                    lease_ms: 2_000,
                    ..QueueConfig::default()
                },
            )
            .await
            .unwrap();
    }
}

async fn wait_for(client: &Client, id: TaskId, state: TaskState, within: Duration) {
    let until = Instant::now() + within;
    loop {
        let v = client.get(id).await.unwrap();
        if v.state == state {
            return;
        }
        assert!(
            Instant::now() < until,
            "still {:?}, want {state:?}: {:?}",
            v.state,
            v.children
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn parent_task(n: u32, chunk: u32) -> SubmitRequest {
    SubmitRequest {
        queue: "parents".into(),
        payload: json!({ "n": n, "chunk": chunk }),
        ..SubmitRequest::default()
    }
}

/// Every child ran, and the tree is visible through the API.
async fn check_tree(client: &Client, parent: TaskId, n: u32, attempt: u32) {
    let done = client.get(parent).await.unwrap();
    let expected_sum: u64 = (0..u64::from(n)).map(|i| i * 2).sum();
    assert_eq!(
        done.result.unwrap(),
        json!({ "sum": expected_sum, "children": n })
    );
    assert_eq!(done.attempt, attempt, "waiting for children is not a retry");
    let group = &done.children[0];
    assert_eq!((group.spawned, group.succeeded, group.failed), (n, n, 0));

    let mut listed = 0;
    let mut start = 0;
    loop {
        let page = client.children(parent, "rows", start, 1_000).await.unwrap();
        for (i, child) in page.children.iter().enumerate() {
            let link = child.spawned_by.as_ref().unwrap();
            assert_eq!(link.parent, parent);
            assert_eq!(link.index, start + i as u32);
            assert_eq!(child.state, TaskState::Succeeded);
        }
        listed += page.children.len();
        match page.next {
            Some(next) => start = next,
            None => break,
        }
    }
    assert_eq!(listed, n as usize, "every child is listed, in order");
}

async fn start_in_memory() -> (Client, String) {
    let state = AppState::in_memory(Scheduler::new(
        QueueConfig::default(),
        Duration::from_secs(600),
    ))
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    tokio::spawn(async move {
        let ticker = async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                state.tick();
            }
        };
        tokio::select! {
            served = axum::serve(listener, app).into_future() => served.unwrap(),
            () = ticker => {}
        }
    });
    let base = format!("http://{addr}");
    (Client::new(base.clone()).unwrap(), base)
}

#[tokio::test]
async fn a_handler_spawns_children_and_waits_for_them() {
    let (client, base) = start_in_memory().await;
    configure(&client).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let runs = Arc::new(Mutex::new(0));
    let _w = workers(
        &client,
        Parent {
            crash: None,
            runs: Arc::clone(&runs),
        },
        &seen,
    );
    let parent = client.submit(&parent_task(2_500, 1_000)).await.unwrap();
    wait_for(
        &client,
        parent.id,
        TaskState::Succeeded,
        Duration::from_secs(60),
    )
    .await;
    check_tree(&client, parent.id, 2_500, 1).await;
    assert_eq!(*runs.lock().unwrap(), 2, "before and after the wait");
    assert_eq!(seen.lock().unwrap().len(), 2_500, "each child ran once");

    let metrics = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let joins = r#"wo_child_joins_total{outcome="succeeded",queue="parents"} 1"#;
    assert!(metrics.contains(joins), "/metrics lacks {joins}");
}

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_fanout_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// Waiting tasks held in memory per queue: small, so most children wait in the store.
const HOT: usize = 64;

/// An orchestrator restored from the database at `url` as `main` does, paging waiting work
/// beyond a hot window to the store, and ticking like the real server.
async fn start(url: &str) -> (Client, tokio::task::JoinHandle<()>, String) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load_paged().await.unwrap();
    let mut sched = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(600),
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    sched.raise_seq(snap.max_seq);
    for count in snap.paged {
        sched.add_paged(count);
    }
    sched.enable_paging(HOT);
    let state = AppState::with_store(sched, store).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    let handle = tokio::spawn(async move {
        let ticker = async {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                state.tick();
            }
        };
        tokio::select! {
            served = axum::serve(listener, app).into_future() => served.unwrap(),
            () = ticker => {}
        }
    });
    let base = format!("http://{addr}");
    (Client::new(base.clone()).unwrap(), handle, base)
}

/// The acceptance test of the issue: a parent creates 10,000 children, the orchestrator is
/// killed half-way through the fan-out, and after the restart the parent completes once
/// its join is met, with every child created once.
#[tokio::test]
async fn ten_thousand_children_survive_an_orchestrator_restart_mid_fan_out() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let n: u32 = std::env::var("FANOUT_CHILDREN")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let started = Instant::now();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let runs = Arc::new(Mutex::new(0));
    let crash = Arc::new(Notify::new());

    let (client, server, _) = start(&url).await;
    configure(&client).await;
    let w = workers(
        &client,
        Parent {
            crash: Some(Arc::clone(&crash)),
            runs: Arc::clone(&runs),
        },
        &seen,
    );
    let parent = client.submit(&parent_task(n, 1_000)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), crash.notified())
        .await
        .expect("the parent spawned half of its children");
    let half = client.get(parent.id).await.unwrap().children[0].spawned;
    assert_eq!(half, n / 2);

    // Kill the orchestrator and every worker mid-fan-out.
    server.abort();
    for w in w {
        w.abort();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (client, _server, _) = start(&url).await;
    let after = client.get(parent.id).await.unwrap();
    assert_eq!(
        after.children[0].spawned,
        n / 2,
        "what was spawned survived"
    );
    let _w = workers(
        &client,
        Parent {
            crash: None,
            runs: Arc::clone(&runs),
        },
        &seen,
    );
    wait_for(
        &client,
        parent.id,
        TaskState::Succeeded,
        Duration::from_secs(300),
    )
    .await;
    // The first attempt died with the orchestrator.
    check_tree(&client, parent.id, n, 2).await;
    let seen = seen.lock().unwrap();
    let distinct: HashSet<u64> = seen.iter().copied().collect();
    assert_eq!(distinct.len(), n as usize, "every child ran");
    eprintln!(
        "{n} children, {} child runs, {} parent runs, {:?}",
        seen.len(),
        runs.lock().unwrap(),
        started.elapsed()
    );
}

/// Waits for the first of `n` children.
struct Racer;

impl Handler for Racer {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        let n = ctx.payload["n"].as_u64().unwrap() as u32;
        let kids = (0..n)
            .map(|i| SubmitRequest {
                queue: "kids".into(),
                payload: json!(i),
                ..SubmitRequest::default()
            })
            .collect();
        ctx.spawn("race", kids).await?;
        let group = ctx.await_any("race").await?;
        Ok(json!(group.succeeded))
    }
}

/// Cancelling a parent cancels its children that wait in the store at once, even when paging
/// would not load them: their queue is paused behind other tasks that fill its hot window.
#[tokio::test]
async fn cancelling_a_parent_cancels_children_waiting_in_the_store() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let n = 500;
    let (client, _server, base) = start(&url).await;
    configure(&client).await;
    let paused = reqwest::Client::new()
        .post(format!("{base}/v1/queues/kids/pause"))
        .json(&json!({ "actor": "fanout test", "reason": "test" }))
        .send()
        .await
        .unwrap();
    assert!(paused.status().is_success());
    for i in 0..2 * HOT {
        client
            .submit(&SubmitRequest {
                queue: "kids".into(),
                payload: json!(format!("filler {i}")),
                ..SubmitRequest::default()
            })
            .await
            .unwrap();
    }
    let _p = tokio::spawn(
        Worker::new(
            client.clone(),
            WorkerConfig {
                poll_wait: Duration::from_millis(500),
                ..WorkerConfig::new("parents")
            },
        )
        .run(Arc::new(Racer), std::future::pending()),
    );
    let parent = client
        .submit(&SubmitRequest {
            queue: "parents".into(),
            payload: json!({ "n": n }),
            ..SubmitRequest::default()
        })
        .await
        .unwrap();
    wait_for(
        &client,
        parent.id,
        TaskState::Waiting,
        Duration::from_secs(30),
    )
    .await;
    client.cancel(parent.id).await.unwrap();
    wait_for(
        &client,
        parent.id,
        TaskState::Cancelled,
        Duration::from_secs(5),
    )
    .await;

    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let g = client.get(parent.id).await.unwrap().children[0].clone();
        if !g.has_unfinished() {
            assert_eq!((g.spawned, g.cancelled), (n, n), "{g:?}");
            break;
        }
        assert!(Instant::now() < until, "children still unfinished: {g:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let page = client
        .children(parent.id, "race", n - 10, 10)
        .await
        .unwrap();
    assert!(
        page.children
            .iter()
            .all(|c| c.state == TaskState::Cancelled && c.attempt == 0)
    );
}
