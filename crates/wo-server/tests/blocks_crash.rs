//! Crash test: `kill -9` the orchestrator while multi-block tasks with sub-blocks run,
//! restart it on the same database, and check that every task finishes and that
//! sub-blocks resume instead of starting over.
//!
//! `DATABASE_URL=postgres://wo:wo@localhost:5432/wo cargo test --release -p wo-server --test blocks_crash -- --ignored --nocapture`
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::{HashMap, HashSet};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_sdk::{
    Client, Handler, HandlerError, QueueConfig, Step, SubmitRequest, TaskContext, TaskId,
    TaskState, Worker, WorkerConfig,
};

const TASKS: usize = 2_000;
const SUBS: usize = 3;
/// Every so many tasks fail at their last block and run a failure step.
const FAILS: usize = 4;

fn spawn_server(db: &str, port: u16) -> Child {
    Command::new(env!("CARGO_BIN_EXE_wo-server"))
        .env("DATABASE_URL", db)
        .env("BIND_ADDR", format!("127.0.0.1:{port}"))
        .env("RUST_LOG", "warn")
        // The test's client sends none.
        .env_remove("API_TOKEN")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

/// Creates a throwaway database with the given settings and returns its URL.
async fn create_db(url: &str, settings: &[&str]) -> String {
    let name = format!("wo_crash_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(url).await.unwrap();
    let mut statements = vec![format!("CREATE DATABASE {name}")];
    statements.extend(
        settings
            .iter()
            .map(|s| format!("ALTER DATABASE {name} SET {s}")),
    );
    for sql in statements {
        sqlx::query(&sql).execute(&mut admin).await.unwrap();
    }
    format!("{}/{name}", url.rsplit_once('/').unwrap().0)
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

/// Waits until the server leads and serves.
async fn wait_healthy(base: &str) {
    let http = reqwest::Client::new();
    for _ in 0..200 {
        if http
            .get(format!("{base}/readyz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("server did not start");
}

/// Counts how often each side effect ran, by its idempotency key.
#[derive(Default)]
struct Effects(Mutex<HashMap<String, u32>>);

struct Steps {
    effects: Arc<Effects>,
}

impl Handler for Steps {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        for i in 0..SUBS {
            let effects = Arc::clone(&self.effects);
            ctx.sub_block(&format!("s{i}"), |key| async move {
                // A side effect that takes a little while, so crashes land mid-block.
                tokio::time::sleep(Duration::from_millis(20)).await;
                *effects.0.lock().unwrap().entry(key).or_default() += 1;
                Ok(i)
            })
            .await?;
        }
        match ctx.block.as_deref() {
            Some("refuse") => Err(HandlerError::fatal("no")),
            Some("undo") => {
                let failure = ctx.failure.expect("a failure step is told what failed");
                Ok(json!([
                    failure.blocks[0].name,
                    failure.blocks[0].checkpoints.len(),
                    ctx.results.len()
                ]))
            }
            block => Ok(json!(block)),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "crash test; needs DATABASE_URL"]
async fn orchestrator_crash_mid_block() {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    let db = create_db(&url, &[]).await;
    let port = free_port();
    let base = format!("http://127.0.0.1:{port}");

    let mut server = spawn_server(&db, port);
    wait_healthy(&base).await;
    let client = Client::new(&base).unwrap();
    client
        .configure_queue(
            "crash",
            &QueueConfig {
                max_running: 400,
                lease_ms: 2_000,
                max_attempts: 5,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();

    let effects = Arc::new(Effects::default());
    let mut workers = Vec::new();
    for _ in 0..2 {
        let cfg = WorkerConfig {
            concurrency: 200,
            poll_wait: Duration::from_millis(500),
            ..WorkerConfig::new("crash")
        };
        let handler = Arc::new(Steps {
            effects: Arc::clone(&effects),
        });
        workers.push(tokio::spawn(
            Worker::new(client.clone(), cfg).run(handler, std::future::pending()),
        ));
    }

    // Submit everything (acknowledged = durable), then crash while it runs.
    let plan = |last: &str| {
        Step::sequence([
            Step::block("a"),
            Step::parallel([Step::block("b1"), Step::block("b2")]),
            Step::block(last),
        ])
    };
    let mut submitters = Vec::new();
    for c in 0..20 {
        let client = client.clone();
        submitters.push(tokio::spawn(async move {
            let mut ids = Vec::new();
            for i in (c..TASKS).step_by(20) {
                let v = client
                    .submit(&SubmitRequest {
                        queue: "crash".into(),
                        idempotency_key: Some(format!("t{i}")),
                        plan: Some(plan(if i % FAILS == 0 { "refuse" } else { "c" })),
                        on_failure: Some(Step::block("undo")),
                        ..SubmitRequest::default()
                    })
                    .await
                    .unwrap();
                ids.push((i, v.id));
            }
            ids
        }));
    }
    let mut ids = vec![TaskId::nil(); TASKS];
    for s in submitters {
        for (i, id) in s.await.unwrap() {
            ids[i] = id;
        }
    }
    // Crash with roughly a third of the work done and hundreds of blocks mid-way.
    while effects.0.lock().unwrap().len() < TASKS * 4 * SUBS / 3 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let before: usize = effects.0.lock().unwrap().len();
    server.kill().unwrap(); // SIGKILL
    server.wait().unwrap();
    eprintln!("killed the orchestrator after {before} sub-block effects");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let restart = Instant::now();
    let mut server = spawn_server(&db, port);
    wait_healthy(&base).await;
    eprintln!("restarted in {:?}", restart.elapsed());

    // Every task must finish as planned.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut pending: Vec<_> = ids.iter().copied().enumerate().collect();
    while !pending.is_empty() {
        assert!(
            Instant::now() < deadline,
            "{} tasks never finished",
            pending.len()
        );
        let mut still = Vec::new();
        for (i, id) in pending {
            let v = client.get(id).await.unwrap();
            match v.state {
                TaskState::Succeeded if i % FAILS != 0 => {}
                TaskState::Failed if i % FAILS == 0 => {
                    assert_eq!(v.result.unwrap()["undo"], json!(["refuse", SUBS, 3]));
                }
                s if s.is_terminal() => panic!("task {id} ended {s:?}: {v:?}"),
                _ => still.push((i, id)),
            }
        }
        pending = still;
        if !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    eprintln!(
        "all {TASKS} tasks ended as planned {:?} after restart",
        restart.elapsed()
    );

    // Every sub-block ran; a repeat is only possible for a sub-block whose effect
    // happened but whose checkpoint did not commit before the crash.
    let effects = effects.0.lock().unwrap().clone();
    let expected = (TASKS * 4 + TASKS / FAILS) * SUBS;
    let repeats: u32 = effects.values().map(|n| n - 1).sum();
    eprintln!(
        "sub-block effects: {} distinct of {expected} expected, {repeats} repeated",
        effects.len()
    );
    assert_eq!(effects.len(), expected);
    assert!(
        (repeats as usize) <= 400,
        "repeats are bounded by executions in flight at the crash"
    );

    // Idempotent resubmission after the crash returns the same tasks.
    let again = client
        .submit(&SubmitRequest {
            queue: "crash".into(),
            idempotency_key: Some("t7".into()),
            plan: Some(plan("c")),
            ..SubmitRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(again.id, ids[7]);

    for w in workers {
        w.abort();
    }
    server.kill().unwrap();
    server.wait().unwrap();
}

/// Records under which execution ids each request ran.
#[derive(Default)]
struct Seen(Mutex<HashMap<u64, HashSet<TaskId>>>);

impl Handler for Seen {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let i = ctx.payload.as_u64().unwrap();
        self.0.lock().unwrap().entry(i).or_default().insert(ctx.id);
        Ok(Value::Null)
    }
}

/// A submit that was cut off by the crash is sent again with the same idempotency key and
/// may create the task anew. That is only safe if no worker had started the lost one:
/// its side effects would repeat under a different execution id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "crash test; needs DATABASE_URL"]
async fn an_unconfirmed_task_never_runs_under_two_ids() {
    const N: u64 = 3_000;
    const CLIENTS: u64 = 50;
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return;
    };
    // Slow commits, so the crash reliably lands while submits wait for theirs.
    let db = create_db(&url, &["commit_delay = 20000", "commit_siblings = 0"]).await;
    let port = free_port();
    let base = format!("http://127.0.0.1:{port}");
    let mut server = spawn_server(&db, port);
    wait_healthy(&base).await;
    let client = Client::new(&base).unwrap();

    let seen = Arc::new(Seen::default());
    let cfg = WorkerConfig {
        concurrency: 200,
        poll_wait: Duration::from_millis(500),
        ..WorkerConfig::new("submits")
    };
    let worker = tokio::spawn(
        Worker::new(client.clone(), cfg).run(Arc::clone(&seen), std::future::pending()),
    );
    // When the server was killed. A submit under way then was cut off, and sent again: by
    // the SDK, which retries, or here.
    let killed_at: Arc<std::sync::OnceLock<Instant>> = Arc::default();
    let submitters: Vec<_> = (0..CLIENTS)
        .map(|c| {
            let client = client.clone();
            let killed_at = Arc::clone(&killed_at);
            tokio::spawn(async move {
                let mut resubmitted = 0;
                for i in (c..N).step_by(CLIENTS as usize) {
                    let req = SubmitRequest {
                        queue: "submits".into(),
                        payload: json!(i),
                        idempotency_key: Some(format!("s{i}")),
                        ..SubmitRequest::default()
                    };
                    let started = Instant::now();
                    let mut tries = 0;
                    while let Err(err) = client.submit(&req).await {
                        tries += 1;
                        assert!(tries < 400, "submit {i} never succeeded: {err}");
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    let cut_off = killed_at.get().is_some_and(|&k| started < k);
                    resubmitted += u32::from(tries > 0 || cut_off);
                }
                resubmitted
            })
        })
        .collect();

    let count = || seen.0.lock().unwrap().len() as u64;
    let deadline = Instant::now() + Duration::from_secs(60);
    while count() < N / 3 {
        assert!(Instant::now() < deadline, "only {} tasks ran", count());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    server.kill().unwrap(); // SIGKILL
    server.wait().unwrap();
    killed_at.set(Instant::now()).unwrap();
    let mut server = spawn_server(&db, port);

    let mut resubmitted = 0;
    for s in submitters {
        resubmitted += s.await.unwrap();
    }
    assert!(resubmitted > 0, "the crash must cut off some submits");
    while count() < N {
        assert!(Instant::now() < deadline, "only {} tasks ran", count());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let twice = seen
        .0
        .lock()
        .unwrap()
        .values()
        .filter(|ids| ids.len() > 1)
        .count();
    eprintln!("{resubmitted} submits sent again; {twice} tasks ran under two ids");
    assert_eq!(twice, 0);

    worker.abort();
    server.kill().unwrap();
    server.wait().unwrap();
}
