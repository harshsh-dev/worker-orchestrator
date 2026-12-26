//! Automatic failover with real processes on PostgreSQL: two orchestrators share one
//! database, one leads and one waits as a standby. Under load, the leader is killed, and
//! later the next leader hangs (SIGSTOP). Checks that the standby takes over within a few
//! seconds, that the hung leader exits once it runs again, that clients and workers given
//! both addresses follow the leader, and that no acknowledged task is lost.
//! Skipped unless `DATABASE_URL` is set; Unix only (signals).
#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, TaskId};
use wo_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskState, Worker, WorkerConfig,
};

const LEASE_MS: u64 = 2_000;

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_failover_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A server process, killed when dropped, also when a test fails.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl std::ops::Deref for Server {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for Server {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

fn spawn(url: &str, port: u16, node: &str) -> Server {
    let log = std::env::temp_dir().join(format!("wo-failover-{node}-{port}.log"));
    Command::new(env!("CARGO_BIN_EXE_wo-server"))
        .env("DATABASE_URL", url)
        .env("BIND_ADDR", format!("127.0.0.1:{port}"))
        .env("NODE_ID", node)
        .env("LEADER_LEASE_MS", LEASE_MS.to_string())
        .env("RUST_LOG", "info")
        .env_remove("API_TOKEN")
        .stdout(std::fs::File::create(&log).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .map(Server)
        .unwrap()
}

fn signal(child: &Server, sig: &str) {
    let ok = Command::new("kill")
        .args([sig, &child.id().to_string()])
        .status()
        .unwrap()
        .success();
    assert!(ok, "kill {sig}");
}

async fn status(port: u16, path: &str) -> Option<u16> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    let res = http
        .get(format!("http://127.0.0.1:{port}{path}"))
        .send()
        .await
        .ok()?;
    Some(res.status().as_u16())
}

/// Waits until `/readyz` of `port` answers `want`; returns how long it took.
async fn wait_ready(port: u16, want: u16, within: Duration) -> Duration {
    let started = Instant::now();
    loop {
        if status(port, "/readyz").await == Some(want) {
            return started.elapsed();
        }
        assert!(
            started.elapsed() < within,
            "port {port} never answered {want}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Echo;

impl Handler for Echo {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok(ctx.payload)
    }
}

/// Submits tasks with keys `k0`, `k1`, ... until `stop`, retrying each until it is
/// acknowledged, and records the acknowledged ids.
async fn submitter(
    client: Client,
    from: usize,
    step: usize,
    stop: Arc<AtomicBool>,
    acked: Arc<Mutex<Vec<(usize, TaskId)>>>,
) {
    let mut i = from;
    while !stop.load(Ordering::Relaxed) {
        let req = SubmitRequest {
            queue: "q".into(),
            payload: json!(i),
            idempotency_key: Some(format!("k{i}")),
            ..SubmitRequest::default()
        };
        loop {
            match tokio::time::timeout(Duration::from_secs(3), client.submit(&req)).await {
                Ok(Ok(task)) => {
                    acked.lock().unwrap().push((i, task.id));
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
        i += step;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn the_standby_takes_over_and_no_acknowledged_task_is_lost() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let (pa, pb) = (free_port(), free_port());
    let mut a = spawn(&url, pa, "a");
    wait_ready(pa, 200, Duration::from_secs(20)).await;
    let mut b = spawn(&url, pb, "b");
    // The standby answers its probes, refuses work and leaves the leader alone.
    let started = Instant::now();
    while status(pb, "/healthz").await != Some(200) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "b never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(status(pb, "/readyz").await, Some(503));
    let refused = reqwest::get(format!("http://127.0.0.1:{pb}/v1/queues"))
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 503);
    assert_eq!(
        refused.json::<Value>().await.unwrap()["error"]["code"],
        "not_leader"
    );
    assert_eq!(status(pa, "/readyz").await, Some(200), "a still leads");

    // Clients and workers know both addresses.
    let client = Client::new(format!("http://127.0.0.1:{pa},http://127.0.0.1:{pb}")).unwrap();
    client
        .configure_queue(
            "q",
            &QueueConfig {
                lease_ms: 3_000,
                retry_backoff_ms: 50,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let config = WorkerConfig {
        concurrency: 32,
        poll_wait: Duration::from_secs(1),
        ..WorkerConfig::new("q")
    };
    tokio::spawn(Worker::new(client.clone(), config).run(Arc::new(Echo), std::future::pending()));
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(Mutex::new(Vec::new()));
    let submitters: Vec<_> = (0..8)
        .map(|n| {
            tokio::spawn(submitter(
                client.clone(),
                n,
                8,
                Arc::clone(&stop),
                Arc::clone(&acked),
            ))
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    // 1. The leader dies.
    let before = acked.lock().unwrap().len();
    a.kill().unwrap();
    a.wait().unwrap();
    let crash_rto = wait_ready(pb, 200, Duration::from_secs(10)).await;
    let first_ack = {
        let started = Instant::now();
        let n = acked.lock().unwrap().len();
        while acked.lock().unwrap().len() <= n {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "no submit after failover"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        crash_rto + started.elapsed()
    };
    tokio::time::sleep(Duration::from_millis(1_000)).await;

    // 2. The killed node comes back as a standby; then the new leader hangs.
    let mut a = spawn(&url, pa, "a2");
    let started = Instant::now();
    while status(pa, "/healthz").await != Some(200) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "a2 never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        status(pa, "/readyz").await,
        Some(503),
        "a2 waits as a standby"
    );
    signal(&b, "-STOP");
    let hang_rto = wait_ready(pa, 200, Duration::from_secs(10)).await;
    signal(&b, "-CONT");
    let exited = {
        let started = Instant::now();
        loop {
            if let Some(code) = b.try_wait().unwrap() {
                break code;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the replaced leader did not exit"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    assert_eq!(
        exited.code(),
        Some(3),
        "exit code of a replaced orchestrator"
    );
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    stop.store(true, Ordering::Relaxed);
    for s in submitters {
        s.await.unwrap();
    }

    // Every acknowledged task is there, under its original id, and runs.
    let acked = acked.lock().unwrap().clone();
    assert!(acked.len() > before, "load continued");
    for (i, id) in &acked {
        let again = client
            .submit(&SubmitRequest {
                queue: "q".into(),
                payload: json!(i),
                idempotency_key: Some(format!("k{i}")),
                ..SubmitRequest::default()
            })
            .await
            .unwrap();
        assert_eq!(again.id, *id, "task k{i} was lost and created again");
    }
    let until = Instant::now() + Duration::from_secs(30);
    for (i, id) in &acked {
        loop {
            let v = client.get(*id).await.unwrap();
            if v.state == TaskState::Succeeded {
                assert_eq!(v.result, Some(json!(i)));
                break;
            }
            assert!(Instant::now() < until, "k{i} is {:?}", v.state);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    eprintln!(
        "{} tasks acknowledged, none lost; leader killed: standby ready after {crash_rto:?}, \
         first submit acknowledged after {first_ack:?}; leader hung: standby ready after \
         {hang_rto:?} (lease {LEASE_MS} ms), hung leader exited with {exited}",
        acked.len()
    );
    a.kill().unwrap();
    let _ = a.wait();
}

#[tokio::test]
async fn a_clean_stop_hands_over_at_once() {
    let Some(url) = fresh_db().await else {
        return;
    };
    let (pa, pb) = (free_port(), free_port());
    let mut a = spawn(&url, pa, "a");
    wait_ready(pa, 200, Duration::from_secs(20)).await;
    let mut b = spawn(&url, pb, "b");
    let started = Instant::now();
    while status(pb, "/healthz").await != Some(200) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "b never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    signal(&a, "-TERM");
    let handover = wait_ready(pb, 200, Duration::from_secs(10)).await;
    assert_eq!(a.wait().unwrap().code(), Some(0), "a stopped cleanly");
    assert!(
        handover < Duration::from_millis(LEASE_MS),
        "handed over in {handover:?}, not by waiting out the lease"
    );
    eprintln!("clean stop: standby ready after {handover:?}");
    b.kill().unwrap();
    let _ = b.wait();
}
