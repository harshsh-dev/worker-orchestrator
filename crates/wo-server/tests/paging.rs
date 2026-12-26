//! Paging on PostgreSQL with real processes and a tiny hot window, so nearly everything
//! waits in the store: order, priorities, per-key order, idempotency, reads and cancels of
//! paged tasks, a restart with a paged backlog, and 429 when memory is full.
//! Skipped unless `DATABASE_URL` is set.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::{HashMap, HashSet};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;

const HOT: usize = 8;

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_paging_{}", uuid::Uuid::new_v4().simple());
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

fn spawn(url: &str, port: u16, max_in_memory: usize) -> Server {
    let log = std::env::temp_dir().join(format!("wo-paging-{port}.log"));
    Command::new(env!("CARGO_BIN_EXE_wo-server"))
        .env("DATABASE_URL", url)
        .env("BIND_ADDR", format!("127.0.0.1:{port}"))
        .env("HOT_TASKS_PER_QUEUE", HOT.to_string())
        .env("MAX_TASKS_IN_MEMORY", max_in_memory.to_string())
        .env("LEADER_LEASE_MS", "1000")
        .env("RUST_LOG", "info")
        .env_remove("API_TOKEN")
        .stdout(std::fs::File::create(&log).unwrap())
        .stderr(Stdio::null())
        .spawn()
        .map(Server)
        .unwrap()
}

struct Api {
    http: reqwest::Client,
    base: String,
}

impl Api {
    async fn ready(port: u16) -> Self {
        let api = Self {
            http: reqwest::Client::new(),
            base: format!("http://127.0.0.1:{port}"),
        };
        let started = Instant::now();
        loop {
            let ok = api
                .http
                .get(format!("{}/readyz", api.base))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            if ok {
                return api;
            }
            assert!(started.elapsed() < Duration::from_secs(20), "never ready");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let res = self
            .http
            .post(format!("{}{path}", self.base))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = res.status().as_u16();
        (status, res.json().await.unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let res = self
            .http
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap();
        let status = res.status().as_u16();
        (status, res.json().await.unwrap_or(Value::Null))
    }

    async fn submit(&self, body: Value) -> (u16, Value) {
        self.post("/v1/tasks", body).await
    }

    async fn stats(&self) -> Value {
        let (_, all) = self.get("/v1/queues").await;
        all.as_array()
            .and_then(|qs| qs.iter().find(|q| q["name"] == "q").cloned())
            .unwrap_or(Value::Null)
    }

    /// Runs tasks one at a time until the queue is empty; returns payloads in start order.
    async fn drain(&self, expect: usize) -> Vec<Value> {
        let mut order = Vec::new();
        let started = Instant::now();
        while order.len() < expect {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "drained {} of {expect}; stats {}",
                order.len(),
                self.stats().await
            );
            let (_, polled) = self
                .post(
                    "/v1/workers/poll",
                    json!({"queue": "q", "max_tasks": 1, "wait_ms": 500}),
                )
                .await;
            for t in polled["tasks"].as_array().unwrap() {
                order.push(t["payload"].clone());
                let id = t["id"].as_str().unwrap();
                let (status, _) = self
                    .post(
                        &format!("/v1/tasks/{id}/complete"),
                        json!({"lease_token": t["lease_token"],
                               "outcome": {"status": "success", "result": null}}),
                    )
                    .await;
                assert_eq!(status, 200);
            }
        }
        order
    }
}

#[tokio::test]
async fn a_paged_backlog_keeps_order_keys_priorities_and_idempotency() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let port = free_port();
    let server = spawn(&url, port, 1_000_000);
    let api = Api::ready(port).await;
    let (status, _) = api
        .http
        .put(format!("{}/v1/queues/q", api.base))
        .json(&json!({"max_running": 4, "max_per_key": 1}))
        .send()
        .await
        .map(|r| (r.status().as_u16(), ()))
        .unwrap();
    assert_eq!(status, 200);

    // 300 plain tasks, 60 more in 3 keys, then idempotent ones and a few urgent ones.
    let mut ids = Vec::new();
    for i in 0..300 {
        let (status, body) = api.submit(json!({"queue": "q", "payload": i})).await;
        assert_eq!(status, 201, "{body}");
        ids.push(body["id"].as_str().unwrap().to_owned());
    }
    for i in 0..60 {
        let key = ["a", "b", "c"][i % 3];
        let (status, _) = api
            .submit(json!({"queue": "q", "payload": format!("{key}{i}"),
                           "concurrency_key": key, "priority": (i % 4) as u8}))
            .await;
        assert_eq!(status, 201);
    }
    let (_, first) = api
        .submit(json!({"queue": "q", "payload": "once", "idempotency_key": "k1"}))
        .await;
    let (status, again) = api
        .submit(json!({"queue": "q", "payload": "once", "idempotency_key": "k1"}))
        .await;
    assert_eq!(status, 200, "{again}");
    assert_eq!(first["id"], again["id"]);
    for i in 0..5 {
        api.submit(json!({"queue": "q", "payload": format!("urgent{i}"), "priority": 9}))
            .await;
    }

    let stats = api.stats().await;
    assert!(
        stats["paged"].as_u64().unwrap() > 300,
        "most work waits in the store: {stats}"
    );
    assert!(
        stats["ready"].as_u64().unwrap() <= 2 * HOT as u64,
        "{stats}"
    );

    // A paged task can be read and cancelled.
    let (status, view) = api.get(&format!("/v1/tasks/{}", ids[200])).await;
    assert_eq!(status, 200);
    assert_eq!(view["state"], "queued");
    let (status, view) = api
        .post(&format!("/v1/tasks/{}/cancel", ids[201]), json!({}))
        .await;
    assert_eq!(status, 200, "{view}");
    assert_eq!(view["state"], "cancelled");

    // Restart with the backlog paged: the next leader loads only the window.
    drop(server);
    let port = free_port();
    let _server = spawn(&url, port, 1_000_000);
    let api = Api::ready(port).await;
    let stats = api.stats().await;
    assert!(stats["paged"].as_u64().unwrap() > 300, "{stats}");
    // The key is still known after the restart, though its task is only in the store.
    let (status, again) = api
        .submit(json!({"queue": "q", "payload": "once", "idempotency_key": "k1"}))
        .await;
    assert_eq!(status, 200);
    assert_eq!(first["id"], again["id"]);

    let total = 300 - 1 + 60 + 1 + 5;
    let order = api.drain(total).await;
    assert_eq!(order.len(), total);
    let unique: HashSet<String> = order.iter().map(ToString::to_string).collect();
    assert_eq!(unique.len(), total, "a task ran twice");

    // Urgent tasks run before the plain backlog that was waiting in the store.
    let pos = |v: &Value| order.iter().position(|o| o == v).unwrap();
    for i in 0..5 {
        assert!(pos(&json!(format!("urgent{i}"))) < pos(&json!(150)));
    }
    // Plain tasks of equal priority run in submit order.
    let plain: Vec<i64> = order.iter().filter_map(Value::as_i64).collect();
    assert!(
        plain.windows(2).all(|w| w[0] < w[1]),
        "plain order {plain:?}"
    );
    // Each key runs in submit order whatever the priorities.
    let mut per_key: HashMap<char, Vec<usize>> = HashMap::new();
    for o in &order {
        if let Some(s) = o.as_str()
            && let Some(k) = s.chars().next().filter(|c| "abc".contains(*c))
            && s.len() > 1
            && s[1..].chars().all(|c| c.is_ascii_digit())
        {
            per_key.entry(k).or_default().push(s[1..].parse().unwrap());
        }
    }
    for (k, seen) in per_key {
        assert_eq!(seen.len(), 20, "key {k}");
        assert!(seen.windows(2).all(|w| w[0] < w[1]), "key {k}: {seen:?}");
    }
    assert_eq!(api.stats().await["paged"], 0);
}

#[tokio::test]
async fn a_full_memory_pages_and_in_memory_mode_refuses() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    // With a store, work beyond the ceiling waits there and is accepted.
    let port = free_port();
    let _server = spawn(&url, port, 10);
    let api = Api::ready(port).await;
    for i in 0..50 {
        let (status, _) = api.submit(json!({"queue": "q", "payload": i})).await;
        assert_eq!(status, 201);
    }
    assert_eq!(api.drain(50).await.len(), 50);

    // In memory only, it refuses with 429 instead of growing.
    let port = free_port();
    let log = std::env::temp_dir().join(format!("wo-paging-{port}.log"));
    let _mem = Server(
        Command::new(env!("CARGO_BIN_EXE_wo-server"))
            .env_remove("DATABASE_URL")
            .env("BIND_ADDR", format!("127.0.0.1:{port}"))
            .env("MAX_TASKS_IN_MEMORY", "10")
            .env_remove("API_TOKEN")
            .stdout(std::fs::File::create(&log).unwrap())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let api = Api::ready(port).await;
    for i in 0..10 {
        assert_eq!(api.submit(json!({"queue": "q", "payload": i})).await.0, 201);
    }
    let (status, body) = api.submit(json!({"queue": "q", "payload": 10})).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(body["error"]["code"], "overloaded");
}
