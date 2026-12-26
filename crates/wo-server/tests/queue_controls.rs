//! Pause, drain and resume over HTTP: leases stop at once, submits are refused in a way
//! relays retry, workers are told, every action is audited and counted, and the state
//! survives a restart (PostgreSQL, skipped unless `DATABASE_URL` is set).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{Change, QueueConfig, Scheduler};
use wo_server::{api, state::AppState};
use wo_store::{AuditQuery, AuditRecord, PgStore, Snapshot, Store, StoreError};

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_ctl_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

async fn serve(state: Arc<AppState>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    format!("http://{addr}")
}

fn sched() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

async fn in_memory() -> String {
    serve(AppState::in_memory(sched()).unwrap()).await
}

async fn on_postgres(url: &str) -> String {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let sched = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    serve(AppState::with_store(sched, store).unwrap()).await
}

async fn send(
    method: reqwest::Method,
    url: String,
    body: Option<Value>,
    actor: Option<&str>,
) -> (u16, Value) {
    let mut req = reqwest::Client::new().request(method, url);
    if let Some(b) = body {
        req = req.json(&b);
    }
    if let Some(a) = actor {
        req = req.header("X-Actor", a);
    }
    let res = req.send().await.unwrap();
    (
        res.status().as_u16(),
        res.json().await.unwrap_or(Value::Null),
    )
}

async fn post(base: &str, path: &str, body: Value) -> (u16, Value) {
    send(
        reqwest::Method::POST,
        format!("{base}{path}"),
        Some(body),
        None,
    )
    .await
}

async fn get(base: &str, path: &str) -> (u16, Value) {
    send(reqwest::Method::GET, format!("{base}{path}"), None, None).await
}

async fn act(base: &str, action: &str, body: Value) -> Value {
    let (s, b) = post(base, &format!("/v1/queues/q/{action}"), body).await;
    assert_eq!(s, 200, "{action}: {b}");
    b
}

async fn submit(base: &str, body: Value) -> (u16, Value) {
    post(base, "/v1/tasks", body).await
}

async fn poll(base: &str, wait_ms: u64) -> Value {
    post(
        base,
        "/v1/workers/poll",
        json!({"queue": "q", "max_tasks": 10, "wait_ms": wait_ms}),
    )
    .await
    .1
}

async fn pause_and_resume(base: &str) {
    let (s, _) = send(
        reqwest::Method::PUT,
        format!("{base}/v1/queues/q"),
        Some(json!({"max_running": 10})),
        None,
    )
    .await;
    assert_eq!(s, 200);
    submit(base, json!({"queue": "q", "payload": 1})).await;
    let leased = poll(base, 0).await["tasks"].clone();
    assert_eq!(leased.as_array().unwrap().len(), 1);
    let running = leased[0].clone();
    assert_eq!(running["payload"], 1);
    let id = running["id"].as_str().unwrap().to_owned();

    let state = act(
        base,
        "pause",
        json!({"actor": "ops@example", "reason": "bank maintenance"}),
    )
    .await;
    assert_eq!(
        (state["paused"].clone(), state["reject_submits"].clone()),
        (json!(true), json!(false))
    );
    assert_eq!(state["max_running"], 10, "the rest of the config stays");

    // No new lease, at once; the worker is told why.
    let p = poll(base, 0).await;
    assert_eq!(
        (p["tasks"].clone(), p["queue_paused"].clone()),
        (json!([]), json!(true))
    );
    // Submits are still accepted.
    assert_eq!(
        submit(base, json!({"queue": "q", "payload": 2})).await.0,
        201
    );
    assert_eq!(
        submit(base, json!({"queue": "q", "payload": 3})).await.0,
        201
    );
    // The running task hears it on its heartbeat, and finishes.
    let (s, hb) = post(
        base,
        &format!("/v1/tasks/{id}/heartbeat"),
        json!({"lease_token": running["lease_token"]}),
    )
    .await;
    assert_eq!((s, hb["queue_paused"].clone()), (200, json!(true)));
    let (s, _) = post(
        base,
        &format!("/v1/tasks/{id}/complete"),
        json!({"lease_token": running["lease_token"], "outcome": {"status": "success"}}),
    )
    .await;
    assert_eq!(s, 200);

    // Configuring the queue does not resume it.
    let (_, cfg) = send(
        reqwest::Method::PUT,
        format!("{base}/v1/queues/q"),
        Some(json!({"max_running": 20, "paused": false})),
        None,
    )
    .await;
    assert_eq!(
        (cfg["paused"].clone(), cfg["max_running"].clone()),
        (json!(true), json!(20))
    );
    let (_, queues) = get(base, "/v1/queues").await;
    let q = queues
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["name"] == "q")
        .unwrap()
        .clone();
    assert_eq!(
        (q["paused"].clone(), q["ready"].clone()),
        (json!(true), json!(2))
    );

    // A worker waiting on the paused queue gets work as soon as it is resumed.
    let waiting = {
        let base = base.to_owned();
        tokio::spawn(async move {
            let started = Instant::now();
            let p = poll(&base, 10_000).await;
            (started.elapsed(), p)
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished());
    let (s, state) = send(
        reqwest::Method::POST,
        format!("{base}/v1/queues/q/resume"),
        Some(json!({})),
        Some("oncall"),
    )
    .await;
    assert_eq!((s, state["paused"].clone()), (200, json!(false)));
    let (waited, p) = waiting.await.unwrap();
    assert_eq!(p["tasks"].as_array().unwrap().len(), 2);
    assert_eq!(p["queue_paused"], false);
    assert!(
        waited < Duration::from_secs(5),
        "woken by the resume, not the timeout"
    );
}

async fn drain(base: &str) {
    let (s, known) = submit(
        base,
        json!({"queue": "q", "payload": 1, "idempotency_key": "k"}),
    )
    .await;
    assert_eq!(s, 201);
    let state = act(base, "drain", json!({"actor": "ops"})).await;
    assert_eq!(
        (state["paused"].clone(), state["reject_submits"].clone()),
        (json!(false), json!(true))
    );

    let (s, e) = submit(base, json!({"queue": "q", "payload": 2})).await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (503, Some("queue_closed")),
        "{e}"
    );
    // A retry of an earlier submit still gets its task.
    let (s, again) = submit(
        base,
        json!({"queue": "q", "payload": 1, "idempotency_key": "k"}),
    )
    .await;
    assert_eq!((s, again["id"].clone()), (200, known["id"].clone()));
    // In a batch, each new task is refused on its own.
    let (_, batch) = post(
        base,
        "/v1/tasks:batch",
        json!({"tasks": [{"queue": "q"}, {"queue": "other"}]}),
    )
    .await;
    assert_eq!(batch["results"][0]["status"], 503);
    assert_eq!(batch["results"][0]["error"]["code"], "queue_closed");
    assert_eq!(batch["results"][1]["status"], 201);
    // What is queued still runs.
    assert_eq!(poll(base, 0).await["tasks"].as_array().unwrap().len(), 1);

    // Pause with reject_submits, then resume: both cleared.
    let state = act(
        base,
        "pause",
        json!({"actor": "ops", "reject_submits": true}),
    )
    .await;
    assert_eq!(
        (state["paused"].clone(), state["reject_submits"].clone()),
        (json!(true), json!(true))
    );
    act(base, "resume", json!({"actor": "ops"})).await;
    assert_eq!(submit(base, json!({"queue": "q"})).await.0, 201);
}

async fn audit_and_metrics(base: &str) {
    act(base, "pause", json!({"actor": "a", "reason": "one"})).await;
    act(base, "drain", json!({"actor": "b"})).await;
    act(base, "resume", json!({"actor": "c", "reason": "done"})).await;
    let (s, _) = send(
        reqwest::Method::POST,
        format!("{base}/v1/queues/other/pause"),
        Some(json!({})),
        Some("d"),
    )
    .await;
    assert_eq!(s, 200);

    let (s, log) = get(base, "/v1/audit").await;
    assert_eq!(s, 200, "{log}");
    let entries = log["entries"].as_array().unwrap();
    let who: Vec<_> = entries
        .iter()
        .map(|e| e["actor"].as_str().unwrap())
        .collect();
    assert_eq!(who, ["d", "c", "b", "a"], "newest first");
    assert_eq!(entries[1]["action"], "resume");
    assert_eq!(entries[1]["reason"], "done");
    assert_eq!(entries[1]["queue"], "q");
    assert_eq!(
        (
            entries[2]["paused"].clone(),
            entries[2]["reject_submits"].clone()
        ),
        (json!(true), json!(true))
    );
    assert!(entries[3].get("reason").is_some());
    assert!(entries[2].get("reason").is_none());
    assert!(entries[0]["at_ms"].as_u64().unwrap() > 1_700_000_000_000);
    assert!(log.get("next").is_none());

    let (_, q) = get(base, "/v1/audit?queue=q").await;
    assert_eq!(q["entries"].as_array().unwrap().len(), 3);
    // Pages of two.
    let (_, first) = get(base, "/v1/audit?limit=2").await;
    assert_eq!(first["entries"].as_array().unwrap().len(), 2);
    let next = first["next"].as_u64().unwrap();
    let (_, second) = get(base, &format!("/v1/audit?limit=2&before={next}")).await;
    let rest: Vec<_> = second["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["actor"].clone())
        .collect();
    assert_eq!(rest, [json!("b"), json!("a")]);
    assert_eq!(get(base, "/v1/audit?limit=0").await.0, 400);
    assert_eq!(get(base, "/v1/audit?limit=1001").await.0, 400);

    // Metrics: a counter per action, and the state as gauges.
    tokio::time::sleep(Duration::from_millis(100)).await; // a tick refreshes the gauges
    let text = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for line in [
        r#"wo_queue_controls_total{action="pause",queue="q"} 1"#,
        r#"wo_queue_controls_total{action="drain",queue="q"} 1"#,
        r#"wo_queue_controls_total{action="resume",queue="q"} 1"#,
        r#"wo_queue_paused{queue="other"} 1"#,
        r#"wo_queue_paused{queue="q"} 0"#,
        r#"wo_queue_rejecting_submits{queue="q"} 0"#,
    ] {
        assert!(text.contains(line), "missing {line}");
    }
}

#[tokio::test]
async fn in_memory_pause_and_resume() {
    pause_and_resume(&in_memory().await).await;
}

#[tokio::test]
async fn in_memory_drain() {
    drain(&in_memory().await).await;
}

#[tokio::test]
async fn in_memory_audit_and_metrics() {
    audit_and_metrics(&in_memory().await).await;
}

#[tokio::test]
async fn requests_must_say_who_acts() {
    let base = in_memory().await;
    let (s, e) = post(&base, "/v1/queues/q/pause", json!({})).await;
    assert_eq!(s, 400);
    assert!(e["error"]["message"].as_str().unwrap().contains("X-Actor"));
    assert_eq!(
        post(&base, "/v1/queues/q/pause", json!({"actor": "  "}))
            .await
            .0,
        400
    );
    let long = "x".repeat(201);
    assert_eq!(
        post(&base, "/v1/queues/q/pause", json!({"actor": long}))
            .await
            .0,
        400
    );
    let reason = "x".repeat(2_001);
    assert_eq!(
        post(
            &base,
            "/v1/queues/q/pause",
            json!({"actor": "a", "reason": reason})
        )
        .await
        .0,
        400
    );
    assert_eq!(
        post(
            &base,
            "/v1/queues/q/drain",
            json!({"actor": "a", "reject_submits": true})
        )
        .await
        .0,
        400
    );
    assert_eq!(
        post(&base, "/v1/queues/a%20b/pause", json!({"actor": "a"}))
            .await
            .0,
        400
    );
    // Nothing was recorded.
    let (_, log) = get(&base, "/v1/audit").await;
    assert_eq!(log["entries"], json!([]));
}

#[tokio::test]
async fn in_memory_keeps_the_newest_audit_entries() {
    let base = in_memory().await;
    for i in 0..10_005 {
        let action = if i % 2 == 0 { "pause" } else { "resume" };
        let (s, _) = post(
            &base,
            &format!("/v1/queues/q/{action}"),
            json!({"actor": format!("a{i}")}),
        )
        .await;
        assert_eq!(s, 200);
    }
    let (_, log) = get(&base, "/v1/audit?limit=1").await;
    assert_eq!(log["entries"][0]["actor"], "a10004");
    let mut count = 0;
    let mut before = String::new();
    loop {
        let (_, page) = get(&base, &format!("/v1/audit?limit=1000{before}")).await;
        count += page["entries"].as_array().unwrap().len();
        match page["next"].as_u64() {
            Some(n) => before = format!("&before={n}"),
            None => break,
        }
    }
    assert_eq!(count, 10_000);
}

#[tokio::test]
async fn postgres_pause_and_resume() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    pause_and_resume(&on_postgres(&url).await).await;
}

#[tokio::test]
async fn postgres_drain() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    drain(&on_postgres(&url).await).await;
}

#[tokio::test]
async fn postgres_audit_and_metrics() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    audit_and_metrics(&on_postgres(&url).await).await;
}

#[tokio::test]
async fn a_paused_queue_stays_paused_after_a_restart() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let base = on_postgres(&url).await;
    submit(&base, json!({"queue": "q", "payload": 1})).await;
    act(
        &base,
        "pause",
        json!({"actor": "ops", "reject_submits": true, "reason": "incident"}),
    )
    .await;

    // Another orchestrator takes over the database.
    let base2 = on_postgres(&url).await;
    let p = poll(&base2, 0).await;
    assert_eq!(
        (p["tasks"].clone(), p["queue_paused"].clone()),
        (json!([]), json!(true))
    );
    assert_eq!(submit(&base2, json!({"queue": "q"})).await.0, 503);
    let (_, log) = get(&base2, "/v1/audit?queue=q").await;
    assert_eq!(log["entries"][0]["reason"], "incident");
    act(&base2, "resume", json!({"actor": "ops"})).await;
    assert_eq!(poll(&base2, 0).await["tasks"].as_array().unwrap().len(), 1);

    // A row this version cannot read is reported, not skipped.
    let mut db = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(
        "INSERT INTO wo_audit (at_ms, actor, action, queue, paused, reject_submits)
         VALUES (1, 'x', 'explode', 'q', false, false)",
    )
    .execute(&mut db)
    .await
    .unwrap();
    let (s, e) = get(&base2, "/v1/audit").await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (503, Some("store_unavailable"))
    );
}

/// Keeps nothing: what `Store` does by default.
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

/// Cannot read the audit log.
#[derive(Clone)]
struct Failing;

impl Store for Failing {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        Ok(())
    }

    async fn audit_log(&self, _: AuditQuery) -> Result<Vec<AuditRecord>, StoreError> {
        Err(StoreError::Database(sqlx::Error::PoolTimedOut))
    }
}

#[tokio::test]
async fn audit_log_from_other_stores() {
    let base = serve(AppState::with_store(sched(), Plain).unwrap()).await;
    act(&base, "pause", json!({"actor": "ops"})).await;
    let (s, log) = get(&base, "/v1/audit").await;
    assert_eq!((s, log["entries"].clone()), (200, json!([])));

    let base = serve(AppState::with_store(sched(), Failing).unwrap()).await;
    let (s, e) = get(&base, "/v1/audit").await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (503, Some("store_unavailable"))
    );
}
