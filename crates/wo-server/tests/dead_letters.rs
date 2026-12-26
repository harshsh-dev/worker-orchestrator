//! Dead letters: listing tasks that failed for good, replaying them one at a time or in bulk,
//! and their lineage. Runs in memory and, with `DATABASE_URL`, on PostgreSQL (restart,
//! takeover, purge).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection;
use wo_core::{QueueConfig, Scheduler};
use wo_server::{api, state::AppState};
use wo_store::{PgStore, Store};

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_dead_{}", uuid::Uuid::new_v4().simple());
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

async fn in_memory() -> String {
    serve(
        AppState::in_memory(Scheduler::new(
            QueueConfig::default(),
            Duration::from_secs(60),
        ))
        .unwrap(),
    )
    .await
}

async fn on_postgres(url: &str) -> (String, Arc<AppState>, PgStore) {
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
    let state = AppState::with_store(sched, store.clone()).unwrap();
    (serve(Arc::clone(&state)).await, state, store)
}

async fn call(method: reqwest::Method, url: String, body: Option<Value>) -> (u16, Value) {
    let mut req = reqwest::Client::new().request(method, url);
    if let Some(b) = body {
        req = req.json(&b);
    }
    let res = req.send().await.unwrap();
    (
        res.status().as_u16(),
        res.json().await.unwrap_or(Value::Null),
    )
}

async fn post(base: &str, path: &str, body: Value) -> (u16, Value) {
    call(reqwest::Method::POST, format!("{base}{path}"), Some(body)).await
}

async fn get(base: &str, path: &str) -> (u16, Value) {
    call(reqwest::Method::GET, format!("{base}{path}"), None).await
}

async fn setup(base: &str) {
    let (s, _) = call(
        reqwest::Method::PUT,
        format!("{base}/v1/queues/q"),
        Some(json!({"max_running": 1000, "lease_ms": 30000})),
    )
    .await;
    assert_eq!(s, 200);
}

async fn submit(base: &str, body: Value) -> String {
    let (s, t) = post(base, "/v1/tasks", body).await;
    assert!(s == 201 || s == 200, "{s} {t}");
    t["id"].as_str().unwrap().to_owned()
}

/// Leases everything ready and settles it with `decide(payload)`: `None` succeeds,
/// `Some(error)` fails for good. Returns payloads by task id.
async fn work(base: &str, decide: impl Fn(&Value) -> Option<String>) -> HashMap<String, Value> {
    let mut seen = HashMap::new();
    loop {
        let (_, polled) = post(
            base,
            "/v1/workers/poll",
            json!({"queue": "q", "max_tasks": 1000, "wait_ms": 0}),
        )
        .await;
        let tasks = polled["tasks"].as_array().unwrap().clone();
        if tasks.is_empty() {
            return seen;
        }
        for t in tasks {
            let outcome = match decide(&t["payload"]) {
                None => json!({"status": "success", "result": null}),
                Some(error) => json!({"status": "failure", "error": error}),
            };
            let id = t["id"].as_str().unwrap();
            let (s, b) = post(
                base,
                &format!("/v1/tasks/{id}/complete"),
                json!({"lease_token": t["lease_token"], "outcome": outcome}),
            )
            .await;
            assert_eq!(s, 200, "{b}");
            let owner = t["parent_id"].as_str().unwrap_or(id);
            seen.insert(owner.to_owned(), t["payload"].clone());
        }
    }
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

fn ids(page: &Value) -> Vec<String> {
    page["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Payloads 0..6, one attempt each: even ones time out, odd ones are refused, 6 succeeds.
/// Plus a multi-block task whose block fails. Returns task ids by payload.
async fn fail_some(base: &str) -> Vec<String> {
    setup(base).await;
    let mut by_payload = Vec::new();
    for i in 0..7 {
        let mut body = json!({"queue": "q", "payload": i, "max_attempts": 1});
        if i < 3 {
            body["idempotency_key"] = json!(format!("order-{i}"));
        }
        by_payload.push(submit(base, body).await);
    }
    by_payload.push(
        submit(
            base,
            json!({"queue": "q", "payload": "graph", "plan": {"block": {"name": "a"}},
                   "max_attempts": 1}),
        )
        .await,
    );
    work(base, |p| match p.as_i64() {
        Some(6) => None,
        Some(i) if i % 2 == 0 => Some("Timeout talking to the bank".into()),
        Some(_) => Some("refused".into()),
        None => Some("block broke".into()),
    })
    .await;
    by_payload
}

async fn lists_filters_and_pages(base: &str) {
    let ids_by_payload = fail_some(base).await;
    let (s, all) = get(base, "/v1/queues/q/failed").await;
    assert_eq!(s, 200, "{all}");
    let listed = ids(&all);
    assert_eq!(
        listed.len(),
        7,
        "six failed tasks and one multi-block task: {all}"
    );
    assert!(all.get("next").is_none());
    assert!(!listed.contains(&ids_by_payload[6]), "succeeded");
    // Failures in the same millisecond are in id order: find the first task by its id.
    let first = all["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == json!(ids_by_payload[0]))
        .unwrap();
    assert_eq!(first["error"], "Timeout talking to the bank");
    assert_eq!(first["attempts"], 1);
    assert_eq!(first["graph"], false);
    assert_eq!(first["request"]["payload"], 0);
    assert_eq!(first["request"]["idempotency_key"], "order-0");
    assert_eq!(first["replays"], json!([]));
    let graph = all["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["graph"] == true)
        .unwrap();
    assert_eq!(graph["request"]["plan"], json!({"block": {"name": "a"}}));

    // Filters: error text (case ignored), and time.
    let (_, timeouts) = get(base, "/v1/queues/q/failed?error=TIMEOUT").await;
    let expect: Vec<_> = [0, 2, 4]
        .iter()
        .map(|&i| ids_by_payload[i].clone())
        .collect();
    assert_eq!(sorted(ids(&timeouts)), sorted(expect));
    let last_ms = all["tasks"][6]["failed_at_ms"].as_u64().unwrap();
    let (_, none) = get(
        base,
        &format!("/v1/queues/q/failed?since_ms={}", last_ms + 1),
    )
    .await;
    assert!(ids(&none).is_empty());
    let (_, early) = get(base, &format!("/v1/queues/q/failed?until_ms={last_ms}")).await;
    assert!(ids(&early).len() < 7);
    let (_, other) = get(base, "/v1/queues/other/failed").await;
    assert!(ids(&other).is_empty());

    // Pages of three cover everything once, in order.
    let mut paged = Vec::new();
    let mut after = String::new();
    loop {
        let (s, page) = get(base, &format!("/v1/queues/q/failed?limit=3{after}")).await;
        assert_eq!(s, 200);
        paged.extend(ids(&page));
        match page["next"].as_str() {
            Some(n) => after = format!("&after={n}"),
            None => break,
        }
    }
    assert_eq!(paged, listed);

    assert_eq!(get(base, "/v1/queues/q/failed?limit=0").await.0, 400);
    assert_eq!(get(base, "/v1/queues/q/failed?limit=1001").await.0, 400);
    let (s, bad) = get(base, "/v1/queues/q/failed?after=nope").await;
    assert_eq!(
        (s, bad["error"]["code"].as_str()),
        (400, Some("invalid_request"))
    );
    assert_eq!(get(base, "/v1/queues/q/failed?after=1.nope").await.0, 400);
}

async fn replays_one_at_a_time(base: &str) {
    let by_payload = fail_some(base).await;
    let original = &by_payload[0];

    let (s, r1) = post(base, &format!("/v1/tasks/{original}/replay"), json!({})).await;
    assert_eq!(s, 201, "{r1}");
    assert_eq!(r1["created"], true);
    assert_eq!(r1["replay_of"], json!(original));
    assert_ne!(r1["id"], json!(original));
    let r1_id = r1["id"].as_str().unwrap().to_owned();

    // A worker gets the same payload again; this time it fails again.
    let ran = work(base, |_| Some("still broken".into())).await;
    assert_eq!(ran.get(&r1_id), Some(&json!(0)));

    // The failed replay is a dead letter of its own and knows where it came from.
    let (_, page) = get(base, "/v1/queues/q/failed?error=still").await;
    assert_eq!(ids(&page), std::slice::from_ref(&r1_id));
    assert_eq!(page["tasks"][0]["replay_of"], json!(original));
    assert_eq!(
        page["tasks"][0]["request"]["idempotency_key"],
        "order-0:replay:1"
    );

    // A second replay of the original is a new task.
    let (s, r2) = post(base, &format!("/v1/tasks/{original}/replay"), json!({})).await;
    assert_eq!(s, 201);
    let r2_id = r2["id"].as_str().unwrap().to_owned();
    assert_ne!(r2_id, r1_id);

    let (s, lin) = get(base, &format!("/v1/tasks/{original}/lineage")).await;
    assert_eq!(s, 200);
    assert_eq!(lin["replays"], json!([r1_id, r2_id]));
    assert!(lin.get("replay_of").is_none());
    let (_, lin) = get(base, &format!("/v1/tasks/{r2_id}/lineage")).await;
    assert_eq!(
        (lin["replay_of"].clone(), lin["replays"].clone()),
        (json!(original), json!([]))
    );
    let (_, lin) = get(base, &format!("/v1/tasks/{r1_id}/lineage")).await;
    assert_eq!(lin["replay_of"], json!(original));

    // A replay that was submitted but not recorded (say, the call timed out) is found again
    // by its key instead of being made twice.
    let original = &by_payload[1];
    let lost = submit(
        base,
        json!({"queue": "q", "payload": 1, "idempotency_key": "order-1:replay:1"}),
    )
    .await;
    let (s, again) = post(base, &format!("/v1/tasks/{original}/replay"), json!({})).await;
    assert_eq!(
        (s, again["created"].clone()),
        (200, json!(false)),
        "{again}"
    );
    assert_eq!(again["id"], json!(lost));
    let (_, lin) = get(base, &format!("/v1/tasks/{original}/lineage")).await;
    assert_eq!(lin["replays"], json!([lost]));

    // Without a key of its own, the key derives from the task id.
    let keyless = &by_payload[3];
    post(base, &format!("/v1/tasks/{keyless}/replay"), json!({})).await;
    let (_, lin) = get(base, &format!("/v1/tasks/{keyless}/lineage")).await;
    let replay = lin["replays"][0].as_str().unwrap().to_owned();
    work(base, |_| Some("x".into())).await;
    let (_, page) = get(base, "/v1/queues/q/failed?error=x&limit=1000").await;
    let entry = page["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == json!(replay))
        .unwrap()
        .clone();
    assert_eq!(
        entry["request"]["idempotency_key"],
        json!(format!("{keyless}:replay:1"))
    );

    // A multi-block task is replayed with its plan.
    let graph = &by_payload[7];
    let (s, g) = post(base, &format!("/v1/tasks/{graph}/replay"), json!({})).await;
    assert_eq!(s, 201, "{g}");
    let (_, polled) = post(
        base,
        "/v1/workers/poll",
        json!({"queue": "q", "max_tasks": 10, "wait_ms": 0}),
    )
    .await;
    let blocks: Vec<_> = polled["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["parent_id"] == g["id"])
        .map(|t| t["block"].clone())
        .collect();
    assert_eq!(blocks, [json!("a")]);

    // Only failed tasks can be replayed.
    let (s, e) = post(
        base,
        &format!("/v1/tasks/{}/replay", by_payload[6]),
        json!({}),
    )
    .await;
    assert_eq!(
        (s, e["error"]["code"].as_str()),
        (409, Some("not_failed")),
        "{e}"
    );
    let unknown = uuid::Uuid::new_v4();
    let (s, e) = post(base, &format!("/v1/tasks/{unknown}/replay"), json!({})).await;
    assert_eq!((s, e["error"]["code"].as_str()), (404, Some("not_found")));
    assert_eq!(
        get(base, &format!("/v1/tasks/{unknown}/lineage")).await.0,
        404
    );
    // A task that is not failed has a lineage without replays.
    let (s, lin) = get(base, &format!("/v1/tasks/{}/lineage", by_payload[6])).await;
    assert_eq!((s, lin["replays"].clone()), (200, json!([])));
}

async fn replays_in_bulk(base: &str) {
    let by_payload = fail_some(base).await;
    let refused: Vec<_> = [1, 3, 5].iter().map(|&i| by_payload[i].clone()).collect();

    // A dry run lists what would be replayed and changes nothing.
    let (s, dry) = post(
        base,
        "/v1/queues/q/failed:replay",
        json!({"error": "refused", "dry_run": true}),
    )
    .await;
    assert_eq!(s, 200, "{dry}");
    assert_eq!(dry["dry_run"], true);
    let originals: Vec<_> = dry["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["original"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(sorted(originals.clone()), sorted(refused.clone()));
    let order_1 = dry["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["original"] == json!(by_payload[1]))
        .unwrap();
    assert_eq!(order_1["key"], "order-1:replay:1");
    assert!(order_1.get("task").is_none());
    assert!(
        work(base, |_| None).await.is_empty(),
        "nothing was submitted"
    );

    // The real run, two at a time: the second call goes on where the first stopped.
    let mut made = Vec::new();
    for expect in [2, 1, 0] {
        let (s, res) = post(
            base,
            "/v1/queues/q/failed:replay",
            json!({"error": "refused", "limit": 2}),
        )
        .await;
        assert_eq!(s, 200, "{res}");
        let results = res["results"].as_array().unwrap();
        assert_eq!(results.len(), expect, "{res}");
        for r in results {
            assert_eq!(r["status"], 201, "{r}");
            made.push((
                r["original"].as_str().unwrap().to_owned(),
                r["task"]["id"].as_str().unwrap().to_owned(),
            ));
        }
    }
    assert_eq!(
        made.iter().map(|(o, _)| o.clone()).collect::<Vec<_>>(),
        originals,
        "in the order listed"
    );
    let ran = work(base, |_| None).await;
    for (original, replay) in &made {
        let payload = by_payload.iter().position(|id| id == original).unwrap();
        assert_eq!(ran.get(replay), Some(&json!(payload)));
    }

    // `replayed: true` picks the ones already replayed; `null` takes all.
    let (_, again) = post(
        base,
        "/v1/queues/q/failed:replay",
        json!({"error": "refused", "replayed": true, "dry_run": true}),
    )
    .await;
    assert_eq!(again["results"].as_array().unwrap().len(), 3);
    assert!(
        again["results"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["key"] == "order-1:replay:2"),
        "{again}"
    );
    let (_, all) = post(
        base,
        "/v1/queues/q/failed:replay",
        json!({"replayed": null, "dry_run": true, "limit": 1000}),
    )
    .await;
    assert_eq!(all["results"].as_array().unwrap().len(), 7);

    // A replay refused by the scheduler is reported per task.
    post(
        base,
        "/v1/queues/q/failed:replay",
        json!({"error": "timeout", "limit": 1}),
    )
    .await;
    assert_eq!(
        post(base, "/v1/queues/q/failed:replay", json!({"limit": 0}))
            .await
            .0,
        400
    );
    assert_eq!(
        post(
            base,
            "/v1/queues/q/failed:replay",
            json!({"dry_run": "yes"})
        )
        .await
        .0,
        400
    );
}

#[tokio::test]
async fn in_memory_lists_filters_and_pages() {
    lists_filters_and_pages(&in_memory().await).await;
}

#[tokio::test]
async fn in_memory_replays_one_at_a_time() {
    replays_one_at_a_time(&in_memory().await).await;
}

#[tokio::test]
async fn in_memory_replays_in_bulk() {
    replays_in_bulk(&in_memory().await).await;
}

#[tokio::test]
async fn in_memory_reports_refused_replays() {
    let mut sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    sched.limit_unfinished(4);
    let base = serve(AppState::in_memory(sched).unwrap()).await;
    setup(&base).await;
    for i in 0..4 {
        submit(
            &base,
            json!({"queue": "q", "payload": i, "max_attempts": 1}),
        )
        .await;
    }
    work(&base, |_| Some("no".into())).await;
    // Fill memory again so replays are refused.
    for i in 0..3 {
        submit(&base, json!({"queue": "q", "payload": i})).await;
    }
    let (s, res) = post(base.as_str(), "/v1/queues/q/failed:replay", json!({})).await;
    assert_eq!(s, 200);
    let statuses: Vec<_> = res["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["status"].as_u64().unwrap())
        .collect();
    assert_eq!(statuses.iter().filter(|&&s| s == 201).count(), 1, "{res}");
    assert_eq!(statuses.iter().filter(|&&s| s == 429).count(), 3, "{res}");
    let refused = res["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["status"] == 429)
        .unwrap();
    assert_eq!(refused["error"]["code"], "overloaded");
    assert!(refused.get("task").is_none());
    // Refused ones were not counted as replayed: the next call takes them.
    let (_, dry) = post(
        &base,
        "/v1/queues/q/failed:replay",
        json!({"dry_run": true}),
    )
    .await;
    assert_eq!(dry["results"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn postgres_lists_filters_and_pages() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    lists_filters_and_pages(&on_postgres(&url).await.0).await;
}

#[tokio::test]
async fn postgres_replays_one_at_a_time() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    replays_one_at_a_time(&on_postgres(&url).await.0).await;
}

#[tokio::test]
async fn postgres_replays_in_bulk() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    replays_in_bulk(&on_postgres(&url).await.0).await;
}

#[tokio::test]
async fn dead_letters_and_lineage_survive_a_takeover() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let (base, _old, _) = on_postgres(&url).await;
    let by_payload = fail_some(&base).await;
    let (s, r) = post(
        &base,
        &format!("/v1/tasks/{}/replay", by_payload[0]),
        json!({}),
    )
    .await;
    assert_eq!(s, 201);
    let (_, before) = get(&base, "/v1/queues/q/failed").await;

    // Another orchestrator takes over the database: it has the dead letters and lineage.
    let (base2, _new, store) = on_postgres(&url).await;
    let (_, after) = get(&base2, "/v1/queues/q/failed").await;
    assert_eq!(ids(&after), ids(&before));
    assert_eq!(after["tasks"][0]["replays"], json!([r["id"]]));
    let (_, lin) = get(
        &base2,
        &format!("/v1/tasks/{}/lineage", r["id"].as_str().unwrap()),
    )
    .await;
    assert_eq!(lin["replay_of"], json!(by_payload[0]));

    // The old one may no longer record anything.
    let (s, _) = post(
        &base,
        &format!("/v1/tasks/{}/replay", by_payload[2]),
        json!({}),
    )
    .await;
    assert_eq!(s, 503);
    let (_, lin) = get(&base2, &format!("/v1/tasks/{}/lineage", by_payload[2])).await;
    assert_eq!(lin["replays"], json!([]));

    // The new one replays, idempotently by key.
    let (s, r2) = post(
        &base2,
        &format!("/v1/tasks/{}/replay", by_payload[2]),
        json!({}),
    )
    .await;
    assert_eq!(s, 201, "{r2}");

    // Old dead letters and lineage are purged.
    let far = u64::MAX / 2;
    let purged = store.purge_dead_letters(far, 3).await.unwrap();
    assert_eq!(purged, 3 + 2, "three letters, both lineage rows");
    let purged = store.purge_dead_letters(far, 1_000).await.unwrap();
    assert!(purged >= 4, "{purged}");
    let (_, empty) = get(&base2, "/v1/queues/q/failed").await;
    assert!(ids(&empty).is_empty(), "{empty}");
    assert_eq!(store.purge_dead_letters(far, 1_000).await.unwrap(), 0);
}
