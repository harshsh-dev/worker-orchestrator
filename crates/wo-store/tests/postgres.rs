//! Integration tests against a real PostgreSQL. Skipped unless `DATABASE_URL` is set, e.g.
//! `DATABASE_URL=postgres://wo:wo@localhost:5432/wo cargo test -p wo-store`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use serde_json::json;
use sqlx::Connection;
use wo_core::{
    BlockSpec, BlockState, Outcome, ParallelSpec, QueueConfig, Scheduler, Step, SubmitRequest,
    TaskState,
};
use wo_store::{PgStore, Store, StoreError, coalesce};

/// Creates a throwaway database and returns a store connected to it.
async fn fresh_store() -> Option<PgStore> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("wo_test_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').map_or(url.as_str(), |(b, _)| b);
    Some(
        PgStore::connect(&format!("{base}/{name}"), 4)
            .await
            .unwrap(),
    )
}

fn req(key: Option<&str>) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({"hello": "world"}),
        concurrency_key: key.map(Into::into),
        idempotency_key: None,
        ..SubmitRequest::default()
    }
}

#[tokio::test]
async fn crash_and_restore_round_trip() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 2,
            lease_ms: 60_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let a1 = s.submit(req(Some("a")), now).unwrap().0.id;
    let a2 = s.submit(req(Some("a")), now).unwrap().0.id;
    let b = s.submit(req(None), now).unwrap().0.id;
    let c = s
        .submit(
            SubmitRequest {
                idempotency_key: Some("idem".into()),
                ..req(None)
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let leased = s.poll("q", 10, now);
    let lb = leased.iter().find(|t| t.id == b).unwrap();
    s.complete(
        b,
        lb.lease_token,
        Outcome::Success {
            result: json!({"ok": 1}),
        },
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load().await.unwrap();
    assert_eq!(snap.tasks.len(), 4);
    assert_eq!(snap.queues[0].1.max_running, 2);

    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let done = r.get(b).unwrap();
    assert_eq!(done.state, TaskState::Succeeded);
    assert_eq!(done.result, Some(json!({"ok": 1})));
    assert_eq!(r.get(a1).unwrap().state, TaskState::Running);
    assert_eq!(r.get(a2).unwrap().state, TaskState::Queued);
    // Idempotency survives.
    let (again, created) = r
        .submit(
            SubmitRequest {
                idempotency_key: Some("idem".into()),
                ..req(None)
            },
            now,
        )
        .unwrap();
    assert!(!created);
    assert_eq!(again.id, c);
    // The original lease is still valid after restore.
    let la1 = leased.iter().find(|t| t.id == a1).unwrap();
    r.complete(
        a1,
        la1.lease_token,
        Outcome::Success {
            result: json!(null),
        },
        now,
    )
    .unwrap();
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let states: Vec<(String,)> = sqlx::query_as("SELECT state FROM wo_tasks WHERE id = $1")
        .bind(a1)
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(states[0].0, "succeeded");
}

#[tokio::test]
async fn large_batch_and_deletes() {
    let Some(store) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_millis(1));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 10_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    for _ in 0..5_000 {
        s.submit(req(None), now).unwrap();
    }
    let t0 = Instant::now();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    eprintln!("5,000 inserts in one batch: {:?}", t0.elapsed());

    let leased = s.poll("q", 10_000, now);
    for t in &leased {
        s.complete(
            t.id,
            t.lease_token,
            Outcome::Success { result: json!(1) },
            now,
        )
        .unwrap();
    }
    s.tick(now + Duration::from_secs(1));
    let changes = coalesce(s.drain_changes());
    store.apply(&changes).await.unwrap();
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM wo_tasks")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(n, 0, "finished tasks past retention are deleted");
}

fn block(name: &str) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        ..BlockSpec::default()
    })
}

#[tokio::test]
async fn multi_block_task_resumes_after_restore() {
    let Some(store) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let plan = Step::Sequence(vec![
        block("a"),
        Step::Parallel(ParallelSpec {
            steps: vec![block("b"), block("c")],
            join: wo_core::Join::All,
            on_failure: wo_core::OnFailure::FailFast,
        }),
    ]);
    let (task, _) = s
        .submit(
            SubmitRequest {
                queue: "q".into(),
                payload: json!({"input": 1}),
                idempotency_key: Some("t1".into()),
                plan: Some(plan),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap();
    let a = s.poll("q", 10, now).pop().unwrap();
    s.complete(
        a.id,
        a.lease_token,
        Outcome::Success { result: json!("A") },
        now,
    )
    .unwrap();
    let bc = s.poll("q", 10, now);
    assert_eq!(bc.len(), 2);
    s.checkpoint(
        bc[0].id,
        bc[0].lease_token,
        "half",
        json!({"done": 50}),
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    drop(s);

    let snap = store.load().await.unwrap();
    assert_eq!(snap.graphs.len(), 1);
    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let view = r.get(task.id).unwrap();
    let states: Vec<_> = view.blocks.unwrap().iter().map(|b| b.state).collect();
    assert_eq!(
        states,
        [
            BlockState::Succeeded,
            BlockState::Active,
            BlockState::Active
        ]
    );
    let b = r.get(bc[0].id).unwrap();
    assert_eq!(b.checkpoints[0].output, json!({"done": 50}));

    // Leases survive the restore; finish both branches with the original workers.
    for t in &bc {
        r.complete(
            t.id,
            t.lease_token,
            Outcome::Success {
                result: json!(t.block),
            },
            now,
        )
        .unwrap();
    }
    assert_eq!(r.get(task.id).unwrap().state, TaskState::Succeeded);
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let (state,): (String,) = sqlx::query_as("SELECT state FROM wo_task_graphs WHERE id = $1")
        .bind(task.id)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(state, "succeeded");

    // Idempotency of multi-block tasks survives a restart too.
    let snap = store.load().await.unwrap();
    let mut r2 = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let (again, created) = r2
        .submit(
            SubmitRequest {
                queue: "q".into(),
                idempotency_key: Some("t1".into()),
                plan: Some(block("x")),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap();
    assert!(!created);
    assert_eq!(again.id, task.id);
}

#[tokio::test]
async fn a_decided_task_keeps_its_key_across_a_restart() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let [t1, t2] = [(); 2].map(|()| {
        let req = SubmitRequest {
            plan: Some(Step::parallel([Step::block("x"), Step::block("y")])),
            ..req(Some("acct"))
        };
        s.submit(req, now).unwrap().0.id
    });
    let leased = s.poll("q", 10, now);
    assert_eq!(leased.len(), 2, "only the first task runs");
    let fatal = || Outcome::Failure {
        error: "no".into(),
        retryable: false,
    };
    s.complete(leased[0].id, leased[0].lease_token, fatal(), now)
        .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    drop(s); // crash: t1 has failed, but its other block still runs on a worker

    let snap = store.load().await.unwrap();
    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    assert_eq!(r.get(t1).unwrap().state, TaskState::Failed);
    assert_eq!(r.get(t2).unwrap().state, TaskState::Queued);
    assert!(r.poll("q", 10, now).is_empty(), "the key is still held");
    r.complete(leased[1].id, leased[1].lease_token, fatal(), now)
        .unwrap();
    let next = r.poll("q", 10, now);
    assert_eq!(next.len(), 2);
    assert!(next.iter().all(|t| t.parent_id == Some(t2)));
}

async fn connect_again(store: &PgStore) -> PgStore {
    let opts = store.pool().connect_options();
    let base = std::env::var("DATABASE_URL").unwrap();
    let base = base.rsplit_once('/').unwrap().0;
    PgStore::connect(&format!("{base}/{}", opts.get_database().unwrap()), 4)
        .await
        .unwrap()
}

/// An orchestrator is killed while PostgreSQL commits its last batch. The next one must
/// see that batch, or a resubmitted task would clash with the row forever.
#[tokio::test]
async fn a_new_owner_sees_the_batch_that_was_being_committed() {
    let Some(old) = fresh_store().await else {
        return;
    };
    // Makes the commit itself take a second.
    for sql in [
        "CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$",
        "CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON wo_tasks
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow()",
    ] {
        sqlx::query(sql).execute(old.pool()).await.unwrap();
    }
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let id = s.submit(req(None), now).unwrap().0.id;
    let changes = s.drain_changes();
    let writer = old.clone();
    let write = tokio::spawn(async move { writer.apply(&changes).await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!write.is_finished(), "still committing");
    write.abort();

    let snap = connect_again(&old).await.load().await.unwrap();
    let ids: Vec<_> = snap.tasks.iter().map(|t| t.id).collect();
    assert_eq!(ids, [id]);
}

#[tokio::test]
async fn a_replaced_owner_cannot_write() {
    let Some(old) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.submit(req(None), now).unwrap();
    old.apply(&s.drain_changes()).await.unwrap();

    let new = connect_again(&old).await;
    s.submit(req(None), now).unwrap();
    let changes = s.drain_changes();
    let refused = old.apply(&changes).await;
    assert!(matches!(refused, Err(StoreError::NotOwner)), "{refused:?}");
    assert_eq!(new.load().await.unwrap().tasks.len(), 1);
    new.apply(&changes).await.unwrap();
    assert_eq!(new.load().await.unwrap().tasks.len(), 2);
}

#[tokio::test]
async fn archived_keys_are_found_until_they_expire_and_then_purged() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let rec = |key: &str, graph: bool, expires_at_ms: u64| wo_core::KeyRecord {
        queue: "q".into(),
        key: key.into(),
        graph,
        task_id: uuid::Uuid::new_v4(),
        state: TaskState::Failed,
        attempt: 3,
        max_attempts: 3,
        priority: 7,
        created_at_ms: 1_000,
        finished_at_ms: 2_000,
        expires_at_ms,
    };
    let live = rec("a", false, 10_000);
    let changes = vec![
        wo_core::Change::ArchiveKey(Box::new(rec("a", false, 9_000))),
        wo_core::Change::ArchiveKey(Box::new(live.clone())),
        wo_core::Change::ArchiveKey(Box::new(rec("a", true, 5_000))),
        wo_core::Change::ArchiveKey(Box::new(rec("b", false, 5_000))),
    ];
    let batch = coalesce(changes);
    assert_eq!(batch.len(), 3, "the last record of a key wins");
    store.apply(&batch).await.unwrap();
    // Writing the same batch again is harmless.
    store.apply(&batch).await.unwrap();

    let one = |key: &str, graph: bool| vec![("q".to_owned(), key.to_owned(), graph)];
    let found = store.find_keys(one("a", false), 9_999).await.unwrap();
    assert_eq!(found, vec![live]);
    assert_eq!(
        store.find_keys(one("a", true), 4_000).await.unwrap().len(),
        1
    );
    assert!(
        store
            .find_keys(one("a", true), 5_000)
            .await
            .unwrap()
            .is_empty(),
        "expired"
    );
    let many = vec![
        ("q".to_owned(), "a".to_owned(), false),
        ("q".to_owned(), "b".to_owned(), false),
        ("q".to_owned(), "none".to_owned(), false),
        ("other".to_owned(), "a".to_owned(), false),
    ];
    assert_eq!(
        store.find_keys(many, 0).await.unwrap().len(),
        2,
        "one query, many keys"
    );

    assert_eq!(
        store.purge_keys(6_000, 1).await.unwrap(),
        1,
        "limited batch"
    );
    assert_eq!(store.purge_keys(6_000, 100).await.unwrap(), 1);
    assert_eq!(store.purge_keys(6_000, 100).await.unwrap(), 0);
    assert_eq!(store.find_keys(one("a", false), 0).await.unwrap().len(), 1);
}
