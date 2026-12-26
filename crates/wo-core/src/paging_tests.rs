//! Paging: waiting work beyond a hot window per queue is kept only in the store.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::tests::persistence::Fake;
use crate::{
    Change, Error, LeasedTask, Outcome, QueueConfig, Scheduler, Step, SubmitRequest, TaskId,
    TaskState,
};

fn paging(hot: usize, max_per_key: u32) -> (Scheduler, Fake, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 100,
            max_per_key,
            lease_ms: 60_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    s.enable_paging(hot);
    let mut fake = Fake::default();
    fake.apply(s.drain_changes());
    (s, fake, Instant::now())
}

fn task(payload: Value, priority: u8, key: Option<&str>) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload,
        priority,
        concurrency_key: key.map(Into::into),
        ..SubmitRequest::default()
    }
}

/// Hands changes to the store and answers the scheduler's page-in requests.
fn sync(s: &mut Scheduler, fake: &mut Fake, now: Instant) -> usize {
    fake.apply(s.drain_changes());
    let mut loaded = 0;
    for req in s.page_requests(now) {
        let items = fake.page(&req);
        loaded += s.page_in(&req, items, now);
    }
    fake.apply(s.drain_changes());
    loaded
}

fn done(s: &mut Scheduler, t: &LeasedTask, now: Instant) {
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Success {
            result: t.payload.clone(),
        },
        now,
    )
    .unwrap();
}

/// Runs everything one task at a time; returns the payloads in start order.
fn run_all(s: &mut Scheduler, fake: &mut Fake, now: Instant) -> Vec<Value> {
    let mut order = Vec::new();
    let mut now = now;
    for _ in 0..10_000 {
        sync(s, fake, now);
        let Some(t) = s.poll("q", 1, now).pop() else {
            if s.queue_stats()[0].paged == 0 {
                return order;
            }
            now += Duration::from_secs(1); // past a page-in pause
            continue;
        };
        order.push(t.payload.clone());
        done(s, &t, now);
    }
    panic!("did not finish");
}

#[test]
fn only_the_hot_window_is_held_in_memory() {
    let (mut s, mut fake, now) = paging(3, 1);
    let mut ids = Vec::new();
    for i in 0..10 {
        let (view, created) = s.submit(task(json!(i), 0, None), now).unwrap();
        assert!(created);
        assert_eq!(view.state, TaskState::Queued);
        ids.push(view.id);
    }
    assert_eq!(s.task_count(), 3);
    let stats = &s.queue_stats()[0];
    assert_eq!((stats.ready, stats.paged), (3, 7));
    let changes = s.drain_changes();
    let paged = changes
        .iter()
        .filter(|c| matches!(c, Change::PageOutTask(_)))
        .count();
    assert_eq!(paged, 7, "the rest goes only to the store");
    fake.apply(changes);
    // A task the store holds looks queued.
    let stored = fake.tasks_by_id(ids[9]);
    assert_eq!(s.view_of(&stored, now).unwrap().id, ids[9]);

    let order = run_all(&mut s, &mut fake, now);
    assert_eq!(order, (0..10).map(|i| json!(i)).collect::<Vec<_>>());
    assert_eq!(s.queue_stats()[0].paged, 0);
}

#[test]
fn the_window_refills_before_it_runs_dry() {
    let (mut s, mut fake, now) = paging(8, 1);
    for i in 0..20 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    sync(&mut s, &mut fake, now);
    assert_eq!(s.queue_stats()[0].ready, 8);
    // Starting two leaves 6, at the refill mark: nothing loaded yet.
    for t in s.poll("q", 2, now) {
        done(&mut s, &t, now);
    }
    assert_eq!(sync(&mut s, &mut fake, now), 0);
    let t = s.poll("q", 1, now).pop().unwrap();
    done(&mut s, &t, now);
    assert_eq!(sync(&mut s, &mut fake, now), 3, "refilled to the window");
    assert_eq!(s.queue_stats()[0].ready, 8);
}

#[test]
fn a_higher_priority_task_is_loaded_ahead_of_the_window() {
    let (mut s, mut fake, now) = paging(2, 1);
    for i in 0..5 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    s.submit(task(json!("urgent"), 9, None), now).unwrap();
    assert_eq!(
        s.queue_stats()[0].paged,
        4,
        "behind the others in the store"
    );
    sync(&mut s, &mut fake, now);
    let first = s.poll("q", 1, now).pop().unwrap();
    assert_eq!(first.payload, json!("urgent"));
    done(&mut s, &first, now);
    let order = run_all(&mut s, &mut fake, now);
    assert_eq!(order, (0..5).map(|i| json!(i)).collect::<Vec<_>>());
}

#[test]
fn per_key_order_holds_across_priorities() {
    let (mut s, mut fake, now) = paging(1, 1);
    s.submit(task(json!("a1"), 0, Some("a")), now).unwrap();
    s.submit(task(json!("a2"), 0, Some("a")), now).unwrap();
    // Later and more urgent, but its key runs in submit order.
    s.submit(task(json!("a3"), 5, Some("a")), now).unwrap();
    s.submit(task(json!("b1"), 0, Some("b")), now).unwrap();
    let mut now = now;
    let mut running: HashMap<String, TaskId> = HashMap::new();
    let mut order_a = Vec::new();
    for _ in 0..200 {
        sync(&mut s, &mut fake, now);
        for t in s.poll("q", 10, now) {
            let name = t.payload.as_str().unwrap().to_owned();
            let key = name[..1].to_owned();
            assert!(
                running.insert(key, t.id).is_none(),
                "two tasks of one key at once"
            );
            if name.starts_with('a') {
                order_a.push(name);
            }
            done(&mut s, &t, now);
        }
        running.clear();
        if s.queue_stats()[0].paged == 0 && s.queue_stats()[0].ready == 0 {
            break;
        }
        now += Duration::from_millis(300);
    }
    assert_eq!(order_a, ["a1", "a2", "a3"]);
}

#[test]
fn a_key_waits_with_at_most_max_per_key_tasks_in_memory() {
    let (mut s, mut fake, now) = paging(100, 1);
    // Fill the window's first part so that the rest of key "a" is paged.
    for i in 0..100 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    for i in 0..50 {
        s.submit(task(json!(format!("a{i}")), 0, Some("a")), now)
            .unwrap();
    }
    for t in s.poll("q", 100, now) {
        done(&mut s, &t, now);
    }
    sync(&mut s, &mut fake, now);
    // One task of "a" is in memory; the others wait in the store behind it.
    assert_eq!(s.task_count() - 100, 1);
    assert_eq!(s.queue_stats()[0].paged, 49);
}

#[test]
fn keys_of_paged_tasks_are_known_until_the_store_has_them() {
    let (mut s, mut fake, now) = paging(1, 1);
    s.submit(task(json!(0), 0, None), now).unwrap();
    let keyed = SubmitRequest {
        idempotency_key: Some("k".into()),
        ..task(json!(1), 0, None)
    };
    let (first, created) = s.submit(keyed.clone(), now).unwrap();
    assert!(created);
    assert!(s.knows_key("q", "k", false, now));
    let (again, created) = s.submit(keyed.clone(), now).unwrap();
    assert_eq!((again.id, created), (first.id, false));

    fake.apply(s.drain_changes());
    s.forget_paged_keys(s.last_submit_seq());
    assert!(
        !s.knows_key("q", "k", false, now),
        "the store answers for it now"
    );
    // Once paged in, memory knows it again.
    let order = run_all(&mut s, &mut fake, now);
    assert_eq!(order.len(), 2);
    assert!(s.knows_key("q", "k", false, now));
}

#[test]
fn multi_block_tasks_are_paged_too() {
    let (mut s, mut fake, now) = paging(2, 1);
    let plan = Step::sequence([Step::block("x"), Step::block("y")]);
    for i in 0..6 {
        s.submit(
            SubmitRequest {
                plan: Some(plan.clone()),
                ..task(json!(i), 0, None)
            },
            now,
        )
        .unwrap();
    }
    assert_eq!(s.graph_count(), 2);
    assert_eq!(s.queue_stats()[0].paged, 4);
    let changes = s.drain_changes();
    assert_eq!(
        changes
            .iter()
            .filter(|c| matches!(c, Change::PageOutGraph(_)))
            .count(),
        4
    );
    fake.apply(changes);
    let mut ran = Vec::new();
    let mut now = now;
    for _ in 0..200 {
        sync(&mut s, &mut fake, now);
        for t in s.poll("q", 10, now) {
            ran.push(t.block.clone().unwrap());
            done(&mut s, &t, now);
        }
        if s.queue_stats()[0].paged == 0 && s.queue_stats()[0].ready == 0 {
            break;
        }
        now += Duration::from_millis(300);
    }
    assert_eq!(ran.iter().filter(|b| *b == "x").count(), 6);
    assert_eq!(ran.iter().filter(|b| *b == "y").count(), 6);
}

#[test]
fn delayed_tasks_stay_in_memory() {
    let (mut s, _, now) = paging(1, 1);
    s.submit(task(json!(0), 0, None), now).unwrap();
    s.submit(
        SubmitRequest {
            delay_ms: Some(1_000),
            ..task(json!(1), 0, None)
        },
        now,
    )
    .unwrap();
    assert_eq!(s.task_count(), 2);
    assert_eq!(s.queue_stats()[0].paged, 0);
}

#[test]
fn a_full_memory_refuses_what_it_cannot_page() {
    let (mut s, now) = {
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
        s.limit_unfinished(2);
        (s, Instant::now())
    };
    s.submit(task(json!(0), 0, None), now).unwrap();
    s.submit(task(json!(1), 0, None), now).unwrap();
    let err = s.submit(task(json!(2), 0, None), now).unwrap_err();
    assert!(matches!(err, Error::Overloaded(_)), "{err:?}");
    // Finished tasks do not count.
    let t = s.poll("q", 1, now).pop().unwrap();
    done(&mut s, &t, now);
    s.submit(task(json!(3), 0, None), now).unwrap();

    // With paging, new work goes to the store instead, and page-ins wait.
    let (mut s, mut fake, now) = paging(10, 1);
    s.limit_unfinished(2);
    for i in 0..5 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    assert_eq!(s.task_count(), 2);
    assert_eq!(sync(&mut s, &mut fake, now), 0, "full: nothing paged in");
    let order = run_all(&mut s, &mut fake, now);
    assert_eq!(order.len(), 5);
}

#[test]
fn a_paged_task_can_be_cancelled() {
    let (mut s, mut fake, now) = paging(1, 1);
    s.submit(task(json!(0), 0, None), now).unwrap();
    let (paged, _) = s.submit(task(json!(1), 0, None), now).unwrap();
    fake.apply(s.drain_changes());
    assert!(s.get(paged.id).is_none());
    let stored = fake.tasks_by_id(paged.id);
    fake.paged.remove(&paged.id);
    s.page_in_one(stored, now);
    let view = s.cancel(paged.id, now).unwrap();
    assert_eq!(view.state, TaskState::Cancelled);
    assert_eq!(s.queue_stats()[0].paged, 0);
    let order = run_all(&mut s, &mut fake, now);
    assert_eq!(order, [json!(0)]);
}

#[test]
fn without_paging_nothing_changes() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let now = Instant::now();
    for i in 0..100 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    assert_eq!(s.task_count(), 100);
    assert!(s.page_requests(now).is_empty());
}

#[test]
fn started_tasks_leave_the_window() {
    let (mut s, mut fake, now) = paging(4, 1);
    for i in 0..12 {
        s.submit(task(json!(i), 0, None), now).unwrap();
    }
    sync(&mut s, &mut fake, now);
    let running = s.poll("q", 4, now);
    assert_eq!(running.len(), 4);
    // Still running, yet no longer waiting: the window takes the next four.
    assert_eq!(sync(&mut s, &mut fake, now), 4);
    let next = s.poll("q", 10, now);
    assert_eq!(
        next.iter().map(|t| t.payload.clone()).collect::<Vec<_>>(),
        (4..8).map(|i| json!(i)).collect::<Vec<_>>()
    );
}

#[test]
fn a_started_multi_block_task_leaves_the_window() {
    let (mut s, mut fake, now) = paging(2, 1);
    let plan = Step::sequence([Step::block("x"), Step::block("y")]);
    for i in 0..4 {
        s.submit(
            SubmitRequest {
                plan: Some(plan.clone()),
                ..task(json!(i), 0, None)
            },
            now,
        )
        .unwrap();
    }
    sync(&mut s, &mut fake, now);
    assert_eq!(s.poll("q", 2, now).len(), 2, "first blocks of two tasks");
    assert_eq!(sync(&mut s, &mut fake, now), 2, "the other two are loaded");
    assert_eq!(s.graph_count(), 4);
}

#[test]
fn finished_tasks_beyond_the_limit_are_forgotten_early() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(3_600));
    s.limit_finished(3);
    let now = Instant::now();
    let mut ids = Vec::new();
    for i in 0..5 {
        let req = SubmitRequest {
            idempotency_key: Some(format!("k{i}")),
            ..task(json!(i), 0, None)
        };
        ids.push(s.submit(req, now).unwrap().0.id);
    }
    for t in s.poll("q", 5, now) {
        done(&mut s, &t, now);
    }
    s.tick(now);
    assert_eq!(s.task_count(), 3, "the newest three stay");
    assert!(s.get(ids[0]).is_none() && s.get(ids[4]).is_some());
    let changes = s.drain_changes();
    let deleted = changes
        .iter()
        .filter(|c| matches!(c, Change::DeleteTask(_)))
        .count();
    let archived = changes
        .iter()
        .filter(|c| matches!(c, Change::ArchiveKey(_)))
        .count();
    assert_eq!((deleted, archived), (2, 2), "as at the end of retention");
}
