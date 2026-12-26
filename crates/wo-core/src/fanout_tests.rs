//! Dynamic fan-out: child tasks spawned at run time, and waiting for a group of them.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::scheduler::child_id_of;
use crate::tests::persistence::Fake;
use crate::{
    AwaitAck, Error, Join, LeasedTask, NodeStatus, OnFailure, Outcome, ParentClose, QueueConfig,
    Scheduler, SpawnAck, SpawnRequest, Step, SubmitRequest, TaskId, TaskState,
};

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    for q in ["parents", "kids"] {
        s.configure_queue(
            q,
            QueueConfig {
                max_running: 100_000,
                lease_ms: 1_000,
                retry_backoff_ms: 10,
                ..QueueConfig::default()
            },
        )
        .unwrap();
    }
    (s, Instant::now())
}

fn parent_req() -> SubmitRequest {
    SubmitRequest {
        queue: "parents".into(),
        payload: json!("fan out"),
        ..SubmitRequest::default()
    }
}

fn kid(n: u32) -> SubmitRequest {
    SubmitRequest {
        queue: "kids".into(),
        payload: json!(n),
        ..SubmitRequest::default()
    }
}

fn kids(range: std::ops::Range<u32>) -> Vec<SubmitRequest> {
    range.map(kid).collect()
}

/// Submits a parent and leases it.
fn start_parent(s: &mut Scheduler, now: Instant) -> LeasedTask {
    s.submit(parent_req(), now).unwrap();
    s.poll("parents", 1, now).pop().unwrap()
}

fn spawn(
    s: &mut Scheduler,
    p: &LeasedTask,
    group: &str,
    start: u32,
    children: Vec<SubmitRequest>,
    now: Instant,
) -> Result<SpawnAck, Error> {
    s.spawn(
        p.id,
        SpawnRequest {
            lease_token: p.lease_token,
            group: group.into(),
            start,
            children,
            on_parent_close: ParentClose::Cancel,
        },
        now,
    )
}

fn await_all(s: &mut Scheduler, p: &LeasedTask, group: &str, now: Instant) -> AwaitAck {
    s.await_children(
        p.id,
        p.lease_token,
        group,
        Join::All,
        OnFailure::FailFast,
        now,
    )
    .unwrap()
}

fn succeed(s: &mut Scheduler, t: &LeasedTask, now: Instant) {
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

fn fail(s: &mut Scheduler, t: &LeasedTask, now: Instant) {
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable: false,
        },
        now,
    )
    .unwrap();
}

fn state(s: &Scheduler, id: TaskId) -> TaskState {
    s.get(id).unwrap().state
}

#[test]
fn a_parent_waits_for_its_children_and_runs_again_when_they_are_done() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    let ack = spawn(&mut s, &p, "items", 0, kids(0..3), now).unwrap();
    assert_eq!((ack.ids.len(), ack.spawned), (3, 3));
    assert_eq!(ack.ids[1], child_id_of(p.id, "items", 1));

    let waiting = await_all(&mut s, &p, "items", now);
    assert_eq!(waiting.group.outcome, None, "not decided: the parent waits");
    assert_eq!(state(&s, p.id), TaskState::Waiting);
    assert!(
        s.poll("parents", 1, now).is_empty(),
        "a waiting parent is not handed out"
    );
    assert_eq!(s.queue_stats()[0].running, 0, "it holds no permit");
    assert!(
        matches!(
            s.heartbeat(p.id, p.lease_token, now),
            Err(Error::LeaseLost(_))
        ),
        "its lease ended"
    );

    let children = s.poll("kids", 10, now);
    assert_eq!(children.len(), 3);
    let view = s.get(children[0].id).unwrap();
    let link = view.spawned_by.unwrap();
    assert_eq!(
        (link.parent, link.group.as_str(), link.index),
        (p.id, "items", 0)
    );
    for c in &children[..2] {
        succeed(&mut s, c, now);
    }
    assert_eq!(state(&s, p.id), TaskState::Waiting);
    succeed(&mut s, &children[2], now);
    assert_eq!(
        state(&s, p.id),
        TaskState::Queued,
        "the join is met: queued again"
    );

    // The handler runs from the start: its spawn and await answer from what is recorded.
    let again = s.poll("parents", 1, now).pop().unwrap();
    assert_eq!(again.attempt, 1, "waiting did not use up an attempt");
    let ack = spawn(&mut s, &again, "items", 0, kids(0..3), now).unwrap();
    assert_eq!(ack.ids, children.iter().map(|c| c.id).collect::<Vec<_>>());
    assert!(
        s.poll("kids", 10, now).is_empty(),
        "no child was created twice"
    );
    let done = await_all(&mut s, &again, "items", now);
    assert_eq!(done.group.outcome, Some(NodeStatus::Succeeded));
    assert_eq!((done.group.spawned, done.group.succeeded), (3, 3));
    assert_eq!(
        state(&s, p.id),
        TaskState::Running,
        "decided: the lease goes on"
    );
    succeed(&mut s, &again, now);
    let view = s.get(p.id).unwrap();
    assert_eq!(view.state, TaskState::Succeeded);
    assert_eq!(view.children.len(), 1, "the tree is visible on the parent");
}

#[test]
fn spawns_are_numbered_and_idempotent() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..4), now).unwrap();
    // Repeating the call, or a part of it, creates nothing new.
    let ack = spawn(&mut s, &p, "g", 2, kids(2..4), now).unwrap();
    assert_eq!(ack.spawned, 4);
    // Overlapping: only the tail is new.
    let ack = spawn(&mut s, &p, "g", 3, kids(3..6), now).unwrap();
    assert_eq!(ack.spawned, 6);
    assert_eq!(s.poll("kids", 100, now).len(), 6);
    // A gap is refused.
    let gap = spawn(&mut s, &p, "g", 7, kids(7..8), now).unwrap_err();
    assert!(matches!(gap, Error::Invalid(m) if m.contains("starts at 6")));
    // So is a different close policy for the same group.
    let other = s
        .spawn(
            p.id,
            SpawnRequest {
                lease_token: p.lease_token,
                group: "g".into(),
                start: 6,
                children: kids(6..7),
                on_parent_close: ParentClose::Abandon,
            },
            now,
        )
        .unwrap_err();
    assert!(matches!(other, Error::Invalid(_)));
    // An awaited group takes no new children, but repeats still answer.
    s.await_children(
        p.id,
        p.lease_token,
        "g",
        Join::All,
        OnFailure::FailFast,
        now,
    )
    .unwrap();
    assert_eq!(state(&s, p.id), TaskState::Waiting);
}

#[test]
fn an_awaited_group_is_closed_to_new_children() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    let c = s.poll("kids", 1, now).pop().unwrap();
    succeed(&mut s, &c, now);
    let ack = await_all(&mut s, &p, "g", now);
    assert_eq!(ack.group.outcome, Some(NodeStatus::Succeeded));
    assert_eq!(
        spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap().spawned,
        1
    );
    let err = spawn(&mut s, &p, "g", 1, kids(1..2), now).unwrap_err();
    assert!(matches!(err, Error::Invalid(m) if m.contains("new group")));
    // Awaiting again with another join is a mistake.
    let err = s
        .await_children(
            p.id,
            p.lease_token,
            "g",
            Join::Any,
            OnFailure::FailFast,
            now,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));
}

#[test]
fn bad_spawns_create_nothing() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    let mut with_key = kid(1);
    with_key.idempotency_key = Some("k".into());
    let err = spawn(&mut s, &p, "g", 0, vec![kid(0), with_key], now).unwrap_err();
    assert!(matches!(err, Error::Invalid(m) if m.contains("idempotency_key")));
    let bad_queue = SubmitRequest {
        queue: "no spaces".into(),
        ..kid(0)
    };
    assert!(spawn(&mut s, &p, "g", 0, vec![kid(0), bad_queue], now).is_err());
    let too_many = (0..1_001).map(kid).collect();
    assert!(spawn(&mut s, &p, "g", 0, too_many, now).is_err());
    assert!(spawn(&mut s, &p, "", 0, kids(0..1), now).is_err());
    assert!(s.poll("kids", 10, now).is_empty());
    // A stale lease cannot spawn.
    let stale = LeasedTask {
        lease_token: p.lease_token + 1,
        ..p.clone()
    };
    assert!(matches!(
        spawn(&mut s, &stale, "g", 0, kids(0..1), now),
        Err(Error::LeaseLost(_))
    ));
}

#[test]
fn an_empty_group_is_decided_at_once() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    let ack = await_all(&mut s, &p, "nothing", now);
    assert_eq!(ack.group.outcome, Some(NodeStatus::Succeeded));
    assert_eq!(state(&s, p.id), TaskState::Running);
    let err = s
        .await_children(
            p.id,
            p.lease_token,
            "none",
            Join::Any,
            OnFailure::FailFast,
            now,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));
    spawn(&mut s, &p, "two", 0, kids(0..2), now).unwrap();
    let err = s
        .await_children(
            p.id,
            p.lease_token,
            "two",
            Join::AtLeast(3),
            OnFailure::FailFast,
            now,
        )
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(m) if m.contains("at_least")));
}

#[test]
fn any_takes_the_first_success_and_cancels_the_rest() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "race", 0, kids(0..4), now).unwrap();
    let running = s.poll("kids", 2, now); // two run, two wait
    s.await_children(
        p.id,
        p.lease_token,
        "race",
        Join::Any,
        OnFailure::FailFast,
        now,
    )
    .unwrap();
    succeed(&mut s, &running[0], now);
    assert_eq!(state(&s, p.id), TaskState::Queued);
    let g = s.child_group(p.id, "race").unwrap();
    assert_eq!(g.outcome, Some(NodeStatus::Succeeded));
    assert_eq!(g.cancelled, 2, "the waiting ones are cancelled at once");
    // The running one learns it on its next heartbeat; its end still counts.
    assert!(
        s.heartbeat(running[1].id, running[1].lease_token, now)
            .unwrap()
            .cancel_requested
    );
    succeed(&mut s, &running[1], now);
    let g = s.child_group(p.id, "race").unwrap();
    assert_eq!((g.succeeded, g.cancelled, g.failed), (2, 2, 0));
    assert_eq!(g.outcome, Some(NodeStatus::Succeeded), "decided is final");
}

#[test]
fn at_least_succeeds_at_its_quorum() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "q", 0, kids(0..5), now).unwrap();
    s.await_children(
        p.id,
        p.lease_token,
        "q",
        Join::AtLeast(2),
        OnFailure::FailFast,
        now,
    )
    .unwrap();
    let c = s.poll("kids", 5, now);
    fail(&mut s, &c[0], now);
    fail(&mut s, &c[1], now);
    fail(&mut s, &c[2], now);
    assert_eq!(state(&s, p.id), TaskState::Waiting, "two can still succeed");
    succeed(&mut s, &c[3], now);
    succeed(&mut s, &c[4], now);
    assert_eq!(
        s.child_group(p.id, "q").unwrap().outcome,
        Some(NodeStatus::Succeeded)
    );
}

#[test]
fn fail_fast_fails_on_the_first_failure_and_cancels_the_rest() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..3), now).unwrap();
    await_all(&mut s, &p, "g", now);
    let c = s.poll("kids", 1, now).pop().unwrap();
    fail(&mut s, &c, now);
    let g = s.child_group(p.id, "g").unwrap();
    assert_eq!(g.outcome, Some(NodeStatus::Failed));
    assert_eq!((g.failed, g.cancelled), (1, 2));
    // The handler decides what a failed join means; here it reports it.
    let again = s.poll("parents", 1, now).pop().unwrap();
    let ack = await_all(&mut s, &again, "g", now);
    assert_eq!(ack.group.outcome, Some(NodeStatus::Failed));
}

#[test]
fn wait_all_lets_every_child_end_before_failing() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..3), now).unwrap();
    s.await_children(p.id, p.lease_token, "g", Join::All, OnFailure::WaitAll, now)
        .unwrap();
    let c = s.poll("kids", 3, now);
    fail(&mut s, &c[0], now);
    succeed(&mut s, &c[1], now);
    assert_eq!(state(&s, p.id), TaskState::Waiting, "one child still runs");
    succeed(&mut s, &c[2], now);
    let g = s.child_group(p.id, "g").unwrap();
    assert_eq!(g.outcome, Some(NodeStatus::Failed));
    assert_eq!((g.succeeded, g.failed, g.cancelled), (2, 1, 0));
}

#[test]
fn cancelling_a_parent_cancels_its_children() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..3), now).unwrap();
    let running = s.poll("kids", 1, now).pop().unwrap();
    await_all(&mut s, &p, "g", now);
    s.cancel(p.id, now).unwrap();
    assert_eq!(
        state(&s, p.id),
        TaskState::Cancelled,
        "a waiting parent ends at once"
    );
    let ids: Vec<TaskId> = (0..3).map(|i| child_id_of(p.id, "g", i)).collect();
    assert_eq!(state(&s, ids[1]), TaskState::Cancelled);
    assert_eq!(state(&s, ids[2]), TaskState::Cancelled);
    assert!(
        s.heartbeat(running.id, running.lease_token, now)
            .unwrap()
            .cancel_requested
    );
}

#[test]
fn abandoned_children_outlive_their_parent() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    s.spawn(
        p.id,
        SpawnRequest {
            lease_token: p.lease_token,
            group: "fire-and-forget".into(),
            start: 0,
            children: kids(0..2),
            on_parent_close: ParentClose::Abandon,
        },
        now,
    )
    .unwrap();
    // The parent finishes without waiting; a cancel-on-close group would stop here.
    succeed(&mut s, &p, now);
    let c = s.poll("kids", 2, now);
    assert_eq!(c.len(), 2, "they still run");
    succeed(&mut s, &c[0], now);
    succeed(&mut s, &c[1], now);
    let g = s.child_group(p.id, "fire-and-forget").unwrap();
    assert_eq!(
        g.succeeded, 2,
        "a finished parent still counts its children"
    );
}

#[test]
fn a_parent_that_ends_without_waiting_cancels_its_children_by_default() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..2), now).unwrap();
    fail(&mut s, &p, now);
    assert_eq!(state(&s, child_id_of(p.id, "g", 0)), TaskState::Cancelled);
    assert_eq!(state(&s, child_id_of(p.id, "g", 1)), TaskState::Cancelled);
}

#[test]
fn a_retried_parent_keeps_its_children() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    spawn(&mut s, &p, "g", 0, kids(0..2), now).unwrap();
    // The worker dies: the lease expires and the parent is retried, children untouched.
    let later = now + Duration::from_secs(2);
    s.tick(later);
    assert_eq!(state(&s, p.id), TaskState::Queued);
    assert_eq!(s.poll("kids", 10, later).len(), 2);
    let again = s.poll("parents", 1, later).pop().unwrap();
    assert_eq!(again.attempt, 2);
    assert_eq!(
        spawn(&mut s, &again, "g", 0, kids(0..2), later)
            .unwrap()
            .spawned,
        2
    );
}

#[test]
fn a_child_with_a_plan_counts_when_its_plan_ends() {
    let (mut s, now) = sched();
    let p = start_parent(&mut s, now);
    let child = SubmitRequest {
        plan: Some(Step::sequence([Step::block("a"), Step::block("b")])),
        ..kid(0)
    };
    let ack = spawn(&mut s, &p, "g", 0, vec![child], now).unwrap();
    await_all(&mut s, &p, "g", now);
    let view = s.get(ack.ids[0]).unwrap();
    assert!(view.blocks.is_some(), "the child is a multi-block task");
    assert_eq!(view.spawned_by.unwrap().parent, p.id);
    for _ in 0..2 {
        let b = s.poll("kids", 1, now).pop().unwrap();
        succeed(&mut s, &b, now);
    }
    assert_eq!(state(&s, ack.ids[0]), TaskState::Succeeded);
    assert_eq!(state(&s, p.id), TaskState::Queued);
}

#[test]
fn children_inherit_the_parent_trace() {
    let (mut s, now) = sched();
    let req = SubmitRequest {
        trace_context: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".into()),
        ..parent_req()
    };
    s.submit(req.clone(), now).unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    let c = s.poll("kids", 1, now).pop().unwrap();
    assert_eq!(c.trace_context, req.trace_context);
}

#[test]
fn a_waiting_parent_keeps_its_concurrency_key() {
    let (mut s, now) = sched();
    let keyed = |p: Value| SubmitRequest {
        concurrency_key: Some("acct".into()),
        payload: p,
        ..parent_req()
    };
    let first = s.submit(keyed(json!(1)), now).unwrap().0.id;
    let second = s.submit(keyed(json!(2)), now).unwrap().0.id;
    let p = s.poll("parents", 10, now).pop().unwrap();
    assert_eq!(p.id, first);
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    await_all(&mut s, &p, "g", now);
    assert!(
        s.poll("parents", 10, now).is_empty(),
        "the next task of the key waits for the whole parent"
    );
    let c = s.poll("kids", 1, now).pop().unwrap();
    succeed(&mut s, &c, now);
    let again = s.poll("parents", 10, now);
    assert_eq!(again.iter().map(|t| t.id).collect::<Vec<_>>(), vec![first]);
    succeed(&mut s, &again[0], now);
    assert_eq!(s.poll("parents", 10, now)[0].id, second);
}

/// The acceptance case, in memory: 10,000 children spawned in chunks of 1,000; the
/// orchestrator crashes mid-fan-out and the worker running the parent dies with it. After
/// the restart the parent runs again, repeats its spawns, creates only the missing
/// children, and completes when all of them succeeded.
#[test]
fn ten_thousand_children_survive_a_crash_mid_fan_out() {
    const N: u32 = 10_000;
    const CHUNK: u32 = 1_000;
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let p = start_parent(&mut s, now);
    db.apply(s.drain_changes());
    for start in (0..N / 2).step_by(CHUNK as usize) {
        spawn(&mut s, &p, "rows", start, kids(start..start + CHUNK), now).unwrap();
        db.apply(s.drain_changes()); // each chunk is its own store batch
    }
    // A chunk handed to the store but lost with the crash: it never committed.
    spawn(&mut s, &p, "rows", N / 2, kids(N / 2..N / 2 + CHUNK), now).unwrap();
    drop(s);

    let mut s = db.restore(now);
    assert_eq!(s.child_group(p.id, "rows").unwrap().spawned, N / 2);
    // The parent's worker died: its lease expires and it runs again.
    let later = now + Duration::from_secs(2);
    s.tick(later);
    let again = s.poll("parents", 1, later).pop().unwrap();
    for start in (0..N).step_by(CHUNK as usize) {
        let ack = spawn(
            &mut s,
            &again,
            "rows",
            start,
            kids(start..start + CHUNK),
            later,
        )
        .unwrap();
        assert_eq!(ack.ids.len(), CHUNK as usize);
        db.apply(s.drain_changes());
    }
    assert_eq!(s.child_group(p.id, "rows").unwrap().spawned, N);
    assert_eq!(await_all(&mut s, &again, "rows", later).group.outcome, None);
    db.apply(s.drain_changes());

    // Children run, with another crash half-way through.
    let mut seen = std::collections::HashSet::new();
    let mut run = |s: &mut Scheduler, db: &mut Fake, max: usize| {
        let mut done = 0;
        while done < max {
            let batch = s.poll("kids", 500, later);
            if batch.is_empty() {
                break;
            }
            for c in &batch {
                assert!(
                    seen.insert(c.payload.clone()),
                    "child {} ran twice",
                    c.payload
                );
                succeed(s, c, later);
                done += 1;
            }
            db.apply(s.drain_changes());
        }
    };
    run(&mut s, &mut db, (N / 2) as usize);
    let mut s = db.restore(later);
    assert_eq!(
        state(&s, p.id),
        TaskState::Waiting,
        "still waiting after the restart"
    );
    run(&mut s, &mut db, usize::MAX);
    assert_eq!(seen.len(), N as usize, "every child ran once");
    let g = s.child_group(p.id, "rows").unwrap();
    assert_eq!((g.spawned, g.succeeded), (N, N));
    assert_eq!(g.outcome, Some(NodeStatus::Succeeded));
    assert_eq!(state(&s, p.id), TaskState::Queued, "the join is met");
    let last = s.poll("parents", 1, later).pop().unwrap();
    assert_eq!(
        await_all(&mut s, &last, "rows", later).group.outcome,
        Some(NodeStatus::Succeeded)
    );
}

#[test]
fn paged_children_of_a_cancelled_parent_are_cancelled_when_loaded() {
    let (mut s, now) = sched();
    s.enable_paging(2);
    let mut db = Fake::default();
    let p = start_parent(&mut s, now);
    let ack = spawn(&mut s, &p, "g", 0, kids(0..6), now).unwrap();
    db.apply(s.drain_changes());
    assert!(
        !db.paged.is_empty(),
        "children beyond the window wait in the store"
    );
    await_all(&mut s, &p, "g", now);
    s.cancel(p.id, now).unwrap();
    db.apply(s.drain_changes());
    // Load the rest as the queue would.
    for _ in 0..10 {
        for req in s.page_requests(now + Duration::from_secs(10)) {
            let items = db.page(&req);
            s.page_in(&req, items, now + Duration::from_secs(10));
        }
        db.apply(s.drain_changes());
    }
    assert!(s.poll("kids", 10, now).is_empty(), "none of them runs");
    for id in ack.ids {
        assert_eq!(state(&s, id), TaskState::Cancelled);
    }
    assert_eq!(s.child_group(p.id, "g").unwrap().cancelled, 6);
}

/// Loads every child waiting in the store, as the queue would over time.
fn load_all(s: &mut Scheduler, db: &mut Fake, now: Instant) {
    for _ in 0..10 {
        for req in s.page_requests(now) {
            let items = db.page(&req);
            s.page_in(&req, items, now);
        }
        db.apply(s.drain_changes());
    }
}

#[test]
fn paged_children_of_a_removed_parent_follow_its_close_policy() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(1));
    let now = Instant::now();
    s.enable_paging(1);
    let mut db = Fake::default();
    let p = start_parent(&mut s, now);
    let cancel = spawn(&mut s, &p, "cancel", 0, kids(0..3), now).unwrap();
    let keep = s
        .spawn(
            p.id,
            SpawnRequest {
                lease_token: p.lease_token,
                group: "keep".into(),
                start: 0,
                children: kids(10..13),
                on_parent_close: ParentClose::Abandon,
            },
            now,
        )
        .unwrap();
    db.apply(s.drain_changes());
    // Hold the window, so that the rest stays in the store until the parent is gone.
    let first = s.poll("kids", 1, now).pop().unwrap();
    succeed(&mut s, &p, now);
    let later = now + Duration::from_secs(5);
    s.tick(later); // past the retention: the parent is removed
    db.apply(s.drain_changes());
    assert!(s.get(p.id).is_none());
    succeed(&mut s, &first, later);
    // Run whatever comes up, loading from the store as the window frees.
    let mut ran = Vec::new();
    let mut at = later;
    for _ in 0..20 {
        at += Duration::from_secs(10);
        load_all(&mut s, &mut db, at);
        for t in s.poll("kids", 10, at) {
            ran.push(t.payload.clone());
            succeed(&mut s, &t, at);
        }
    }
    assert_eq!(
        ran,
        vec![json!(10), json!(11), json!(12)],
        "only the abandoned ones run"
    );
    for id in &cancel.ids[1..] {
        assert_eq!(state(&s, *id), TaskState::Cancelled);
    }
    assert_eq!(keep.ids.len(), 3);
}

#[test]
fn max_duration_keeps_counting_while_a_parent_waits() {
    let (mut s, now) = sched();
    s.submit(
        SubmitRequest {
            max_duration_ms: Some(5_000),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    spawn(&mut s, &p, "g", 0, kids(0..2), now).unwrap();
    await_all(&mut s, &p, "g", now);
    s.tick(now + Duration::from_secs(4));
    assert_eq!(state(&s, p.id), TaskState::Waiting);
    s.tick(now + Duration::from_secs(6));
    let view = s.get(p.id).unwrap();
    assert_eq!(view.state, TaskState::Failed, "out of time while it waits");
    assert!(view.error.unwrap().contains("max_duration_ms"));
    assert_eq!(state(&s, child_id_of(p.id, "g", 0)), TaskState::Cancelled);

    // Restored while waiting, the limit still holds.
    let (mut s, now) = sched();
    let mut db = Fake::default();
    s.submit(
        SubmitRequest {
            max_duration_ms: Some(5_000),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    await_all(&mut s, &p, "g", now);
    db.apply(s.drain_changes());
    let mut s = db.restore(now);
    s.tick(now + Duration::from_secs(6));
    assert_eq!(state(&s, p.id), TaskState::Failed);

    // Awaiting after the limit fails at once.
    let (mut s, now) = sched();
    s.submit(
        SubmitRequest {
            max_duration_ms: Some(5_000),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    let late = now + Duration::from_secs(6);
    await_all(&mut s, &p, "g", late);
    assert_eq!(state(&s, p.id), TaskState::Failed);
}

#[test]
fn a_child_cannot_take_the_key_its_waiting_parent_holds() {
    let (mut s, now) = sched();
    s.submit(
        SubmitRequest {
            concurrency_key: Some("acct".into()),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    let same = SubmitRequest {
        queue: "parents".into(),
        concurrency_key: Some("acct".into()),
        ..kid(0)
    };
    let err = spawn(&mut s, &p, "g", 0, vec![same], now).unwrap_err();
    assert!(matches!(err, Error::Invalid(m) if m.contains("concurrency key")));
    // The same key on another queue is another key.
    let other_queue = SubmitRequest {
        concurrency_key: Some("acct".into()),
        ..kid(0)
    };
    spawn(&mut s, &p, "g", 0, vec![other_queue], now).unwrap();

    // A block holds its task's key too.
    let (mut s, now) = sched();
    s.submit(
        SubmitRequest {
            concurrency_key: Some("acct".into()),
            plan: Some(Step::block("fan")),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let b = s.poll("parents", 1, now).pop().unwrap();
    let child_graph = SubmitRequest {
        queue: "parents".into(),
        concurrency_key: Some("acct".into()),
        plan: Some(Step::block("x")),
        ..kid(0)
    };
    assert!(spawn(&mut s, &b, "g", 0, vec![child_graph], now).is_err());
}

#[test]
fn children_waiting_in_the_store_are_handed_over_to_cancel() {
    let (mut s, now) = sched();
    s.enable_paging(2);
    let mut db = Fake::default();
    let p = start_parent(&mut s, now);
    let ack = spawn(&mut s, &p, "g", 0, kids(0..6), now).unwrap();
    db.apply(s.drain_changes());
    let in_store: Vec<TaskId> = ack
        .ids
        .iter()
        .copied()
        .filter(|id| db.paged.contains(id))
        .collect();
    assert_eq!(in_store.len(), 4);
    s.await_children(
        p.id,
        p.lease_token,
        "g",
        Join::Any,
        OnFailure::FailFast,
        now,
    )
    .unwrap();
    let c = s.poll("kids", 1, now).pop().unwrap();
    succeed(&mut s, &c, now);
    db.apply(s.drain_changes());
    // What the server does: claim each from the store and load it, which cancels it.
    let handed = s.take_store_cancels(100);
    assert_eq!(handed, in_store);
    for id in handed {
        assert!(db.paged.remove(&id));
        s.page_in_one(db.tasks_by_id(id), now);
    }
    let g = s.child_group(p.id, "g").unwrap();
    assert_eq!((g.succeeded, g.cancelled), (1, 5), "all ended at once");
    assert_eq!(
        s.queue_stats()
            .iter()
            .find(|q| q.name == "kids")
            .unwrap()
            .paged,
        0
    );
}

#[test]
fn abandoned_children_of_a_decided_group_do_not_run() {
    let (mut s, now) = sched();
    s.enable_paging(1);
    let mut db = Fake::default();
    let p = start_parent(&mut s, now);
    let ack = s
        .spawn(
            p.id,
            SpawnRequest {
                lease_token: p.lease_token,
                group: "race".into(),
                start: 0,
                children: kids(0..4),
                on_parent_close: ParentClose::Abandon,
            },
            now,
        )
        .unwrap();
    db.apply(s.drain_changes());
    s.await_children(
        p.id,
        p.lease_token,
        "race",
        Join::Any,
        OnFailure::FailFast,
        now,
    )
    .unwrap();
    let c = s.poll("kids", 1, now).pop().unwrap();
    succeed(&mut s, &c, now);
    let again = s.poll("parents", 1, now).pop().unwrap();
    succeed(&mut s, &again, now); // the parent ends; the group is abandon
    db.apply(s.drain_changes());
    s.take_store_cancels(100); // the server is too slow: paging loads them first
    load_all(&mut s, &mut db, now + Duration::from_secs(10));
    assert!(
        s.poll("kids", 10, now).is_empty(),
        "the join already discarded them"
    );
    for id in &ack.ids[1..] {
        assert_eq!(state(&s, *id), TaskState::Cancelled);
    }
}

#[test]
fn a_parent_queued_again_after_its_wait_is_not_expired_by_its_start_deadline() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    s.submit(
        SubmitRequest {
            start_deadline_ms: Some(1_000),
            ..parent_req()
        },
        now,
    )
    .unwrap();
    let p = s.poll("parents", 1, now).pop().unwrap();
    spawn(&mut s, &p, "g", 0, kids(0..1), now).unwrap();
    await_all(&mut s, &p, "g", now);
    db.apply(s.drain_changes());
    let later = now + Duration::from_secs(60);
    let mut s = db.restore(later);
    let c = s.poll("kids", 1, later).pop().unwrap();
    succeed(&mut s, &c, later);
    s.tick(later);
    let again = s.poll("parents", 1, later).pop();
    assert!(again.is_some(), "it started long ago: no late start");
    assert_eq!(state(&s, p.id), TaskState::Running);
}
