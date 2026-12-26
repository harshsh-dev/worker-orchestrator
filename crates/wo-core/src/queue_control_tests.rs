//! Pausing, draining and resuming queues.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::tests::persistence::Fake;
use crate::{
    Change, Error, Event, Outcome, QueueAction, QueueConfig, Scheduler, Step, SubmitRequest,
    TaskState,
};

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 10,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn req(queue: &str) -> SubmitRequest {
    SubmitRequest {
        queue: queue.into(),
        payload: json!(1),
        ..SubmitRequest::default()
    }
}

fn act(s: &mut Scheduler, action: QueueAction, reject: bool, now: Instant) -> QueueConfig {
    s.control_queue(
        "q",
        action,
        reject,
        "ops@example",
        Some("incident 7".into()),
        now,
    )
    .unwrap()
}

fn ok() -> Outcome {
    Outcome::Success {
        result: json!(null),
    }
}

#[test]
fn a_paused_queue_hands_out_nothing_and_running_tasks_finish() {
    let (mut s, now) = sched();
    for _ in 0..3 {
        s.submit(req("q"), now).unwrap();
    }
    s.submit(req("other"), now).unwrap();
    let running = s.poll("q", 1, now).pop().unwrap();

    let config = act(&mut s, QueueAction::Pause, false, now);
    assert!(config.paused && !config.reject_submits);
    assert!(s.is_paused("q") && !s.is_paused("other") && !s.is_paused("none"));
    assert!(s.poll("q", 10, now).is_empty(), "no new lease");
    assert_eq!(s.poll("other", 10, now).len(), 1, "other queues go on");
    // Submits are still accepted while paused.
    s.submit(req("q"), now).unwrap();

    // The running task is told, keeps its lease and finishes.
    let ack = s.heartbeat(running.id, running.lease_token, now).unwrap();
    assert!(ack.queue_paused);
    s.complete(running.id, running.lease_token, ok(), now)
        .unwrap();
    assert_eq!(s.get(running.id).unwrap().state, TaskState::Succeeded);
    let stats = s.queue_stats();
    let q = stats.iter().find(|q| q.name == "q").unwrap();
    assert!(q.paused);
    assert_eq!(q.ready, 3);

    act(&mut s, QueueAction::Resume, false, now);
    assert_eq!(s.poll("q", 10, now).len(), 3);
    let t = s.poll("q", 1, now);
    assert!(t.is_empty());
}

#[test]
fn a_heartbeat_on_an_open_queue_says_so() {
    let (mut s, now) = sched();
    s.submit(req("q"), now).unwrap();
    let t = s.poll("q", 1, now).pop().unwrap();
    assert!(!s.heartbeat(t.id, t.lease_token, now).unwrap().queue_paused);
}

#[test]
fn a_paused_queue_holds_back_blocks_and_retries() {
    let (mut s, now) = sched();
    let plan = Step::sequence([Step::block("a"), Step::block("b")]);
    let g = s
        .submit(
            SubmitRequest {
                plan: Some(plan),
                ..req("q")
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let a = s.poll("q", 1, now).pop().unwrap();
    act(&mut s, QueueAction::Pause, false, now);
    s.complete(a.id, a.lease_token, ok(), now).unwrap();
    assert!(s.poll("q", 10, now).is_empty(), "block b waits");

    act(&mut s, QueueAction::Resume, false, now);
    let b = s.poll("q", 10, now).pop().unwrap();
    assert_eq!(b.block.as_deref(), Some("b"));
    s.complete(b.id, b.lease_token, ok(), now).unwrap();
    assert_eq!(s.get(g).unwrap().state, TaskState::Succeeded);

    // A retry that comes due while paused waits too.
    let t = s.submit(req("q"), now).unwrap().0.id;
    let l = s.poll("q", 10, now).pop().unwrap();
    assert_eq!(l.id, t);
    act(&mut s, QueueAction::Pause, false, now);
    s.complete(
        l.id,
        l.lease_token,
        Outcome::Failure {
            error: "flaky".into(),
            retryable: true,
        },
        now,
    )
    .unwrap();
    let later = now + Duration::from_secs(5);
    s.tick(later);
    assert!(s.poll("q", 10, later).is_empty());
    act(&mut s, QueueAction::Resume, false, later);
    let again = s.poll("q", 10, later).pop().unwrap();
    assert_eq!((again.id, again.attempt), (t, 2));
}

#[test]
fn a_drained_queue_refuses_new_tasks_but_runs_the_queued_ones() {
    let (mut s, now) = sched();
    let keyed = SubmitRequest {
        idempotency_key: Some("k".into()),
        ..req("q")
    };
    let known = s.submit(keyed.clone(), now).unwrap().0.id;
    let graph = SubmitRequest {
        idempotency_key: Some("g".into()),
        plan: Some(Step::block("x")),
        ..req("q")
    };
    let known_graph = s.submit(graph.clone(), now).unwrap().0.id;

    let config = act(&mut s, QueueAction::Drain, false, now);
    assert!(config.reject_submits && !config.paused);
    assert_eq!(
        s.submit(req("q"), now).unwrap_err(),
        Error::QueueClosed("q".into())
    );
    let plan = SubmitRequest {
        plan: Some(Step::block("x")),
        ..req("q")
    };
    assert!(matches!(s.submit(plan, now), Err(Error::QueueClosed(_))));
    // Known keys still return their task, so retries of earlier submits succeed.
    let (again, created) = s.submit(keyed, now).unwrap();
    assert_eq!((again.id, created), (known, false));
    assert_eq!(s.submit(graph, now).unwrap().0.id, known_graph);
    s.submit(req("other"), now).unwrap();

    // Queued work still runs, until the queue is empty.
    assert_eq!(s.poll("q", 10, now).len(), 2);

    act(&mut s, QueueAction::Resume, false, now);
    s.submit(req("q"), now).unwrap();
}

#[test]
fn pause_can_refuse_submits_and_resume_clears_both() {
    let (mut s, now) = sched();
    let c = act(&mut s, QueueAction::Pause, true, now);
    assert!(c.paused && c.reject_submits);
    assert!(s.submit(req("q"), now).is_err());
    // A second pause without the flag does not reopen submits.
    let c = act(&mut s, QueueAction::Pause, false, now);
    assert!(c.paused && c.reject_submits);
    let c = act(&mut s, QueueAction::Resume, false, now);
    assert!(!c.paused && !c.reject_submits);
}

#[test]
fn a_config_change_does_not_undo_a_pause() {
    let (mut s, now) = sched();
    act(&mut s, QueueAction::Pause, true, now);
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 5,
            paused: false,
            reject_submits: false,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let c = s.queue_config("q").unwrap();
    assert_eq!((c.max_running, c.paused, c.reject_submits), (5, true, true));
    // Nor can a config pause a queue.
    s.configure_queue(
        "fresh",
        QueueConfig {
            paused: true,
            reject_submits: true,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let c = s.queue_config("fresh").unwrap();
    assert!(!c.paused && !c.reject_submits);
}

#[test]
fn a_queue_not_seen_yet_can_be_paused_and_names_are_checked() {
    let (mut s, now) = sched();
    s.control_queue("later", QueueAction::Pause, false, "ops", None, now)
        .unwrap();
    s.submit(req("later"), now).unwrap();
    assert!(s.poll("later", 10, now).is_empty());
    assert!(matches!(
        s.control_queue("", QueueAction::Pause, false, "ops", None, now),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn every_action_is_audited_and_survives_a_restart() {
    let (mut s, now) = sched();
    s.drain_changes();
    s.drain_events();
    act(&mut s, QueueAction::Pause, false, now);
    act(&mut s, QueueAction::Drain, false, now);
    let events = s.drain_events();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::QueueControlled {
            action: QueueAction::Drain,
            paused: true,
            reject_submits: true,
            ..
        }
    )));
    let changes = s.drain_changes();
    let audit: Vec<_> = changes
        .iter()
        .filter_map(|c| match c {
            Change::Audit(a) => Some(a.as_ref().clone()),
            _ => None,
        })
        .collect();
    assert_eq!(audit.len(), 2);
    assert_eq!(audit[0].action, QueueAction::Pause);
    assert_eq!(audit[0].actor, "ops@example");
    assert_eq!(audit[0].reason.as_deref(), Some("incident 7"));
    assert_eq!((audit[0].paused, audit[0].reject_submits), (true, false));
    assert_eq!((audit[1].paused, audit[1].reject_submits), (true, true));
    assert_eq!(QueueAction::Drain.as_str(), "drain");
    assert_eq!(QueueAction::Pause.as_str(), "pause");
    assert_eq!(QueueAction::Resume.as_str(), "resume");

    let mut db = Fake::default();
    db.apply(changes);
    assert_eq!(db.audit.len(), 2);
    let mut s = db.restore(now);
    assert!(s.is_paused("q"), "restored paused");
    assert!(s.submit(req("q"), now).is_err(), "and closed");
}
