//! Dead letters: a task that fails for good leaves a record to look at and replay.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::{Change, DeadLetter, Outcome, QueueConfig, Scheduler, Step, SubmitRequest, TaskState};

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 10,
            lease_ms: 1_000,
            retry_backoff_ms: 10,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn dead(s: &mut Scheduler) -> Vec<DeadLetter> {
    s.drain_changes()
        .into_iter()
        .filter_map(|c| match c {
            Change::DeadLetter(d) => Some(*d),
            _ => None,
        })
        .collect()
}

fn fail(s: &mut Scheduler, now: Instant, retryable: bool) {
    let t = s.poll("q", 1, now).pop().unwrap();
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable,
        },
        now,
    )
    .unwrap();
}

#[test]
fn a_refused_task_leaves_its_request() {
    let (mut s, now) = sched();
    let req = SubmitRequest {
        queue: "q".into(),
        payload: json!({"order": 7}),
        concurrency_key: Some("c".into()),
        idempotency_key: Some("k".into()),
        idempotency_ttl_ms: Some(5_000),
        priority: 3,
        max_attempts: Some(4),
        timeout_ms: Some(900),
        max_duration_ms: Some(9_000),
        trace_context: Some("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into()),
        ..SubmitRequest::default()
    };
    let id = s.submit(req.clone(), now).unwrap().0.id;
    assert!(dead(&mut s).is_empty());
    fail(&mut s, now, false);
    let letters = dead(&mut s);
    assert_eq!(letters.len(), 1);
    let d = &letters[0];
    assert_eq!((d.id, d.queue.as_str(), d.graph), (id, "q", false));
    assert_eq!(d.error.as_deref(), Some("boom"));
    assert_eq!(d.attempts, 1);
    assert_eq!(d.request, req, "everything needed to submit it again");
    // Wall clock at submit, scheduler clock at the failure: close together here.
    assert!(d.failed_at_ms.abs_diff(d.created_at_ms) < 1_000);
}

#[test]
fn retries_leave_one_letter_at_the_end() {
    let (mut s, mut now) = sched();
    s.submit(
        SubmitRequest {
            queue: "q".into(),
            max_attempts: Some(3),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    for attempt in 1..=3 {
        fail(&mut s, now, true);
        let letters = dead(&mut s);
        assert_eq!(
            letters.len(),
            usize::from(attempt == 3),
            "attempt {attempt}"
        );
        if attempt == 3 {
            assert_eq!(letters[0].attempts, 3);
            assert_eq!(letters[0].request.max_attempts, Some(3));
        }
        now += Duration::from_millis(50);
        s.tick(now);
    }
}

#[test]
fn a_lost_lease_or_a_timeout_on_the_last_attempt_leaves_a_letter() {
    let (mut s, now) = sched();
    let once = |timeout_ms| SubmitRequest {
        queue: "q".into(),
        max_attempts: Some(1),
        timeout_ms,
        ..SubmitRequest::default()
    };
    s.submit(once(None), now).unwrap();
    s.poll("q", 1, now);
    s.tick(now + Duration::from_millis(1_500)); // the lease ran out
    let letters = dead(&mut s);
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].error.as_deref(), Some("lease expired"));

    let later = now + Duration::from_secs(2);
    s.submit(once(Some(100)), later).unwrap();
    let t = s.poll("q", 1, later).pop().unwrap();
    s.heartbeat(t.id, t.lease_token, later + Duration::from_millis(50))
        .unwrap();
    s.tick(later + Duration::from_millis(200));
    let letters = dead(&mut s);
    assert_eq!(letters.len(), 1);
    assert!(letters[0].error.as_deref().unwrap().contains("timeout_ms"));
    assert_eq!(letters[0].request.timeout_ms, Some(100));
}

#[test]
fn a_failed_multi_block_task_leaves_one_letter_with_its_plan() {
    let (mut s, now) = sched();
    let plan = Step::sequence([Step::block("a"), Step::block("b")]);
    let req = SubmitRequest {
        queue: "q".into(),
        payload: json!("input"),
        plan: Some(plan.clone()),
        on_failure: Some(Step::block("undo")),
        idempotency_key: Some("g".into()),
        max_attempts: Some(1),
        ..SubmitRequest::default()
    };
    let id = s.submit(req, now).unwrap().0.id;
    fail(&mut s, now, false); // block a
    // The undo step runs before the task ends.
    assert!(dead(&mut s).is_empty(), "no letter for a block");
    let undo = s.poll("q", 1, now).pop().unwrap();
    assert_eq!(undo.block.as_deref(), Some("undo"));
    s.complete(
        undo.id,
        undo.lease_token,
        Outcome::Success {
            result: json!(null),
        },
        now,
    )
    .unwrap();
    assert_eq!(s.get(id).unwrap().state, TaskState::Failed);
    let letters = dead(&mut s);
    assert_eq!(letters.len(), 1);
    let d = &letters[0];
    assert!(d.graph);
    assert_eq!(d.id, id);
    assert_eq!(d.request.plan, Some(plan));
    assert_eq!(d.request.on_failure, Some(Step::block("undo")));
    assert_eq!(d.request.payload, json!("input"));
    assert_eq!(d.request.idempotency_key.as_deref(), Some("g"));
    assert!(d.error.is_some());
}

#[test]
fn success_cancel_and_expiry_leave_none() {
    let (mut s, now) = sched();
    let plain = SubmitRequest {
        queue: "q".into(),
        ..SubmitRequest::default()
    };
    let a = s.submit(plain.clone(), now).unwrap().0.id;
    let t = s.poll("q", 1, now).pop().unwrap();
    assert_eq!(t.id, a);
    s.complete(a, t.lease_token, Outcome::Success { result: json!(1) }, now)
        .unwrap();
    let b = s.submit(plain.clone(), now).unwrap().0.id;
    s.cancel(b, now).unwrap();
    s.submit(
        SubmitRequest {
            start_deadline_ms: Some(10),
            ..plain
        },
        now,
    )
    .unwrap();
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 0,
            ..QueueConfig::default()
        },
    )
    .ok();
    s.tick(now + Duration::from_secs(1));
    assert!(dead(&mut s).is_empty());
}

#[test]
fn a_letter_submits_again() {
    let (mut s, now) = sched();
    s.submit(
        SubmitRequest {
            queue: "q".into(),
            payload: json!(1),
            plan: Some(Step::block("a")),
            idempotency_key: Some("k".into()),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    fail(&mut s, now, false);
    let d = dead(&mut s).pop().unwrap();
    let mut again = d.request.clone();
    again.idempotency_key = Some("k:replay:1".into());
    let (view, created) = s.submit(again, now).unwrap();
    assert!(created);
    assert_ne!(view.id, d.id);
    assert_eq!(
        s.poll("q", 1, now).pop().unwrap().block.as_deref(),
        Some("a")
    );
}
