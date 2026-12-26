//! Retry policies: each task or block says how its failed attempts are retried.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::tests::persistence::Fake;
use crate::{
    BlockSpec, Change, EffectiveRetry, Error, LeasedTask, Outcome, QueueConfig, RetryPolicy,
    Scheduler, Step, SubmitRequest, TaskState,
};

const MS: Duration = Duration::from_millis(1);

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 10,
            lease_ms: 60_000,
            max_attempts: 3,
            retry_backoff_ms: 100,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn with(retry: RetryPolicy) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({}),
        retry: Some(retry),
        ..SubmitRequest::default()
    }
}

fn block(name: &str, retry: Option<RetryPolicy>) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        retry: retry.map(Box::new),
        ..BlockSpec::default()
    })
}

fn plan(plan: Step, retry: Option<RetryPolicy>) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({}),
        plan: Some(plan),
        retry,
        ..SubmitRequest::default()
    }
}

fn lease(s: &mut Scheduler, at: Instant) -> LeasedTask {
    s.tick(at);
    s.poll("q", 1, at).pop().expect("a task to lease")
}

fn fail(s: &mut Scheduler, t: &LeasedTask, error: &str, at: Instant) -> TaskState {
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Failure {
            error: error.into(),
            retryable: true,
        },
        at,
    )
    .unwrap()
    .state
}

/// The task waits exactly `wait` after failing at `at`, then is leased again.
fn retried_after(s: &mut Scheduler, at: Instant, wait: u64) -> LeasedTask {
    let due = at + Duration::from_millis(wait);
    s.tick(due - MS);
    assert!(
        s.poll("q", 1, due - MS).is_empty(),
        "retried before {wait} ms"
    );
    lease(s, due)
}

#[test]
fn the_wait_grows_by_the_multiplier_up_to_the_longest() {
    let (mut s, now) = sched();
    let policy = RetryPolicy {
        initial_ms: Some(200),
        multiplier: Some(3.0),
        max_ms: Some(1_000),
        max_attempts: Some(5),
        ..RetryPolicy::default()
    };
    let id = s.submit(with(policy), now).unwrap().0.id;
    let mut at = now;
    let mut t = lease(&mut s, at);
    for wait in [200, 600, 1_000, 1_000] {
        assert_eq!(fail(&mut s, &t, "boom", at), TaskState::RetryWait);
        t = retried_after(&mut s, at, wait);
        at += Duration::from_millis(wait);
    }
    assert_eq!(t.attempt, 5);
    assert_eq!(fail(&mut s, &t, "boom", at), TaskState::Failed);
    assert_eq!(s.get(id).unwrap().attempt, 5);
}

#[test]
fn without_a_policy_the_queue_backoff_doubles_as_before() {
    let (mut s, now) = sched();
    let id = s
        .submit(
            SubmitRequest {
                queue: "q".into(),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let t = lease(&mut s, now);
    fail(&mut s, &t, "boom", now);
    let t = retried_after(&mut s, now, 100);
    let at = now + Duration::from_millis(100);
    fail(&mut s, &t, "boom", at);
    retried_after(&mut s, at, 200);
    assert_eq!(
        s.get(id).unwrap().retry,
        Some(EffectiveRetry {
            initial_ms: 100,
            multiplier: 2.0,
            max_ms: 60_000,
            max_attempts: 3,
            non_retryable_errors: vec![],
        })
    );
}

#[test]
fn a_non_retryable_error_fails_at_once() {
    let (mut s, now) = sched();
    let policy = RetryPolicy {
        non_retryable_errors: Some(vec!["ValidationError".into(), "Gone".into()]),
        ..RetryPolicy::default()
    };
    let doomed = s.submit(with(policy.clone()), now).unwrap().0.id;
    let t = lease(&mut s, now);
    assert_eq!(
        fail(&mut s, &t, "ValidationError: amount < 0", now),
        TaskState::Failed
    );
    let view = s.get(doomed).unwrap();
    assert_eq!(
        (view.attempt, view.error.as_deref()),
        (1, Some("ValidationError: amount < 0"))
    );

    // Other errors are retried; the match is on the start of the error only.
    s.submit(with(policy), now).unwrap();
    let t = lease(&mut s, now);
    assert_eq!(
        fail(&mut s, &t, "Timeout (not a ValidationError)", now),
        TaskState::RetryWait
    );
}

#[test]
fn a_block_policy_overrides_its_task_field_by_field() {
    let (mut s, now) = sched();
    let task_policy = RetryPolicy {
        initial_ms: Some(50),
        multiplier: Some(1.0),
        max_attempts: Some(2),
        non_retryable_errors: Some(vec!["Fatal".into()]),
        ..RetryPolicy::default()
    };
    let block_policy = RetryPolicy {
        initial_ms: Some(400),
        max_attempts: Some(4),
        ..RetryPolicy::default()
    };
    let p = Step::Sequence(vec![block("a", Some(block_policy)), block("b", None)]);
    s.submit(plan(p, Some(task_policy)), now).unwrap();

    let a = lease(&mut s, now);
    assert_eq!(
        s.get(a.id).unwrap().retry,
        Some(EffectiveRetry {
            initial_ms: 400,
            multiplier: 1.0,
            max_ms: 60_000,
            max_attempts: 4,
            non_retryable_errors: vec!["Fatal".into()],
        })
    );
    fail(&mut s, &a, "boom", now);
    let a = retried_after(&mut s, now, 400);
    let at = now + Duration::from_millis(400);
    fail(&mut s, &a, "boom", at);
    let a = retried_after(&mut s, at, 400);
    s.complete(
        a.id,
        a.lease_token,
        Outcome::Success { result: json!(1) },
        at,
    )
    .unwrap();

    // b takes the task's policy: two attempts, 50 ms apart, and "Fatal" is final.
    let b = lease(&mut s, at);
    let view = s.get(b.id).unwrap();
    assert_eq!((view.max_attempts, view.retry.unwrap().initial_ms), (2, 50));
    assert_eq!(fail(&mut s, &b, "Fatal: no", at), TaskState::Failed);
}

#[test]
fn task_details_show_the_policy_and_the_next_retry() {
    let (mut s, now) = sched();
    let id = s
        .submit(
            with(RetryPolicy {
                initial_ms: Some(250),
                ..RetryPolicy::default()
            }),
            now,
        )
        .unwrap()
        .0
        .id;
    assert_eq!(s.get(id).unwrap().next_retry_at_ms, None);
    let t = lease(&mut s, now);
    fail(&mut s, &t, "boom", now);
    let first = s.get(id).unwrap().next_retry_at_ms.unwrap();
    let t = retried_after(&mut s, now, 250);
    assert_eq!(s.get(id).unwrap().next_retry_at_ms, None, "running again");
    let at = now + Duration::from_millis(250);
    fail(&mut s, &t, "boom", at);
    let second = s.get(id).unwrap().next_retry_at_ms.unwrap();
    // 250 ms later it failed again, and waits twice as long.
    assert_eq!(second - first, 250 + 500 - 250);

    // A multi-block task shows the defaults of its blocks.
    let g = s
        .submit(
            plan(
                block("a", None),
                Some(RetryPolicy {
                    multiplier: Some(1.5),
                    ..RetryPolicy::default()
                }),
            ),
            now,
        )
        .unwrap()
        .0
        .id;
    let retry = s.get(g).unwrap().retry.unwrap();
    assert_eq!(
        (retry.initial_ms, retry.multiplier, retry.max_attempts),
        (100, 1.5, 3)
    );
}

#[test]
fn a_long_first_wait_raises_the_default_longest() {
    let (mut s, now) = sched();
    let id = s
        .submit(
            with(RetryPolicy {
                initial_ms: Some(120_000),
                ..RetryPolicy::default()
            }),
            now,
        )
        .unwrap()
        .0
        .id;
    assert_eq!(s.get(id).unwrap().retry.unwrap().max_ms, 120_000);
}

#[test]
fn policies_survive_a_restart() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let single = s
        .submit(
            with(RetryPolicy {
                initial_ms: Some(300),
                multiplier: Some(1.0),
                non_retryable_errors: Some(vec!["Bad".into()]),
                ..RetryPolicy::default()
            }),
            now,
        )
        .unwrap()
        .0
        .id;
    let p = Step::Sequence(vec![
        block("a", None),
        block(
            "b",
            Some(RetryPolicy {
                initial_ms: Some(700),
                ..RetryPolicy::default()
            }),
        ),
    ]);
    let graph = s
        .submit(
            plan(
                p,
                Some(RetryPolicy {
                    non_retryable_errors: Some(vec!["Nope".into()]),
                    ..RetryPolicy::default()
                }),
            ),
            now,
        )
        .unwrap()
        .0
        .id;
    let t = lease(&mut s, now);
    assert_eq!(t.id, single);
    fail(&mut s, &t, "boom", now);
    db.apply(s.drain_changes());
    let before = s.get(single).unwrap();
    drop(s); // crash

    let mut r = db.restore(now);
    assert_eq!(r.get(single).unwrap().retry, before.retry);
    assert_eq!(
        r.get(single).unwrap().next_retry_at_ms,
        before.next_retry_at_ms
    );

    // The single task keeps its 300 ms wait (restored times are whole milliseconds) and its
    // non-retryable errors.
    let a = lease(&mut r, now);
    assert_ne!(a.id, single, "waits for its retry");
    let due = now + Duration::from_millis(300);
    r.tick(due - 2 * MS);
    assert!(r.poll("q", 1, due - 2 * MS).is_empty(), "retried early");
    let again = lease(&mut r, due + MS);
    assert_eq!(again.id, single);
    let at = due + MS;
    assert_eq!(fail(&mut r, &again, "Bad input", at), TaskState::Failed);
    r.complete(
        a.id,
        a.lease_token,
        Outcome::Success { result: json!(1) },
        at,
    )
    .unwrap();

    // Block b, created after the restart, merges its own policy with the task's.
    let b = lease(&mut r, at);
    let retry = r.get(b.id).unwrap().retry.unwrap();
    assert_eq!(retry.initial_ms, 700);
    assert_eq!(retry.non_retryable_errors, vec!["Nope".to_string()]);
    db.apply(r.drain_changes());
    let r = db.restore(at);
    let b = r.get(b.id).unwrap();
    assert_eq!(b.retry.unwrap().initial_ms, 700);
    assert_eq!(
        r.get(graph)
            .unwrap()
            .retry
            .unwrap()
            .non_retryable_errors
            .len(),
        1
    );
}

#[test]
fn a_stored_task_shows_its_policy() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let id = s
        .submit(
            with(RetryPolicy {
                initial_ms: Some(42),
                ..RetryPolicy::default()
            }),
            now,
        )
        .unwrap()
        .0
        .id;
    db.apply(s.drain_changes());
    let view = s.view_of(&db.tasks_by_id(id), now).unwrap();
    assert_eq!(view.retry.unwrap().initial_ms, 42);

    let g = s
        .submit(
            plan(
                block("a", None),
                Some(RetryPolicy {
                    max_ms: Some(9_000),
                    ..RetryPolicy::default()
                }),
            ),
            now,
        )
        .unwrap()
        .0
        .id;
    db.apply(s.drain_changes());
    let stored = crate::Stored::Graph(Box::new(db.graphs[&g].clone()));
    assert_eq!(
        s.view_of(&stored, now).unwrap().retry.unwrap().max_ms,
        9_000
    );
}

#[test]
fn a_replay_keeps_the_policy() {
    let (mut s, now) = sched();
    let policy = RetryPolicy {
        initial_ms: Some(10),
        non_retryable_errors: Some(vec!["X".into()]),
        ..RetryPolicy::default()
    };
    s.submit(with(policy.clone()), now).unwrap();
    let t = lease(&mut s, now);
    fail(&mut s, &t, "X", now);
    let letter = s
        .drain_changes()
        .into_iter()
        .find_map(|c| match c {
            Change::DeadLetter(d) => Some(d),
            _ => None,
        })
        .unwrap();
    assert_eq!(letter.request.retry, Some(policy));
}

#[test]
fn only_max_attempts_needs_no_stored_policy() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let id = s
        .submit(
            with(RetryPolicy {
                max_attempts: Some(7),
                ..RetryPolicy::default()
            }),
            now,
        )
        .unwrap()
        .0
        .id;
    db.apply(s.drain_changes());
    let crate::Stored::Task(r) = db.tasks_by_id(id) else {
        panic!("a task")
    };
    assert_eq!((r.max_attempts, r.retry), (7, None));
}

#[test]
fn bad_policies_are_refused() {
    let (mut s, now) = sched();
    let bad = [
        RetryPolicy {
            multiplier: Some(0.5),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            multiplier: Some(101.0),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            multiplier: Some(f64::INFINITY),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            initial_ms: Some(0),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            max_ms: Some(u64::MAX),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            max_attempts: Some(0),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            max_attempts: Some(10_001),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            non_retryable_errors: Some(vec![String::new()]),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            non_retryable_errors: Some(vec!["a\0b".into()]),
            ..RetryPolicy::default()
        },
        RetryPolicy {
            non_retryable_errors: Some(vec!["e".into(); 101]),
            ..RetryPolicy::default()
        },
    ];
    for policy in bad {
        let err = s.submit(with(policy.clone()), now).unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.starts_with("retry.")),
            "{policy:?}: {err}"
        );
        let err = s
            .submit(plan(block("a", Some(policy)), None), now)
            .unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.starts_with("block retry.")),
            "{err}"
        );
    }

    // max_attempts beside retry.max_attempts must agree.
    let both = SubmitRequest {
        max_attempts: Some(2),
        ..with(RetryPolicy {
            max_attempts: Some(3),
            ..RetryPolicy::default()
        })
    };
    assert!(matches!(s.submit(both, now), Err(Error::Invalid(m)) if m.contains("differ")));
    let same = SubmitRequest {
        max_attempts: Some(3),
        ..with(RetryPolicy {
            max_attempts: Some(3),
            ..RetryPolicy::default()
        })
    };
    let id = s.submit(same, now).unwrap().0.id;
    assert_eq!(s.get(id).unwrap().max_attempts, 3);
}

#[test]
fn a_huge_attempt_number_waits_the_longest() {
    let policy = EffectiveRetry {
        initial_ms: 1_000,
        multiplier: 100.0,
        max_ms: 5_000,
        max_attempts: u32::MAX,
        non_retryable_errors: vec![],
    };
    assert_eq!(policy.backoff(1), Duration::from_millis(1_000));
    assert_eq!(policy.backoff(2), Duration::from_millis(5_000));
    assert_eq!(policy.backoff(u32::MAX), Duration::from_millis(5_000));
    let flat = EffectiveRetry {
        multiplier: 1.0,
        ..policy
    };
    assert_eq!(flat.backoff(u32::MAX), Duration::from_millis(1_000));
}

#[test]
fn a_policy_reads_from_json() {
    let p: RetryPolicy = serde_json::from_value(json!({
        "initial_ms": 5, "multiplier": 2.5, "non_retryable_errors": ["A"]
    }))
    .unwrap();
    assert!(p.refuses("A thing") && !p.refuses("B"));
    assert_eq!(serde_json::to_value(&p).unwrap()["max_ms"], json!(null));
}
