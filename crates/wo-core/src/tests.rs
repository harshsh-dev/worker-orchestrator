#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::{Error, Event, Outcome, QueueConfig, Scheduler, SubmitRequest, TaskState};

fn sched(max_running: u32) -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running,
            lease_ms: 1_000,
            retry_backoff_ms: 100,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn req() -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({}),
        ..SubmitRequest::default()
    }
}

fn keyed(key: &str) -> SubmitRequest {
    SubmitRequest {
        concurrency_key: Some(key.into()),
        ..req()
    }
}

fn ok() -> Outcome {
    Outcome::Success {
        result: json!("ok"),
    }
}

#[test]
fn running_limit_holds_and_frees_on_completion() {
    let (mut s, now) = sched(2);
    for _ in 0..5 {
        s.submit(req(), now).unwrap();
    }
    let first = s.poll("q", 10, now);
    assert_eq!(first.len(), 2, "only max_running tasks are leased");
    assert!(s.poll("q", 10, now).is_empty(), "no permit left");

    s.complete(first[0].id, first[0].lease_token, ok(), now)
        .unwrap();
    let next = s.poll("q", 10, now);
    assert_eq!(next.len(), 1, "a completed task frees exactly one permit");
    let stats = &s.queue_stats()[0];
    assert_eq!((stats.running, stats.ready), (2, 2));
}

#[test]
fn tasks_run_in_priority_then_arrival_order() {
    let (mut s, now) = sched(1);
    let a = s.submit(req(), now).unwrap().0.id;
    let b = s
        .submit(
            SubmitRequest {
                priority: 5,
                ..req()
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let c = s.submit(req(), now).unwrap().0.id;
    let mut order = Vec::new();
    for _ in 0..3 {
        let t = s.poll("q", 1, now).pop().unwrap();
        order.push(t.id);
        s.complete(t.id, t.lease_token, ok(), now).unwrap();
    }
    assert_eq!(order, vec![b, a, c]);
}

#[test]
fn same_key_runs_serially_in_order_other_keys_in_parallel() {
    let (mut s, now) = sched(10);
    let a1 = s.submit(keyed("a"), now).unwrap().0.id;
    let a2 = s.submit(keyed("a"), now).unwrap().0.id;
    let b1 = s.submit(keyed("b"), now).unwrap().0.id;

    let leased: Vec<_> = s.poll("q", 10, now);
    let ids: Vec<_> = leased.iter().map(|t| t.id).collect();
    assert_eq!(ids, vec![a1, b1], "a2 waits behind a1, b1 runs in parallel");
    assert_eq!(s.queue_stats()[0].key_blocked, 1);

    let t = leased.iter().find(|t| t.id == a1).unwrap();
    s.complete(t.id, t.lease_token, ok(), now).unwrap();
    let next = s.poll("q", 10, now);
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].id, a2);
}

#[test]
fn retryable_failure_backs_off_and_keeps_key_order() {
    let (mut s, now) = sched(10);
    let a1 = s.submit(keyed("a"), now).unwrap().0.id;
    let _a2 = s.submit(keyed("a"), now).unwrap().0.id;
    let t = s.poll("q", 10, now).pop().unwrap();
    let view = s
        .complete(
            t.id,
            t.lease_token,
            Outcome::Failure {
                error: "boom".into(),
                retryable: true,
            },
            now,
        )
        .unwrap();
    assert_eq!(view.state, TaskState::RetryWait);
    assert!(s.poll("q", 10, now).is_empty(), "a2 must not overtake a1");

    s.tick(now + Duration::from_millis(100));
    let retry = s.poll("q", 10, now + Duration::from_millis(100));
    assert_eq!(retry.len(), 1);
    assert_eq!((retry[0].id, retry[0].attempt), (a1, 2));
}

#[test]
fn attempts_exhausted_fails_permanently() {
    let (mut s, now) = sched(10);
    let id = s
        .submit(
            SubmitRequest {
                max_attempts: Some(1),
                ..req()
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let t = s.poll("q", 1, now).pop().unwrap();
    let fail = Outcome::Failure {
        error: "boom".into(),
        retryable: true,
    };
    assert_eq!(
        s.complete(id, t.lease_token, fail, now).unwrap().state,
        TaskState::Failed
    );
}

#[test]
fn expired_lease_releases_permit_and_retries() {
    let (mut s, now) = sched(1);
    let id = s.submit(req(), now).unwrap().0.id;
    let t = s.poll("q", 1, now).pop().unwrap();

    let later = now + Duration::from_millis(1_001);
    s.tick(later);
    assert!(
        s.drain_events()
            .iter()
            .any(|e| matches!(e, Event::LeaseExpired { .. }))
    );
    let again = s.poll("q", 1, later).pop().unwrap();
    assert_eq!((again.id, again.attempt), (id, 2));

    // The stale worker can no longer complete the task.
    assert_eq!(
        s.complete(id, t.lease_token, ok(), later),
        Err(Error::LeaseLost(id))
    );
}

#[test]
fn heartbeat_extends_lease() {
    let (mut s, now) = sched(1);
    s.submit(req(), now).unwrap();
    let t = s.poll("q", 1, now).pop().unwrap();
    s.heartbeat(t.id, t.lease_token, now + Duration::from_millis(900))
        .unwrap();
    s.tick(now + Duration::from_millis(1_500));
    assert_eq!(s.get(t.id).unwrap().state, TaskState::Running);
}

#[test]
fn idempotency_key_returns_existing_task() {
    let (mut s, now) = sched(1);
    let r = SubmitRequest {
        idempotency_key: Some("k1".into()),
        ..req()
    };
    let (first, created) = s.submit(r.clone(), now).unwrap();
    assert!(created);
    let (second, created) = s.submit(r, now).unwrap();
    assert!(!created);
    assert_eq!(first.id, second.id);
}

#[test]
fn start_deadline_expires_queued_task() {
    let (mut s, now) = sched(1);
    s.submit(req(), now).unwrap();
    let late = s
        .submit(
            SubmitRequest {
                start_deadline_ms: Some(50),
                ..req()
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let _running = s.poll("q", 1, now);
    s.tick(now + Duration::from_millis(60));
    assert_eq!(s.get(late).unwrap().state, TaskState::Expired);
}

#[test]
fn cancel_blocked_task_and_running_task() {
    let (mut s, now) = sched(10);
    let a1 = s.submit(keyed("a"), now).unwrap().0.id;
    let a2 = s.submit(keyed("a"), now).unwrap().0.id;
    assert_eq!(s.cancel(a2, now).unwrap().state, TaskState::Cancelled);
    assert_eq!(s.queue_stats()[0].key_blocked, 0);

    let t = s.poll("q", 10, now).pop().unwrap();
    assert_eq!(t.id, a1);
    assert_eq!(s.cancel(a1, now).unwrap().state, TaskState::Running);
    assert!(
        s.heartbeat(a1, t.lease_token, now)
            .unwrap()
            .cancel_requested
    );
}

#[test]
fn finished_tasks_are_forgotten_after_retention() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(1));
    let now = Instant::now();
    let id = s.submit(req(), now).unwrap().0.id;
    let t = s.poll("q", 1, now).pop().unwrap();
    s.complete(id, t.lease_token, ok(), now).unwrap();
    s.tick(now + Duration::from_secs(2));
    assert!(s.get(id).is_none());
    assert_eq!(s.task_count(), 0);
}

#[test]
fn invalid_queue_name_is_rejected() {
    let (mut s, now) = sched(1);
    let bad = SubmitRequest {
        queue: "bad name".into(),
        ..req()
    };
    assert!(matches!(s.submit(bad, now), Err(Error::Invalid(_))));
}
