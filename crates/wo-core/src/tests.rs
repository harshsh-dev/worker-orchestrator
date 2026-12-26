#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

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

#[test]
fn memory_for_many_tasks_is_given_back_after_retention() {
    let (mut s, now) = sched(1);
    for _ in 0..20_000 {
        let id = s.submit(req(), now).unwrap().0.id;
        s.cancel(id, now).unwrap();
    }
    s.drain_changes();
    s.tick(now + Duration::from_secs(61));
    assert_eq!(s.task_count(), 0);
    assert!(s.spare_slots() < 5_000, "{} slots kept", s.spare_slots());
}

pub(crate) mod persistence {
    use std::collections::HashMap;

    use super::*;
    use crate::{Change, GraphRecord, KeyRecord, TaskId, TaskRecord};

    /// A fake store: applies changes the way a database would.
    #[derive(Default)]
    pub(crate) struct Fake {
        queues: HashMap<String, QueueConfig>,
        tasks: HashMap<TaskId, TaskRecord>,
        pub(crate) graphs: HashMap<TaskId, GraphRecord>,
        pub(crate) keys: HashMap<(String, String, bool), KeyRecord>,
        /// Tasks and multi-block tasks that are not in memory.
        pub(crate) paged: std::collections::HashSet<TaskId>,
        /// Tasks that failed for good.
        pub(crate) dead: Vec<crate::DeadLetter>,
        /// Operator actions on queues.
        pub(crate) audit: Vec<crate::AuditEntry>,
    }

    impl Fake {
        pub(crate) fn apply(&mut self, changes: Vec<Change>) {
            for c in changes {
                match c {
                    Change::UpsertQueue { name, config } => {
                        self.queues.insert(name, config);
                    }
                    Change::UpsertResource { .. } => {}
                    Change::UpsertTask(r) => {
                        self.tasks.insert(r.id, *r);
                    }
                    Change::DeleteTask(id) => {
                        self.tasks.remove(&id);
                    }
                    Change::UpsertGraph(r) => {
                        self.graphs.insert(r.id, *r);
                    }
                    Change::DeleteGraph(id) => {
                        self.graphs.remove(&id);
                    }
                    Change::ArchiveKey(r) => {
                        self.keys
                            .insert((r.queue.clone(), r.key.clone(), r.graph), *r);
                    }
                    Change::PageOutTask(r) => {
                        self.paged.insert(r.id);
                        self.tasks.insert(r.id, *r);
                    }
                    Change::DeadLetter(d) => self.dead.push(*d),
                    Change::Audit(a) => self.audit.push(*a),
                    Change::PageOutGraph(r) => {
                        self.paged.insert(r.id);
                        self.graphs.insert(r.id, *r);
                    }
                }
            }
        }

        pub(crate) fn tasks_by_id(&self, id: TaskId) -> crate::Stored {
            crate::Stored::Task(Box::new(self.tasks[&id].clone()))
        }

        /// Like the PostgreSQL store's page-in.
        pub(crate) fn page(&mut self, req: &crate::PageRequest) -> Vec<crate::Stored> {
            use std::cmp::Reverse;
            let unstarted = |r: &TaskRecord| {
                r.state == TaskState::Queued && r.parent_id.is_none() && r.attempt == 0
            };
            let mut tasks: Vec<&TaskRecord> = self
                .tasks
                .values()
                .filter(|r| r.queue == req.queue && unstarted(r) && self.paged.contains(&r.id))
                .filter(|r| {
                    r.concurrency_key.as_ref().is_none_or(|k| {
                        let earlier = self
                            .tasks
                            .values()
                            .filter(|e| {
                                e.queue == r.queue
                                    && unstarted(e)
                                    && e.concurrency_key.as_ref() == Some(k)
                                    && e.seq < r.seq
                            })
                            .count();
                        earlier < req.max_per_key as usize
                    })
                })
                .collect();
            tasks.sort_by_key(|r| (Reverse(r.priority), r.seq));
            let mut graphs: Vec<&GraphRecord> = self
                .graphs
                .values()
                .filter(|r| {
                    r.queue == req.queue
                        && r.state == TaskState::Queued
                        && self.paged.contains(&r.id)
                })
                .filter(|r| {
                    r.concurrency_key.as_ref().is_none_or(|k| {
                        let earlier = self
                            .graphs
                            .values()
                            .filter(|e| {
                                e.queue == r.queue
                                    && e.state == TaskState::Queued
                                    && e.concurrency_key.as_ref() == Some(k)
                                    && e.seq < r.seq
                            })
                            .count();
                        earlier < req.max_per_key as usize
                    })
                })
                .collect();
            graphs.sort_by_key(|r| (Reverse(r.priority), r.seq));
            let mut out: Vec<crate::Stored> = tasks
                .into_iter()
                .take(req.limit)
                .map(|r| crate::Stored::Task(Box::new(r.clone())))
                .chain(
                    graphs
                        .into_iter()
                        .take(req.limit)
                        .map(|r| crate::Stored::Graph(Box::new(r.clone()))),
                )
                .collect();
            for item in &out {
                let id = match item {
                    crate::Stored::Task(r) => r.id,
                    crate::Stored::Graph(r) => r.id,
                };
                self.paged.remove(&id);
            }
            out.shrink_to_fit();
            out
        }

        pub(crate) fn restore(&self, now: Instant) -> Scheduler {
            self.restore_with(now, Duration::from_secs(60))
        }

        pub(crate) fn restore_with(&self, now: Instant, retention: Duration) -> Scheduler {
            Scheduler::restore(
                QueueConfig::default(),
                retention,
                self.queues.clone().into_iter().collect(),
                self.tasks.values().cloned().collect(),
                self.graphs.values().cloned().collect(),
                now,
            )
            .unwrap()
        }
    }

    #[test]
    fn restart_preserves_states_limits_and_key_order() {
        let (mut s, now) = sched(2);
        let a1 = s.submit(keyed("a"), now).unwrap().0.id;
        let a2 = s.submit(keyed("a"), now).unwrap().0.id;
        let b1 = s.submit(req(), now).unwrap().0.id;
        let c1 = s.submit(req(), now).unwrap().0.id;
        let leased = s.poll("q", 10, now); // a1 and b1 run; a2 blocked; c1 ready
        assert_eq!(leased.len(), 2);
        let b1_lease = leased.iter().find(|t| t.id == b1).unwrap();
        s.complete(b1, b1_lease.lease_token, ok(), now).unwrap();

        let mut db = Fake::default();
        db.apply(s.drain_changes());
        assert!(s.drain_changes().is_empty(), "changes are drained once");

        // "Crash" and restore.
        let mut r = db.restore(now);
        assert_eq!(r.get(b1).unwrap().state, TaskState::Succeeded);
        assert_eq!(r.get(a1).unwrap().state, TaskState::Running);
        let stats = &r.queue_stats()[0];
        assert_eq!(
            (
                stats.max_running,
                stats.running,
                stats.ready,
                stats.key_blocked
            ),
            (2, 1, 1, 1)
        );

        // The surviving worker can still complete a1 with its original lease.
        let a1_lease = leased.iter().find(|t| t.id == a1).unwrap();
        r.complete(a1, a1_lease.lease_token, ok(), now).unwrap();
        let next: Vec<_> = r.poll("q", 10, now).into_iter().map(|t| t.id).collect();
        assert_eq!(next, vec![a2, c1], "a2 unblocked after a1, in order");
        assert!(
            next.iter().all(|id| *id != b1),
            "finished work is not re-run"
        );
    }

    #[test]
    fn lease_of_dead_worker_expires_after_restart() {
        let (mut s, now) = sched(1);
        let id = s.submit(req(), now).unwrap().0.id;
        let t = s.poll("q", 1, now).pop().unwrap();
        let mut db = Fake::default();
        db.apply(s.drain_changes());

        let mut r = db.restore(now);
        let later = now + Duration::from_millis(1_500);
        r.tick(later);
        let again = r.poll("q", 1, later).pop().unwrap();
        assert_eq!((again.id, again.attempt), (id, 2));
        assert!(again.lease_token > t.lease_token, "tokens never repeat");
    }

    #[test]
    fn idempotency_survives_restart_and_retention_deletes() {
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(1));
        let now = Instant::now();
        let r = SubmitRequest {
            idempotency_key: Some("k".into()),
            ..req()
        };
        let id = s.submit(r.clone(), now).unwrap().0.id;
        let mut db = Fake::default();
        db.apply(s.drain_changes());

        let mut restored = db.restore_with(now, Duration::from_secs(1));
        let (again, created) = restored.submit(r, now).unwrap();
        assert!(!created);
        assert_eq!(again.id, id);

        let t = restored.poll("q", 1, now).pop().unwrap();
        restored.complete(id, t.lease_token, ok(), now).unwrap();
        db.apply(restored.drain_changes());
        restored.tick(now + Duration::from_secs(2));
        db.apply(restored.drain_changes());
        assert!(db.tasks.is_empty(), "retention deletes the row");
    }

    fn with_key(key: &str) -> SubmitRequest {
        SubmitRequest {
            idempotency_key: Some(key.into()),
            ..req()
        }
    }

    fn run_once(s: &mut Scheduler, r: SubmitRequest, now: Instant) -> crate::TaskId {
        let (task, created) = s.submit(r, now).unwrap();
        assert!(created);
        let t = s.poll("q", 1, now).pop().unwrap();
        s.complete(task.id, t.lease_token, ok(), now).unwrap();
        task.id
    }

    #[test]
    fn idempotency_key_outlives_the_task() {
        let (mut s, now) = sched(10);
        let id = run_once(&mut s, with_key("pay-1"), now);
        let mut db = Fake::default();
        db.apply(s.drain_changes());

        let later = now + Duration::from_secs(61);
        s.tick(later);
        assert!(s.get(id).is_none(), "the task itself is gone");
        let changes = s.drain_changes();
        assert!(
            changes
                .iter()
                .any(|c| matches!(c, Change::DeleteTask(d) if *d == id))
                && changes
                    .iter()
                    .any(|c| matches!(c, Change::ArchiveKey(r) if r.task_id == id)),
            "deletion and archived key go to the store in the same batch"
        );
        db.apply(changes);
        assert!(db.tasks.is_empty());
        let rec = &db.keys[&("q".to_owned(), "pay-1".to_owned(), false)];
        assert_eq!((rec.task_id, rec.state), (id, TaskState::Succeeded));
        assert_eq!(
            rec.expires_at_ms - rec.finished_at_ms,
            crate::DEFAULT_IDEMPOTENCY_TTL_MS
        );

        let (again, created) = s.submit(with_key("pay-1"), later).unwrap();
        assert!(!created, "no second run");
        assert_eq!((again.id, again.state), (id, TaskState::Succeeded));
        assert!(again.archived && again.finished_at_ms.is_some());
        assert!(s.poll("q", 10, later).is_empty(), "nothing to run");
        assert!(s.knows_key("q", "pay-1", false, later));
        assert!(
            !s.knows_key("q", "pay-1", true, later),
            "plan keys are separate"
        );
    }

    #[test]
    fn expired_idempotency_key_starts_a_new_task() {
        let (mut s, now) = sched(10);
        s.configure_queue(
            "q",
            QueueConfig {
                idempotency_ttl_ms: 120_000,
                ..QueueConfig::default()
            },
        )
        .unwrap();
        let id = run_once(&mut s, with_key("k"), now);
        s.tick(now + Duration::from_secs(61));
        let (same, created) = s
            .submit(with_key("k"), now + Duration::from_secs(100))
            .unwrap();
        assert!(!created);
        assert_eq!(same.id, id);

        let after = now + Duration::from_secs(121);
        s.tick(after);
        assert!(!s.knows_key("q", "k", false, after), "dropped from memory");
        let (fresh, created) = s.submit(with_key("k"), after).unwrap();
        assert!(created, "past the TTL the key runs again");
        assert_ne!(fresh.id, id);
    }

    #[test]
    fn zero_ttl_keeps_the_key_only_with_the_task() {
        let (mut s, now) = sched(10);
        s.configure_queue(
            "q",
            QueueConfig {
                idempotency_ttl_ms: 0,
                ..QueueConfig::default()
            },
        )
        .unwrap();
        run_once(&mut s, with_key("k"), now);
        s.drain_changes();
        s.tick(now + Duration::from_secs(61));
        assert!(
            !s.drain_changes()
                .iter()
                .any(|c| matches!(c, Change::ArchiveKey(_)))
        );
        assert!(
            s.submit(with_key("k"), now + Duration::from_secs(61))
                .unwrap()
                .1
        );
    }

    #[test]
    fn with_a_store_archived_keys_leave_memory_after_the_hold() {
        let (mut s, now) = sched(10);
        s.hold_archived_keys_for(Duration::from_secs(5));
        let id = run_once(&mut s, with_key("k"), now);
        let gc = now + Duration::from_secs(61);
        s.tick(gc);
        assert!(s.knows_key("q", "k", false, gc));
        let later = gc + Duration::from_secs(6);
        s.tick(later);
        assert!(
            !s.knows_key("q", "k", false, later),
            "the store answers from now on"
        );
        let mut db = Fake::default();
        db.apply(s.drain_changes());
        assert_eq!(
            db.keys[&("q".to_owned(), "k".to_owned(), false)].task_id,
            id
        );
    }

    #[test]
    fn idempotency_ttl_is_bounded() {
        let (mut s, _) = sched(1);
        let config = QueueConfig {
            idempotency_ttl_ms: crate::MAX_IDEMPOTENCY_TTL_MS + 1,
            ..QueueConfig::default()
        };
        assert!(matches!(
            s.configure_queue("q", config),
            Err(Error::Invalid(_))
        ));
    }
}

#[test]
fn values_the_store_cannot_hold_are_refused() {
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let base = || SubmitRequest {
        queue: "q".into(),
        ..SubmitRequest::default()
    };
    let nul = || Some("a\0b".to_owned());
    let block = |spec: crate::BlockSpec| SubmitRequest {
        plan: Some(crate::Step::sequence([crate::Step::Block(
            crate::BlockSpec {
                name: "b".into(),
                ..spec
            },
        )])),
        ..base()
    };
    let bad = [
        SubmitRequest {
            payload: json!({"deep": [{"x": "a\0b"}]}),
            ..base()
        },
        SubmitRequest {
            payload: json!({"a\0b": 1}),
            ..base()
        },
        SubmitRequest {
            concurrency_key: nul(),
            ..base()
        },
        SubmitRequest {
            idempotency_key: nul(),
            ..base()
        },
        SubmitRequest {
            idempotency_key: Some("k".repeat(2_049)),
            ..base()
        },
        SubmitRequest {
            trace_context: nul(),
            ..base()
        },
        block(crate::BlockSpec {
            payload: json!("\0"),
            ..Default::default()
        }),
        block(crate::BlockSpec {
            concurrency_key: nul(),
            ..Default::default()
        }),
    ];
    for req in bad {
        let r = s.submit(req.clone(), now);
        assert!(matches!(r, Err(Error::Invalid(_))), "{req:?}");
    }
    assert!(s.drain_changes().is_empty(), "nothing reaches the store");

    s.submit(base(), now).unwrap();
    let t = s.poll("q", 1, now).pop().unwrap();
    for (name, out) in [("a\0", json!(1)), ("a", json!("\0"))] {
        let r = s.checkpoint(t.id, t.lease_token, name, out, now);
        assert!(matches!(r, Err(Error::Invalid(_))));
    }
    for outcome in [
        Outcome::Success {
            result: json!(["\0"]),
        },
        Outcome::Failure {
            error: "\0".into(),
            retryable: true,
        },
    ] {
        let r = s.complete(t.id, t.lease_token, outcome, now);
        assert!(matches!(r, Err(Error::Invalid(_))));
    }
    // The lease is untouched, so the worker can still report something else.
    let done = s.complete(
        t.id,
        t.lease_token,
        Outcome::Success { result: json!(1) },
        now,
    );
    assert_eq!(done.unwrap().state, TaskState::Succeeded);
}

#[test]
fn poll_can_pass_over_recent_submits() {
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let mut submit = |priority| {
        let req = SubmitRequest {
            queue: "q".into(),
            priority,
            ..SubmitRequest::default()
        };
        let id = s.submit(req, now).unwrap().0.id;
        (id, s.last_submit_seq())
    };
    let (low, _) = submit(1);
    let (high, up_to) = submit(5);
    let (late_high, _) = submit(5);
    let (late_top, _) = submit(9);
    let (late_low, last) = submit(1);

    let mut poll = |up_to| {
        let leased = s.poll_submitted("q", 10, up_to, now);
        leased.iter().map(|t| t.id).collect::<Vec<_>>()
    };
    assert!(poll(0).is_empty());
    assert_eq!(poll(up_to), [high, low], "later submits do not block these");
    assert_eq!(poll(last), [late_top, late_high, late_low]);
}

mod timeouts {
    use super::persistence::Fake;
    use super::*;
    use crate::{TaskId, TaskView};

    fn limited(
        timeout_ms: Option<u64>,
        max_duration_ms: Option<u64>,
        attempts: u32,
    ) -> SubmitRequest {
        SubmitRequest {
            timeout_ms,
            max_duration_ms,
            max_attempts: Some(attempts),
            ..req()
        }
    }

    fn timed_out(s: &mut Scheduler) -> Vec<bool> {
        s.drain_events()
            .into_iter()
            .filter_map(|e| match e {
                Event::TimedOut { total, .. } => Some(total),
                _ => None,
            })
            .collect()
    }

    fn view(s: &Scheduler, id: TaskId) -> TaskView {
        s.get(id).unwrap()
    }

    #[test]
    fn heartbeats_do_not_keep_an_attempt_past_its_timeout() {
        let (mut s, t0) = sched(10);
        let id = s.submit(limited(Some(500), None, 2), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let ms = |n| t0 + Duration::from_millis(n);
        s.heartbeat(id, lease.lease_token, ms(300)).unwrap();
        s.heartbeat(id, lease.lease_token, ms(450)).unwrap();
        s.drain_events();
        s.tick(ms(499));
        assert_eq!(view(&s, id).state, TaskState::Running);
        s.tick(ms(500));
        assert_eq!(timed_out(&mut s), [false]);
        let v = view(&s, id);
        assert_eq!(
            v.state,
            TaskState::RetryWait,
            "a timed-out attempt is retried"
        );
        assert!(v.error.unwrap().contains("timeout_ms (500 ms)"));
        assert!(matches!(
            s.heartbeat(id, lease.lease_token, ms(501)),
            Err(Error::LeaseLost(_))
        ));

        s.tick(ms(700));
        let second = s.poll("q", 1, ms(700)).pop().unwrap();
        assert_eq!(second.attempt, 2);
        s.heartbeat(id, second.lease_token, ms(1100)).unwrap();
        s.tick(ms(1200));
        let v = view(&s, id);
        assert_eq!(v.state, TaskState::Failed, "no attempts left");
        assert!(v.error.unwrap().contains("timeout_ms"));
    }

    #[test]
    fn a_timed_out_attempt_frees_its_key_once_it_fails() {
        let (mut s, t0) = sched(10);
        let hung = SubmitRequest {
            concurrency_key: Some("acct".into()),
            ..limited(Some(200), None, 1)
        };
        let id = s.submit(hung, t0).unwrap().0.id;
        let next = s.submit(keyed("acct"), t0).unwrap().0.id;
        let lease = s.poll("q", 10, t0);
        assert_eq!(lease.len(), 1, "the second task waits for the key");
        s.heartbeat(id, lease[0].lease_token, t0 + Duration::from_millis(150))
            .unwrap();
        s.tick(t0 + Duration::from_millis(200));
        assert_eq!(view(&s, id).state, TaskState::Failed);
        let leased = s.poll("q", 10, t0 + Duration::from_millis(201));
        assert_eq!(leased.iter().map(|t| t.id).collect::<Vec<_>>(), [next]);
    }

    #[test]
    fn max_duration_counts_every_attempt_and_is_not_retried() {
        let (mut s, t0) = sched(10);
        let ms = |n| t0 + Duration::from_millis(n);
        let id = s.submit(limited(None, Some(1_000), 10), t0).unwrap().0.id;
        let first = s.poll("q", 1, t0).pop().unwrap();
        let failure = Outcome::Failure {
            error: "busy".into(),
            retryable: true,
        };
        s.complete(id, first.lease_token, failure, ms(200)).unwrap();
        s.tick(ms(400));
        let second = s.poll("q", 1, ms(400)).pop().unwrap();
        s.heartbeat(id, second.lease_token, ms(900)).unwrap();
        s.drain_events();
        s.tick(ms(1_000));
        assert_eq!(timed_out(&mut s), [true]);
        let v = view(&s, id);
        assert_eq!(v.state, TaskState::Failed);
        assert!(v.error.unwrap().contains("max_duration_ms (1000 ms)"));
    }

    #[test]
    fn no_retry_is_scheduled_that_could_not_start_in_time() {
        let (mut s, t0) = sched(10);
        let id = s.submit(limited(None, Some(150), 10), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let failure = Outcome::Failure {
            error: "busy".into(),
            retryable: true,
        };
        // The next attempt would start at 200 ms (100 ms backoff), after the 150 ms limit.
        let v = s
            .complete(
                id,
                lease.lease_token,
                failure,
                t0 + Duration::from_millis(100),
            )
            .unwrap();
        assert_eq!(v.state, TaskState::Failed);
        assert!(v.error.unwrap().starts_with("busy; timed out"));
    }

    #[test]
    fn a_cancelled_attempt_ends_as_cancelled_even_when_out_of_time() {
        let (mut s, t0) = sched(10);
        let id = s.submit(limited(Some(100), None, 3), t0).unwrap().0.id;
        s.poll("q", 1, t0);
        s.cancel(id, t0).unwrap();
        s.tick(t0 + Duration::from_millis(100));
        assert_eq!(view(&s, id).state, TaskState::Cancelled);
    }

    #[test]
    fn deadlines_survive_a_restart() {
        let (mut s, t0) = sched(10);
        let id = s
            .submit(limited(Some(500), Some(10_000), 1), t0)
            .unwrap()
            .0
            .id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        s.heartbeat(id, lease.lease_token, t0 + Duration::from_millis(400))
            .unwrap();
        let mut db = Fake::default();
        db.apply(s.drain_changes());
        let mut restored = db.restore_with(t0, Duration::from_secs(60));
        restored
            .heartbeat(id, lease.lease_token, t0 + Duration::from_millis(450))
            .unwrap();
        restored.tick(t0 + Duration::from_millis(500));
        assert_eq!(view(&restored, id).state, TaskState::Failed);
        assert!(view(&restored, id).error.unwrap().contains("timeout_ms"));
    }

    #[test]
    fn limits_must_be_sensible() {
        let (mut s, t0) = sched(10);
        for bad in [
            limited(Some(0), None, 1),
            limited(None, Some(crate::MAX_TIMEOUT_MS + 1), 1),
        ] {
            assert!(matches!(s.submit(bad, t0), Err(Error::Invalid(_))));
        }
    }
}

mod timers {
    use super::persistence::Fake;
    use super::*;
    use crate::{MAX_DELAY_MS, TaskId};

    fn at(t0: Instant, ms: u64) -> Instant {
        t0 + Duration::from_millis(ms)
    }

    fn delayed(ms: u64) -> SubmitRequest {
        SubmitRequest {
            delay_ms: Some(ms),
            ..req()
        }
    }

    fn state(s: &Scheduler, id: TaskId) -> TaskState {
        s.get(id).unwrap().state
    }

    fn sleeping(s: &Scheduler) -> usize {
        s.queue_stats()
            .iter()
            .find(|q| q.name == "q")
            .unwrap()
            .sleeping
    }

    fn lags(s: &mut Scheduler) -> Vec<Duration> {
        s.drain_events()
            .into_iter()
            .filter_map(|e| match e {
                Event::Woke { lag, .. } => Some(lag),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_delayed_task_waits_without_a_permit_and_reports_its_lag() {
        let (mut s, t0) = sched(1);
        let late = s.submit(delayed(500), t0).unwrap().0;
        assert_eq!(late.state, TaskState::Sleeping);
        let now = s.submit(req(), t0).unwrap().0.id;
        let leased = s.poll("q", 10, t0);
        assert_eq!(leased.len(), 1, "the delayed task takes no permit");
        assert_eq!(leased[0].id, now);
        s.complete(now, leased[0].lease_token, ok(), at(t0, 10))
            .unwrap();
        assert_eq!(sleeping(&s), 1);

        s.tick(at(t0, 499));
        assert!(
            s.poll("q", 1, at(t0, 499)).is_empty(),
            "not before its time"
        );
        s.drain_events();
        s.tick(at(t0, 520));
        assert_eq!(lags(&mut s), [Duration::from_millis(20)]);
        assert_eq!(sleeping(&s), 0);
        let run = s.poll("q", 1, at(t0, 520)).pop().unwrap();
        assert_eq!((run.id, run.attempt), (late.id, 1));
    }

    #[test]
    fn a_delayed_task_does_not_hold_its_key_while_it_waits() {
        let (mut s, t0) = sched(10);
        let late = s
            .submit(
                SubmitRequest {
                    delay_ms: Some(500),
                    ..keyed("acct")
                },
                t0,
            )
            .unwrap()
            .0
            .id;
        let now = s.submit(keyed("acct"), t0).unwrap().0.id;
        let first = s.poll("q", 10, t0);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].id, now);
        s.tick(at(t0, 500));
        assert!(
            s.poll("q", 10, at(t0, 500)).is_empty(),
            "woken, it queues behind the key like any new task"
        );
        s.complete(now, first[0].lease_token, ok(), at(t0, 600))
            .unwrap();
        assert_eq!(s.poll("q", 10, at(t0, 600))[0].id, late);
    }

    #[test]
    fn a_sleep_frees_the_worker_and_resumes_without_using_an_attempt() {
        let (mut s, t0) = sched(1);
        let id = s
            .submit(
                SubmitRequest {
                    max_attempts: Some(1),
                    ..req()
                },
                t0,
            )
            .unwrap()
            .0
            .id;
        let other = s.submit(req(), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        s.checkpoint(id, lease.lease_token, "fetch", json!(1), t0)
            .unwrap();
        let ack = s
            .sleep(id, lease.lease_token, "cool-down", 1_000, at(t0, 5))
            .unwrap();
        assert!(ack.wake_at_ms.is_some());
        assert_eq!(state(&s, id), TaskState::Sleeping);
        assert!(matches!(
            s.heartbeat(id, lease.lease_token, at(t0, 6)),
            Err(Error::LeaseLost(_))
        ));
        assert!(matches!(
            s.complete(id, lease.lease_token, ok(), at(t0, 6)),
            Err(Error::LeaseLost(_))
        ));

        // The permit went to the other task.
        let next = s.poll("q", 1, at(t0, 10)).pop().unwrap();
        assert_eq!(next.id, other);
        s.complete(other, next.lease_token, ok(), at(t0, 20))
            .unwrap();

        s.tick(at(t0, 1_005));
        let again = s.poll("q", 1, at(t0, 1_005)).pop().unwrap();
        assert_eq!(again.id, id);
        assert_eq!(again.attempt, 1, "a sleep is not a retry");
        let names: Vec<_> = again.checkpoints.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["fetch", "cool-down"]);
        assert!(again.checkpoints[1].output["wake_at_ms"].is_u64());
        s.complete(id, again.lease_token, ok(), at(t0, 1_010))
            .unwrap();
        assert_eq!(state(&s, id), TaskState::Succeeded);
    }

    #[test]
    fn a_sleeping_task_keeps_its_key_and_its_place() {
        let (mut s, t0) = sched(10);
        let a = s.submit(keyed("acct"), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let b = s.submit(keyed("acct"), t0).unwrap().0.id;
        s.sleep(a, lease.lease_token, "wait", 500, t0).unwrap();
        assert!(
            s.poll("q", 10, at(t0, 100)).is_empty(),
            "b waits for the key"
        );
        s.tick(at(t0, 500));
        let woken = s.poll("q", 10, at(t0, 500));
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].id, a);
        s.complete(a, woken[0].lease_token, ok(), at(t0, 600))
            .unwrap();
        assert_eq!(s.poll("q", 10, at(t0, 600))[0].id, b);
    }

    #[test]
    fn sleeps_are_checked() {
        let (mut s, t0) = sched(10);
        let id = s.submit(req(), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let token = lease.lease_token;
        s.checkpoint(id, token, "step", json!(1), t0).unwrap();
        for (name, ms) in [("", 10), ("a\0b", 10), ("x", 0), ("x", MAX_DELAY_MS + 1)] {
            assert!(
                matches!(s.sleep(id, token, name, ms, t0), Err(Error::Invalid(_))),
                "{name:?} {ms}"
            );
        }
        assert!(
            matches!(s.sleep(id, token, "step", 10, t0), Err(Error::Invalid(_))),
            "a name a sub-block already has"
        );
        assert!(matches!(
            s.sleep(id, token + 1, "x", 10, t0),
            Err(Error::LeaseLost(_))
        ));
        assert_eq!(
            state(&s, id),
            TaskState::Running,
            "refused sleeps change nothing"
        );
        for bad in [
            delayed(0),
            delayed(MAX_DELAY_MS + 1),
            SubmitRequest {
                start_deadline_ms: Some(500),
                ..delayed(500)
            },
        ] {
            assert!(matches!(s.submit(bad, t0), Err(Error::Invalid(_))));
        }
    }

    #[test]
    fn cancelling_a_sleeper_ends_it_at_once_and_frees_its_key() {
        let (mut s, t0) = sched(10);
        let a = s.submit(keyed("acct"), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let b = s.submit(keyed("acct"), t0).unwrap().0.id;
        s.sleep(a, lease.lease_token, "wait", 60_000, t0).unwrap();
        s.cancel(a, at(t0, 10)).unwrap();
        assert_eq!(state(&s, a), TaskState::Cancelled);
        assert_eq!(sleeping(&s), 0);
        assert_eq!(s.poll("q", 10, at(t0, 10))[0].id, b);
        s.tick(at(t0, 60_000));
        assert_eq!(
            state(&s, a),
            TaskState::Cancelled,
            "the old timer does nothing"
        );

        let late = s.submit(delayed(1_000), t0).unwrap().0.id;
        s.cancel(late, at(t0, 10)).unwrap();
        assert_eq!(state(&s, late), TaskState::Cancelled);
        assert_eq!(sleeping(&s), 0);
    }

    #[test]
    fn a_sleep_after_a_cancel_request_ends_as_cancelled() {
        let (mut s, t0) = sched(10);
        let id = s.submit(req(), t0).unwrap().0.id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        s.cancel(id, t0).unwrap();
        let ack = s.sleep(id, lease.lease_token, "wait", 1_000, t0).unwrap();
        assert_eq!(ack.wake_at_ms, None);
        assert_eq!(state(&s, id), TaskState::Cancelled);
        assert_eq!(s.queue_stats()[0].running, 0);
    }

    #[test]
    fn a_sleep_that_would_end_after_max_duration_fails_at_once() {
        let (mut s, t0) = sched(10);
        let id = s
            .submit(
                SubmitRequest {
                    max_duration_ms: Some(1_000),
                    ..req()
                },
                t0,
            )
            .unwrap()
            .0
            .id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        let ack = s.sleep(id, lease.lease_token, "wait", 2_000, t0).unwrap();
        assert_eq!(ack.wake_at_ms, None);
        let v = s.get(id).unwrap();
        assert_eq!(v.state, TaskState::Failed);
        assert!(v.error.unwrap().contains("max_duration_ms (1000 ms)"));
        assert_eq!(s.queue_stats()[0].running, 0);
    }

    #[test]
    fn after_a_sleep_the_attempt_gets_a_fresh_timeout() {
        let (mut s, t0) = sched(10);
        let id = s
            .submit(
                SubmitRequest {
                    timeout_ms: Some(500),
                    max_attempts: Some(1),
                    ..req()
                },
                t0,
            )
            .unwrap()
            .0
            .id;
        let lease = s.poll("q", 1, t0).pop().unwrap();
        s.sleep(id, lease.lease_token, "wait", 1_000, at(t0, 400))
            .unwrap();
        s.tick(at(t0, 1_400));
        let again = s.poll("q", 1, at(t0, 1_400)).pop().unwrap();
        s.heartbeat(id, again.lease_token, at(t0, 1_800)).unwrap();
        s.tick(at(t0, 1_899));
        assert_eq!(state(&s, id), TaskState::Running);
        s.tick(at(t0, 1_900));
        assert_eq!(state(&s, id), TaskState::Failed);
    }

    #[test]
    fn timers_survive_a_restart() {
        let (mut s, t0) = sched(10);
        let late = s.submit(delayed(1_000), t0).unwrap().0.id;
        let a = s.submit(keyed("acct"), t0).unwrap().0.id;
        let lease = s.poll("q", 10, t0).pop().unwrap();
        s.sleep(a, lease.lease_token, "wait", 2_000, t0).unwrap();
        let b = s.submit(keyed("acct"), t0).unwrap().0.id;
        let mut db = Fake::default();
        db.apply(s.drain_changes());

        // The fake store maps times through the wall clock, so restore at the same moment.
        let mut r = db.restore(t0);
        assert_eq!(sleeping(&r), 2);
        assert_eq!(r.get(a).unwrap().state, TaskState::Sleeping);
        assert!(
            r.poll("q", 10, at(t0, 100)).is_empty(),
            "the sleeper still holds the key; the delayed task waits"
        );
        r.tick(at(t0, 1_000));
        let first = r.poll("q", 10, at(t0, 1_000)).pop().unwrap();
        assert_eq!(first.id, late);
        r.complete(late, first.lease_token, ok(), at(t0, 1_000))
            .unwrap();
        r.tick(at(t0, 2_000));
        let woken = r.poll("q", 10, at(t0, 2_000));
        assert_eq!(woken.len(), 1, "b still waits for a");
        assert_eq!((woken[0].id, woken[0].attempt), (a, 1));
        r.complete(a, woken[0].lease_token, ok(), at(t0, 2_100))
            .unwrap();
        assert_eq!(r.poll("q", 10, at(t0, 2_100))[0].id, b);
    }

    #[test]
    fn a_woken_task_is_not_expired_by_its_old_start_deadline() {
        let (mut s, t0) = sched(1);
        s.configure_queue(
            "q",
            QueueConfig {
                max_running: 1,
                lease_ms: 60_000,
                ..QueueConfig::default()
            },
        )
        .unwrap();
        let blocker = s.submit(req(), t0).unwrap().0.id;
        let id = s
            .submit(
                SubmitRequest {
                    start_deadline_ms: Some(1_000),
                    ..req()
                },
                t0,
            )
            .unwrap()
            .0
            .id;
        let first = s.poll("q", 1, t0).pop().unwrap();
        assert_eq!(first.id, blocker);
        s.complete(blocker, first.lease_token, ok(), t0).unwrap();
        let lease = s.poll("q", 1, t0).pop().unwrap();
        s.sleep(id, lease.lease_token, "wait", 100, t0).unwrap();
        let other = s.submit(req(), t0).unwrap().0.id;
        let busy = s.poll("q", 1, t0).pop().unwrap();
        assert_eq!(busy.id, other);
        s.tick(at(t0, 100)); // woken, but the only permit is taken
        assert_eq!(state(&s, id), TaskState::Queued);

        let mut db = Fake::default();
        db.apply(s.drain_changes());
        let mut r = db.restore(t0);
        r.tick(at(t0, 1_500));
        assert_eq!(
            r.get(id).unwrap().state,
            TaskState::Queued,
            "it started in time"
        );
        r.complete(other, busy.lease_token, ok(), at(t0, 1_500))
            .unwrap();
        assert_eq!(r.poll("q", 1, at(t0, 1_500))[0].id, id);
    }
}
