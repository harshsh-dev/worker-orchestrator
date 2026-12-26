#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::plan::{Graph, NodeStatus};
use crate::tests::persistence::Fake;
use crate::{
    BlockSpec, BlockState, Error, Event, Join, LeasedTask, OnFailure, Outcome, ParallelSpec,
    QueueConfig, Scheduler, Step, SubmitRequest, TaskId, TaskState,
};

fn block(name: &str) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        ..BlockSpec::default()
    })
}

fn compile(plan: &Step) -> Result<Graph, Error> {
    Graph::compile(plan, None)
}

fn par(steps: Vec<Step>, join: Join, on_failure: OnFailure) -> Step {
    Step::Parallel(ParallelSpec {
        steps,
        join,
        on_failure,
    })
}

fn idx(g: &Graph, names: &[usize]) -> Vec<String> {
    names.iter().map(|&i| g.blocks()[i].name.clone()).collect()
}

fn started(g: &mut Graph) -> Vec<String> {
    let a = g.advance();
    idx(g, &a.start)
}

// ---------- the pure plan state machine ----------

#[test]
fn sequence_runs_one_block_at_a_time() {
    let mut g = compile(&Step::Sequence(vec![block("a"), block("b"), block("c")])).unwrap();
    let a = g.advance();
    assert_eq!(idx(&g, &a.start), ["a"]);
    assert!(g.advance().start.is_empty(), "nothing new while a runs");
    g.block_finished(0, BlockState::Succeeded);
    assert_eq!(started(&mut g), ["b"]);
    g.block_finished(1, BlockState::Failed);
    let end = g.advance();
    assert_eq!(end.finished, Some(NodeStatus::Failed));
    assert_eq!(g.states()[2], BlockState::Skipped, "c never runs");
}

#[test]
fn parallel_all_starts_together_and_waits_for_every_branch() {
    let mut g = compile(&Step::Sequence(vec![
        par(vec![block("a"), block("b")], Join::All, OnFailure::FailFast),
        block("c"),
    ]))
    .unwrap();
    assert_eq!(started(&mut g), ["a", "b"]);
    g.block_finished(0, BlockState::Succeeded);
    assert!(g.advance().start.is_empty());
    g.block_finished(1, BlockState::Succeeded);
    assert_eq!(started(&mut g), ["c"]);
    g.block_finished(2, BlockState::Succeeded);
    assert_eq!(g.advance().finished, Some(NodeStatus::Succeeded));
}

#[test]
fn fail_fast_cancels_running_branches_and_skips_pending_ones() {
    let mut g = compile(&par(
        vec![block("a"), Step::Sequence(vec![block("b1"), block("b2")])],
        Join::All,
        OnFailure::FailFast,
    ))
    .unwrap();
    g.advance();
    g.block_finished(0, BlockState::Failed);
    let r = g.advance();
    assert_eq!(r.finished, Some(NodeStatus::Failed));
    assert_eq!(idx(&g, &r.cancel), ["b1"]);
    assert_eq!(g.states()[2], BlockState::Skipped);
}

#[test]
fn wait_all_lets_branches_finish_before_failing() {
    let mut g = compile(&par(
        vec![block("a"), Step::Sequence(vec![block("b1"), block("b2")])],
        Join::All,
        OnFailure::WaitAll,
    ))
    .unwrap();
    g.advance();
    g.block_finished(0, BlockState::Failed);
    let r = g.advance();
    assert_eq!(r.finished, None, "still waiting for branch b");
    assert!(r.cancel.is_empty());
    g.block_finished(1, BlockState::Succeeded);
    assert_eq!(started(&mut g), ["b2"], "the branch runs to its end");
    g.block_finished(2, BlockState::Succeeded);
    assert_eq!(g.advance().finished, Some(NodeStatus::Failed));
}

#[test]
fn any_takes_the_first_success_and_cancels_the_rest() {
    let mut g = compile(&par(
        vec![block("a"), block("b"), block("c")],
        Join::Any,
        OnFailure::FailFast,
    ))
    .unwrap();
    g.advance();
    g.block_finished(0, BlockState::Failed);
    assert_eq!(g.advance().finished, None, "one failure is fine for any");
    g.block_finished(2, BlockState::Succeeded);
    let r = g.advance();
    assert_eq!(r.finished, Some(NodeStatus::Succeeded));
    assert_eq!(idx(&g, &r.cancel), ["b"]);
}

#[test]
fn at_least_fails_once_the_quorum_is_out_of_reach() {
    let mut g = compile(&par(
        vec![block("a"), block("b"), block("c")],
        Join::AtLeast(2),
        OnFailure::FailFast,
    ))
    .unwrap();
    g.advance();
    g.block_finished(0, BlockState::Failed);
    assert_eq!(g.advance().finished, None);
    g.block_finished(1, BlockState::Failed);
    let r = g.advance();
    assert_eq!(r.finished, Some(NodeStatus::Failed));
    assert_eq!(idx(&g, &r.cancel), ["c"]);
}

#[test]
fn a_decided_group_never_flips() {
    // Outer any over an inner fail-fast group; a late success inside the decided inner
    // group must not count.
    let mut g = compile(&par(
        vec![
            par(vec![block("a"), block("b")], Join::All, OnFailure::FailFast),
            block("c"),
        ],
        Join::Any,
        OnFailure::FailFast,
    ))
    .unwrap();
    g.advance();
    g.block_finished(0, BlockState::Failed);
    let r = g.advance();
    assert_eq!(idx(&g, &r.cancel), ["b"]);
    assert_eq!(r.finished, None, "c can still win");
    // b's worker finished before it saw the cancel.
    g.block_finished(1, BlockState::Succeeded);
    assert_eq!(g.advance().finished, None, "inner group stays failed");
    g.block_finished(2, BlockState::Failed);
    assert_eq!(g.advance().finished, Some(NodeStatus::Failed));
}

#[test]
fn invalid_plans_are_rejected() {
    let bad = [
        Step::Sequence(vec![]),
        Step::Sequence(vec![block("a"), block("a")]),
        par(vec![block("a")], Join::AtLeast(2), OnFailure::FailFast),
        par(vec![block("a")], Join::AtLeast(0), OnFailure::FailFast),
        block("has space"),
    ];
    for plan in bad {
        assert!(matches!(compile(&plan), Err(Error::Invalid(_))), "{plan:?}");
    }
}

#[test]
fn plan_json_shape() {
    let plan: Step = serde_json::from_value(json!({
        "sequence": [
            {"block": {"name": "validate"}},
            {"parallel": {"steps": [{"block": {"name": "a", "queue": "q2"}}, {"block": {"name": "b"}}],
                          "join": {"at_least": 1}, "on_failure": "wait_all"}},
            {"block": {"name": "settle", "payload": {"x": 1}}}
        ]
    }))
    .unwrap();
    let g = compile(&plan).unwrap();
    assert_eq!(g.blocks().len(), 4);
    assert_eq!(g.blocks()[1].queue.as_deref(), Some("q2"));
}

// ---------- the scheduler running plans ----------

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    for q in ["q", "q2"] {
        s.configure_queue(
            q,
            QueueConfig {
                max_running: 10,
                lease_ms: 1_000,
                retry_backoff_ms: 100,
                max_attempts: 2,
                ..QueueConfig::default()
            },
        )
        .unwrap();
    }
    (s, Instant::now())
}

fn task(plan: Step) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({"account": "A1"}),
        plan: Some(plan),
        ..SubmitRequest::default()
    }
}

fn ok(v: Value) -> Outcome {
    Outcome::Success { result: v }
}

fn names(leased: &[LeasedTask]) -> Vec<&str> {
    leased
        .iter()
        .map(|t| t.block.as_deref().unwrap_or(""))
        .collect()
}

#[test]
fn blocks_run_on_their_queues_and_see_earlier_results() {
    let (mut s, now) = sched();
    let plan = Step::Sequence(vec![
        block("a"),
        Step::Block(BlockSpec {
            name: "b".into(),
            queue: Some("q2".into()),
            payload: json!({"step": "b"}),
            ..BlockSpec::default()
        }),
    ]);
    let (view, created) = s.submit(task(plan), now).unwrap();
    assert!(created);
    assert_eq!(view.state, TaskState::Running);
    let blocks = view.blocks.unwrap();
    assert_eq!(
        (blocks[0].state, blocks[1].state),
        (BlockState::Active, BlockState::Pending)
    );

    let a = s.poll("q", 10, now);
    assert_eq!(names(&a), ["a"]);
    assert_eq!(a[0].parent_id, Some(view.id));
    assert_eq!(a[0].task_payload, json!({"account": "A1"}));
    assert!(s.poll("q2", 10, now).is_empty(), "b waits for a");
    s.complete(a[0].id, a[0].lease_token, ok(json!(1)), now)
        .unwrap();

    let b = s.poll("q2", 10, now);
    assert_eq!(names(&b), ["b"]);
    assert_eq!(b[0].payload, json!({"step": "b"}));
    assert_eq!(b[0].results.get("a"), Some(&json!(1)));
    s.complete(b[0].id, b[0].lease_token, ok(json!(2)), now)
        .unwrap();

    let done = s.get(view.id).unwrap();
    assert_eq!(done.state, TaskState::Succeeded);
    assert_eq!(done.result, Some(json!({"a": 1, "b": 2})));
    assert!(s.drain_events().iter().any(|e| matches!(e,
        Event::TaskFinished { id, state: TaskState::Succeeded, .. } if *id == view.id)));
}

#[test]
fn a_block_uses_its_retries_before_failing_the_task() {
    let (mut s, now) = sched();
    let plan = par(
        vec![block("a"), block("b"), block("c")],
        Join::All,
        OnFailure::FailFast,
    );
    let id = s.submit(task(plan), now).unwrap().0.id;
    let leased = s.poll("q", 2, now); // c stays queued
    let fail = Outcome::Failure {
        error: "boom".into(),
        retryable: true,
    };
    s.complete(leased[0].id, leased[0].lease_token, fail.clone(), now)
        .unwrap();
    assert_eq!(
        s.get(id).unwrap().state,
        TaskState::Running,
        "a is retried first"
    );

    let later = now + Duration::from_millis(200);
    s.tick(later);
    // A retry keeps its place in arrival order, so a runs again before c.
    let a2 = s.poll("q", 1, later);
    assert_eq!((names(&a2)[0], a2[0].attempt), ("a", 2));
    let c = s.poll("q", 1, later);
    assert_eq!(names(&c), ["c"]);
    s.complete(a2[0].id, a2[0].lease_token, fail, later)
        .unwrap();

    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert_eq!(view.error.as_deref(), Some("block a failed: boom"));
    // b and c were running: their workers are told to stop.
    for run in [&leased[1], &c[0]] {
        let hb = s.heartbeat(run.id, run.lease_token, later).unwrap();
        assert!(hb.cancel_requested);
    }
}

#[test]
fn cancelling_a_task_cancels_its_blocks() {
    let (mut s, now) = sched();
    let plan = Step::Sequence(vec![
        par(vec![block("a"), block("b")], Join::All, OnFailure::FailFast),
        block("c"),
    ]);
    let id = s.submit(task(plan), now).unwrap().0.id;
    let a = s.poll("q", 1, now); // b stays queued
    let view = s.cancel(id, now).unwrap();
    assert_eq!(view.state, TaskState::Cancelled);
    let states: Vec<_> = view.blocks.unwrap().iter().map(|b| b.state).collect();
    assert_eq!(
        states,
        [
            BlockState::Active,
            BlockState::Cancelled,
            BlockState::Skipped
        ]
    );
    assert!(
        s.heartbeat(a[0].id, a[0].lease_token, now)
            .unwrap()
            .cancel_requested
    );
    // The worker stops; the block ends cancelled and the task stays cancelled.
    let stop = Outcome::Failure {
        error: "cancelled".into(),
        retryable: false,
    };
    s.complete(a[0].id, a[0].lease_token, stop, now).unwrap();
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Cancelled);
    assert_eq!(view.blocks.unwrap()[0].state, BlockState::Cancelled);
}

#[test]
fn submitting_twice_with_one_idempotency_key_returns_the_same_task() {
    let (mut s, now) = sched();
    let req = SubmitRequest {
        idempotency_key: Some("order-7".into()),
        ..task(block("a"))
    };
    let (first, c1) = s.submit(req.clone(), now).unwrap();
    let (second, c2) = s.submit(req, now).unwrap();
    assert!(c1 && !c2);
    assert_eq!(first.id, second.id);
    assert_eq!(s.poll("q", 10, now).len(), 1, "one block, not two");
}

// ---------- sub-blocks: checkpoints, fencing, resume ----------

#[test]
fn checkpoints_are_fenced_by_the_lease_and_resume_the_next_attempt() {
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
    let first = s.poll("q", 1, now).pop().unwrap();
    assert!(first.checkpoints.is_empty());
    let ack = s
        .checkpoint(id, first.lease_token, "reserve", json!({"hold": 9}), now)
        .unwrap();
    assert!(ack.recorded);
    let again = s
        .checkpoint(id, first.lease_token, "reserve", json!("other"), now)
        .unwrap();
    assert!(
        !again.recorded,
        "a repeated checkpoint keeps the first output"
    );

    // The worker stalls past its lease; the task is leased again.
    let later = now + Duration::from_millis(1_100);
    s.tick(later);
    let second = s.poll("q", 1, later).pop().unwrap();
    assert_eq!(second.attempt, 2);
    assert!(second.lease_token > first.lease_token);
    assert_eq!(second.checkpoints.len(), 1);
    assert_eq!(second.checkpoints[0].output, json!({"hold": 9}));

    // The stale worker wakes up: every write it tries is fenced off.
    assert_eq!(
        s.checkpoint(id, first.lease_token, "debit", json!(1), later),
        Err(Error::LeaseLost(id))
    );
    assert_eq!(
        s.complete(id, first.lease_token, ok(json!("late")), later)
            .map(|v| v.state),
        Err(Error::LeaseLost(id))
    );

    s.checkpoint(id, second.lease_token, "debit", json!(1), later)
        .unwrap();
    let done = s
        .complete(id, second.lease_token, ok(json!("done")), later)
        .unwrap();
    assert_eq!(done.state, TaskState::Succeeded);
    let cps: Vec<_> = done
        .checkpoints
        .iter()
        .map(|c| (c.name.as_str(), c.attempt))
        .collect();
    assert_eq!(cps, [("reserve", 1), ("debit", 2)]);
}

#[test]
fn a_checkpoint_extends_the_lease() {
    let (mut s, now) = sched();
    let id = s.submit(task(block("a")), now).unwrap().0.id;
    let run = s.poll("q", 1, now).pop().unwrap();
    let t = now + Duration::from_millis(900);
    s.checkpoint(run.id, run.lease_token, "x", Value::Null, t)
        .unwrap();
    s.tick(now + Duration::from_millis(1_500));
    assert_eq!(s.get(id).unwrap().state, TaskState::Running);
    assert_eq!(
        s.get(run.id).unwrap().state,
        TaskState::Running,
        "lease was extended"
    );
}

#[test]
fn a_task_resumes_mid_block_after_an_orchestrator_restart() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let plan = Step::Sequence(vec![block("a"), block("b"), block("c")]);
    let id = s.submit(task(plan), now).unwrap().0.id;
    let a = s.poll("q", 1, now).pop().unwrap();
    s.complete(a.id, a.lease_token, ok(json!("A")), now)
        .unwrap();
    let b = s.poll("q", 1, now).pop().unwrap();
    s.checkpoint(b.id, b.lease_token, "step-1", json!(1), now)
        .unwrap();
    db.apply(s.drain_changes());
    assert_eq!(db.graphs.len(), 1);
    drop(s); // crash

    let mut r = db.restore(now);
    let view = r.get(id).unwrap();
    let states: Vec<_> = view.blocks.unwrap().iter().map(|b| b.state).collect();
    assert_eq!(
        states,
        [
            BlockState::Succeeded,
            BlockState::Active,
            BlockState::Pending
        ]
    );

    // b's worker died with the old node; its lease runs out and b resumes elsewhere.
    let later = now + Duration::from_millis(1_100);
    r.tick(later);
    let b2 = r.poll("q", 1, later).pop().unwrap();
    assert_eq!((b2.block.as_deref(), b2.attempt), (Some("b"), 2));
    assert_eq!(b2.checkpoints[0].name, "step-1");
    assert_eq!(b2.results.get("a"), Some(&json!("A")));
    r.complete(b2.id, b2.lease_token, ok(json!("B")), later)
        .unwrap();
    let c = r.poll("q", 1, later).pop().unwrap();
    r.complete(c.id, c.lease_token, ok(json!("C")), later)
        .unwrap();
    assert_eq!(r.get(id).unwrap().state, TaskState::Succeeded);
    db.apply(r.drain_changes());
    assert_eq!(db.graphs[&id].state, TaskState::Succeeded);
}

#[test]
fn finished_tasks_are_forgotten_after_retention() {
    let (mut s, now) = sched();
    let id: TaskId = s.submit(task(block("a")), now).unwrap().0.id;
    let a = s.poll("q", 1, now).pop().unwrap();
    s.complete(a.id, a.lease_token, ok(Value::Null), now)
        .unwrap();
    s.tick(now + Duration::from_secs(61));
    assert!(s.get(id).is_none());
    assert_eq!(s.graph_count(), 0);
    assert!(
        s.drain_changes()
            .iter()
            .any(|c| matches!(c, crate::Change::DeleteGraph(g) if *g == id))
    );
}

// ---------- task-level concurrency keys ----------

fn keyed_task(key: &str) -> SubmitRequest {
    SubmitRequest {
        concurrency_key: Some(key.into()),
        ..task(Step::sequence([block("a"), block("b")]))
    }
}

fn run_all(s: &mut Scheduler, now: Instant) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        let leased = s.poll("q", 100, now);
        if leased.is_empty() {
            return seen;
        }
        for t in leased {
            seen.push(format!(
                "{}:{}",
                t.parent_id.unwrap(),
                t.block.clone().unwrap()
            ));
            s.complete(t.id, t.lease_token, ok(Value::Null), now)
                .unwrap();
        }
    }
}

#[test]
fn a_task_key_is_held_from_the_first_block_to_the_last() {
    let (mut s, now) = sched();
    let t1 = s.submit(keyed_task("acct-1"), now).unwrap().0;
    let t2 = s.submit(keyed_task("acct-1"), now).unwrap().0;
    let other = s.submit(keyed_task("acct-2"), now).unwrap().0;
    assert_eq!(t1.state, TaskState::Running);
    assert_eq!(
        t2.state,
        TaskState::Queued,
        "same key waits for the whole of t1"
    );
    assert_eq!(
        other.state,
        TaskState::Running,
        "other keys run in parallel"
    );
    let waiting = |s: &Scheduler| s.queue_stats().iter().map(|q| q.key_blocked).sum::<usize>();
    assert_eq!(waiting(&s), 1, "t2 shows up as waiting");

    // a of t1 and a of `other` run; b of t1 runs before anything of t2.
    let order = run_all(&mut s, now);
    let pos = |id: TaskId, b: &str| {
        order
            .iter()
            .position(|x| *x == format!("{id}:{b}"))
            .unwrap()
    };
    assert!(pos(t1.id, "b") < pos(t2.id, "a"), "{order:?}");
    assert_eq!(waiting(&s), 0);
    for id in [t1.id, t2.id, other.id] {
        assert_eq!(s.get(id).unwrap().state, TaskState::Succeeded);
    }
}

#[test]
fn a_waiting_keyed_task_can_be_cancelled() {
    let (mut s, now) = sched();
    let t1 = s.submit(keyed_task("k"), now).unwrap().0;
    let t2 = s.submit(keyed_task("k"), now).unwrap().0;
    let t3 = s.submit(keyed_task("k"), now).unwrap().0;
    assert_eq!(s.cancel(t2.id, now).unwrap().state, TaskState::Cancelled);
    run_all(&mut s, now);
    assert_eq!(s.get(t1.id).unwrap().state, TaskState::Succeeded);
    assert_eq!(
        s.get(t3.id).unwrap().state,
        TaskState::Succeeded,
        "t3 skips the cancelled t2"
    );
}

#[test]
fn keyed_tasks_keep_their_order_across_a_restart() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let t1 = s.submit(keyed_task("k"), now).unwrap().0;
    let t2 = s.submit(keyed_task("k"), now).unwrap().0;
    let a = s.poll("q", 1, now).pop().unwrap();
    db.apply(s.drain_changes());
    drop(s);

    let mut r = db.restore(now);
    assert_eq!(r.get(t1.id).unwrap().state, TaskState::Running);
    assert_eq!(r.get(t2.id).unwrap().state, TaskState::Queued);
    r.complete(a.id, a.lease_token, ok(Value::Null), now)
        .unwrap();
    let order = run_all(&mut r, now);
    assert_eq!(
        order,
        [
            format!("{}:b", t1.id),
            format!("{}:a", t2.id),
            format!("{}:b", t2.id)
        ]
    );
}

#[test]
fn started_tasks_finish_ahead_of_newer_ones() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 1,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let now = Instant::now();
    let g = s
        .submit(task(Step::sequence([block("a"), block("b")])), now)
        .unwrap()
        .0;
    let a = s.poll("q", 1, now).pop().unwrap();
    // A burst of new work arrives while a runs.
    for _ in 0..3 {
        s.submit(
            SubmitRequest {
                queue: "q".into(),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap();
    }
    s.complete(a.id, a.lease_token, ok(Value::Null), now)
        .unwrap();
    let next = s.poll("q", 1, now).pop().unwrap();
    assert_eq!(
        (next.parent_id, next.block.as_deref()),
        (Some(g.id), Some("b")),
        "b keeps its task's place in line"
    );
}

/// A queue under sustained overload (about 115% of its limit for 200 ticks) receiving
/// plain tasks and 4-block tasks, simulated in ticks (every execution takes one tick).
/// Compares blocks keeping their task's place in line with chaining each next step as a
/// fresh task, which is what a client does without plans (and what this scheduler did
/// at first).
#[test]
fn keeping_place_in_line_shortens_multi_block_tasks_under_load() {
    const LIMIT: usize = 7;
    const STEPS: usize = 4;
    const TICKS: u64 = 200;

    /// Returns (median multi-block latency, median plain latency) in ticks.
    fn simulate(native: bool) -> (u64, u64) {
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(3_600));
        s.configure_queue(
            "q",
            QueueConfig {
                max_running: LIMIT as u32,
                ..QueueConfig::default()
            },
        )
        .unwrap();
        let t0 = Instant::now();
        let plain = |s: &mut Scheduler, now: Instant| {
            s.submit(
                SubmitRequest {
                    queue: "q".into(),
                    ..SubmitRequest::default()
                },
                now,
            )
            .unwrap()
            .0
            .id
        };
        let mut submitted: HashMap<TaskId, u64> = HashMap::new(); // task -> tick
        let mut plain_ids = Vec::new();
        let mut graph_ids = Vec::new();
        let mut run_owner: HashMap<TaskId, (TaskId, usize)> = HashMap::new(); // chained step -> (first id, step)
        let mut lat_graph = Vec::new();
        let mut lat_plain = Vec::new();
        for tick in 0..10_000u64 {
            let now = t0 + Duration::from_millis(tick);
            if tick < TICKS {
                // Offered: 4 plain + one 4-step task = 8 executions per tick, limit 7.
                for _ in 0..4 {
                    let id = plain(&mut s, now);
                    submitted.insert(id, tick);
                    plain_ids.push(id);
                }
                let id = if native {
                    let plan = Step::sequence((0..STEPS).map(|k| block(&format!("s{k}"))));
                    s.submit(task(plan), now).unwrap().0.id
                } else {
                    let id = plain(&mut s, now);
                    run_owner.insert(id, (id, 0));
                    id
                };
                submitted.insert(id, tick);
                graph_ids.push(id);
            }
            let leased = s.poll("q", LIMIT, now);
            if leased.is_empty() && tick >= TICKS {
                break;
            }
            for t in leased {
                s.complete(t.id, t.lease_token, ok(Value::Null), now)
                    .unwrap();
                if let Some(g) = t.parent_id {
                    if s.get(g).unwrap().state == TaskState::Succeeded {
                        lat_graph.push(tick - submitted[&g]);
                    }
                } else if let Some((first, step)) = run_owner.remove(&t.id) {
                    if step + 1 < STEPS {
                        let next = plain(&mut s, now);
                        run_owner.insert(next, (first, step + 1));
                    } else {
                        lat_graph.push(tick - submitted[&first]);
                    }
                } else {
                    lat_plain.push(tick - submitted[&t.id]);
                }
            }
        }
        assert_eq!(lat_graph.len(), graph_ids.len());
        assert_eq!(lat_plain.len(), plain_ids.len());
        lat_graph.sort_unstable();
        lat_plain.sort_unstable();
        (
            lat_graph[lat_graph.len() / 2],
            lat_plain[lat_plain.len() / 2],
        )
    }

    let (chained_graph, chained_plain) = simulate(false);
    let (native_graph, native_plain) = simulate(true);
    eprintln!(
        "median latency in ticks: 4-step tasks chained {chained_graph}, in line {native_graph}; \
         plain tasks with chaining {chained_plain}, with in-line blocks {native_plain}"
    );
    assert!(native_graph * 2 < chained_graph);
}

/// Two tasks of one key, each with parallel blocks x and y; both blocks of the first run.
fn two_keyed_parallel_tasks(join: Join) -> (Scheduler, Instant, [TaskId; 2], Vec<LeasedTask>) {
    let (mut s, now) = sched();
    let ids = [(); 2].map(|()| {
        let req = SubmitRequest {
            concurrency_key: Some("acct".into()),
            ..task(par(vec![block("x"), block("y")], join, OnFailure::FailFast))
        };
        s.submit(req, now).unwrap().0.id
    });
    let leased = s.poll("q", 10, now);
    assert_eq!(leased.len(), 2, "only the first task runs");
    assert!(leased.iter().all(|t| t.parent_id == Some(ids[0])));
    (s, now, ids, leased)
}

fn fatal() -> Outcome {
    Outcome::Failure {
        error: "no".into(),
        retryable: false,
    }
}

#[test]
fn a_decided_task_keeps_its_key_until_its_running_blocks_stop() {
    for (case, join, decided) in [
        ("fail fast", Join::All, TaskState::Failed),
        ("any", Join::Any, TaskState::Succeeded),
        ("cancel", Join::All, TaskState::Cancelled),
    ] {
        for restart in [false, true] {
            let (mut s, now, [t1, t2], leased) = two_keyed_parallel_tasks(join);
            let mut running = leased;
            match case {
                "cancel" => {
                    s.cancel(t1, now).unwrap();
                }
                _ => {
                    let x = running.remove(0);
                    let outcome = if case == "any" {
                        ok(Value::Null)
                    } else {
                        fatal()
                    };
                    s.complete(x.id, x.lease_token, outcome, now).unwrap();
                }
            }
            if restart {
                let mut db = Fake::default();
                db.apply(s.drain_changes());
                s = db.restore(now);
            }
            assert_eq!(s.get(t1).unwrap().state, decided, "{case}");
            for b in running {
                assert!(s.poll("q", 10, now).is_empty(), "{case}: key still held");
                assert_eq!(s.get(t2).unwrap().state, TaskState::Queued, "{case}");
                s.complete(b.id, b.lease_token, fatal(), now).unwrap();
            }
            let next = s.poll("q", 10, now);
            assert_eq!(next.len(), 2, "{case}: key released once");
            assert!(next.iter().all(|t| t.parent_id == Some(t2)), "{case}");
        }
    }
}

#[test]
fn a_dead_worker_does_not_hold_a_decided_tasks_key_forever() {
    let (mut s, now, [t1, t2], _) = two_keyed_parallel_tasks(Join::All);
    s.cancel(t1, now).unwrap();
    s.tick(now + Duration::from_millis(500));
    assert_eq!(s.get(t2).unwrap().state, TaskState::Queued);
    s.tick(now + Duration::from_millis(1_100)); // the leases expire
    assert_eq!(s.get(t2).unwrap().state, TaskState::Running);
}

#[test]
fn retention_does_not_forget_a_task_that_still_holds_its_key() {
    let (mut s, now, [t1, t2], leased) = two_keyed_parallel_tasks(Join::All);
    s.cancel(t1, now).unwrap();
    // The workers keep their leases alive for longer than the 60 s retention.
    let mut at = now;
    for _ in 0..130 {
        at += Duration::from_millis(500);
        for b in &leased {
            s.heartbeat(b.id, b.lease_token, at).unwrap();
        }
        s.tick(at);
    }
    assert!(s.get(t1).is_some());
    for b in &leased {
        s.complete(b.id, b.lease_token, fatal(), at).unwrap();
    }
    assert_eq!(s.get(t2).unwrap().state, TaskState::Running);
    s.tick(at + Duration::from_secs(61));
    assert!(s.get(t1).is_none(), "forgotten once the key is free");
}

/// A task holding key `k` and one waiting for it with a 500 ms start deadline.
fn waiting_with_deadline() -> (Scheduler, Instant, TaskId, TaskId) {
    let (mut s, now) = sched();
    let t1 = s.submit(keyed_task("k"), now).unwrap().0.id;
    let req = SubmitRequest {
        start_deadline_ms: Some(500),
        ..keyed_task("k")
    };
    let t2 = s.submit(req, now).unwrap().0.id;
    (s, now, t1, t2)
}

fn assert_expired(s: &Scheduler, id: TaskId) {
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::Expired);
    assert_eq!(v.error.as_deref(), Some("start deadline passed"));
    let blocks = v.blocks.unwrap();
    assert!(blocks.iter().all(|b| b.state == BlockState::Skipped));
}

#[test]
fn a_task_waiting_for_its_key_expires_at_its_start_deadline() {
    for restart in [false, true] {
        let (mut s, now, t1, t2) = waiting_with_deadline();
        let t3 = s.submit(keyed_task("k"), now).unwrap().0.id;
        if restart {
            let mut db = Fake::default();
            db.apply(s.drain_changes());
            s = db.restore(now);
        }
        s.tick(now + Duration::from_millis(400));
        assert_eq!(s.get(t2).unwrap().state, TaskState::Queued);
        s.drain_events();
        let late = now + Duration::from_millis(600);
        s.tick(late);
        assert_expired(&s, t2);
        let finished = |e: &Event| matches!(e, Event::TaskFinished { id, state: TaskState::Expired, .. } if *id == t2);
        assert_eq!(s.drain_events().iter().filter(|e| finished(e)).count(), 1);
        assert_eq!(
            s.get(t3).unwrap().state,
            TaskState::Queued,
            "t1 has the key"
        );
        run_all(&mut s, late);
        for id in [t1, t3] {
            assert_eq!(s.get(id).unwrap().state, TaskState::Succeeded);
        }
        assert_expired(&s, t2);
    }
}

#[test]
fn a_key_freed_after_the_deadline_does_not_start_the_late_task() {
    // The key is freed before any tick notices the deadline.
    let (mut s, now, t1, t2) = waiting_with_deadline();
    let t3 = s.submit(keyed_task("k"), now).unwrap().0.id;
    run_all(&mut s, now + Duration::from_millis(600));
    assert_eq!(s.get(t1).unwrap().state, TaskState::Succeeded);
    assert_expired(&s, t2);
    assert_eq!(s.get(t3).unwrap().state, TaskState::Succeeded);

    // Everything was down while the deadline passed.
    let (mut s, now, t1, t2) = waiting_with_deadline();
    let mut db = Fake::default();
    db.apply(s.drain_changes());
    let saved = db.graphs.get_mut(&t2).unwrap();
    saved.start_deadline_ms = saved.start_deadline_ms.map(|ms| ms - 5_000);
    let r = db.restore(now);
    assert_eq!(r.get(t1).unwrap().state, TaskState::Running);
    assert_expired(&r, t2);
}

#[test]
fn a_task_that_got_its_key_in_time_is_not_expired() {
    let (mut s, now, _, t2) = waiting_with_deadline();
    run_all(&mut s, now + Duration::from_millis(100));
    s.tick(now + Duration::from_millis(600));
    assert_eq!(s.get(t2).unwrap().state, TaskState::Succeeded);
}

#[test]
fn a_block_created_again_after_a_crash_keeps_its_id() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let plan = Step::sequence([
        block("a"),
        Step::parallel([block("b"), block("c")]),
        block("d"),
    ]);
    let id = s.submit(task(plan), now).unwrap().0.id;
    let a = s.poll("q", 1, now).pop().unwrap();
    db.apply(s.drain_changes());

    // a completes and workers start b and c, but the crash comes before the commit.
    let finish_a = |s: &mut Scheduler| {
        s.complete(a.id, a.lease_token, ok(Value::Null), now)
            .unwrap();
        s.poll("q", 10, now)
    };
    let lost = finish_a(&mut s);
    drop(s);
    // Lease tokens restart from the clock, so a restart takes at least a millisecond.
    std::thread::sleep(Duration::from_millis(5));
    let mut r = db.restore(now);
    let again = finish_a(&mut r);
    let ids = |l: &[LeasedTask]| l.iter().map(|t| t.id).collect::<Vec<_>>();
    assert_eq!(names(&lost), ["b", "c"]);
    assert_eq!(ids(&lost), ids(&again), "same idempotency keys");

    // The worker of the lost execution is fenced off, even though the id is the same.
    let stale = r.complete(lost[0].id, lost[0].lease_token, ok(Value::Null), now);
    assert_eq!(stale.unwrap_err(), Error::LeaseLost(lost[0].id));

    let mut all = vec![id, a.id, lost[0].id, lost[1].id];
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 4);
}

#[test]
fn finished_tasks_stay_queryable_and_stored_in_full_after_compaction() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let step = Step::Block(BlockSpec {
        name: "a".into(),
        payload: json!({"in": 1}),
        ..BlockSpec::default()
    });
    let req = SubmitRequest {
        payload: json!({"order": 7}),
        idempotency_key: Some("once".into()),
        ..task(Step::sequence([step, block("b")]))
    };
    let id = s.submit(req.clone(), now).unwrap().0.id;
    db.apply(s.drain_changes());
    let mut runs = Vec::new();
    for _ in 0..2 {
        let b = s.poll("q", 1, now).pop().unwrap();
        assert_eq!(b.task_payload, json!({"order": 7}));
        s.complete(b.id, b.lease_token, ok(json!({"out": 2})), now)
            .unwrap();
        runs.push(b.id);
    }
    let before: Vec<_> = [id, runs[0], runs[1]].map(|i| s.get(i).unwrap()).into();
    db.apply(s.drain_changes()); // compacts
    let stored = db.graphs[&id].clone();
    assert_eq!(stored.payload, json!({"order": 7}));
    assert_eq!(stored.state, TaskState::Succeeded);

    // Late calls change neither the views nor the stored record.
    s.cancel(id, now).unwrap();
    s.cancel(runs[0], now).unwrap();
    assert!(!s.submit(req.clone(), now).unwrap().1, "deduplicated");
    db.apply(s.drain_changes());
    assert_eq!(db.graphs[&id], stored);

    // The full record still restores, twice in a row.
    let mut r = db.restore(now);
    db.apply(r.drain_changes());
    let mut r = db.restore(now);
    assert!(!r.submit(req, now).unwrap().1, "deduplicated");
    for s in [&s, &r] {
        let after: Vec<_> = [id, runs[0], runs[1]].map(|i| s.get(i).unwrap()).into();
        assert_eq!(after, before);
    }
}

#[test]
fn a_decided_task_with_a_running_block_is_stored_in_full_when_it_stops() {
    let (mut s, now, [t1, _], leased) = two_keyed_parallel_tasks(Join::All);
    let mut db = Fake::default();
    s.cancel(t1, now).unwrap();
    db.apply(s.drain_changes());
    for b in leased {
        s.complete(b.id, b.lease_token, fatal(), now).unwrap();
    }
    db.apply(s.drain_changes());
    let g = &db.graphs[&t1];
    assert!(g.block_states.iter().all(|b| *b == BlockState::Cancelled));
    assert!(matches!(&g.plan, Step::Parallel(p) if p.steps.len() == 2));
}

#[test]
fn events_name_the_workflow_the_block_and_the_attempt() {
    let (mut s, now) = sched();
    let id = s
        .submit(task(Step::sequence([block("a")])), now)
        .unwrap()
        .0
        .id;
    let a = s.poll("q", 1, now + Duration::from_millis(40)).remove(0);
    assert_eq!(a.queue_wait_ms, 40);
    s.complete(a.id, a.lease_token, fatal(), now).unwrap();
    let mut seen = Vec::new();
    for e in s.drain_events() {
        match e {
            Event::Submitted { run, .. } => seen.push(("submitted", run)),
            Event::Finished { run, error, .. } => {
                assert!(error.is_some());
                seen.push(("finished", run));
            }
            _ => {}
        }
    }
    let kinds: Vec<_> = seen.iter().map(|(k, r)| (*k, r.attempt)).collect();
    assert_eq!(kinds, [("submitted", 0), ("finished", 1)]);
    for (_, run) in seen {
        assert_eq!(
            (run.workflow_id, run.id, run.block.as_deref()),
            (id, a.id, Some("a"))
        );
    }
}

// ---------- on_failure ----------

/// `reserve`, then `charge` and `email` together; `refund`, then `alert` if that fails.
fn with_cleanup() -> SubmitRequest {
    SubmitRequest {
        on_failure: Some(Step::sequence([block("refund"), block("alert")])),
        concurrency_key: Some("k".into()),
        ..task(Step::sequence([
            block("reserve"),
            Step::parallel([block("charge"), block("email")]),
        ]))
    }
}

fn states(s: &Scheduler, id: TaskId) -> Vec<(String, BlockState)> {
    let blocks = s.get(id).unwrap().blocks.unwrap();
    blocks.into_iter().map(|b| (b.name, b.state)).collect()
}

#[test]
fn failure_steps_wait_until_every_block_has_stopped() {
    let (mut s, now) = sched();
    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    let (next, _) = s.submit(with_cleanup(), now).unwrap();
    let reserve = s.poll("q", 10, now).remove(0);
    s.complete(reserve.id, reserve.lease_token, ok(json!("r1")), now)
        .unwrap();
    let both = s.poll("q", 10, now);
    assert_eq!(names(&both), ["charge", "email"]);
    let (charge, email) = (&both[0], &both[1]);
    s.checkpoint(charge.id, charge.lease_token, "card", json!("tx-9"), now)
        .unwrap();
    s.complete(charge.id, charge.lease_token, fatal(), now)
        .unwrap();

    // The email still runs on its worker: no refund yet, and the task is not over.
    assert!(s.poll("q", 10, now).is_empty());
    let view = s.get(t.id).unwrap();
    assert_eq!(view.state, TaskState::Running);
    assert!(view.error.unwrap().starts_with("block charge failed"));
    let ack = s.heartbeat(email.id, email.lease_token, now).unwrap();
    assert!(ack.cancel_requested);
    // It was too late to cancel it, and its result is not lost.
    s.complete(email.id, email.lease_token, ok(json!("sent")), now)
        .unwrap();

    let refund = s.poll("q", 10, now);
    assert_eq!(names(&refund), ["refund"]);
    assert_eq!(refund[0].results["reserve"], json!("r1"));
    assert_eq!(refund[0].results["email"], json!("sent"));
    let failure = refund[0].failure.clone().unwrap();
    assert!(!failure.cancelled);
    assert!(failure.error.unwrap().starts_with("block charge failed"));
    assert_eq!(failure.blocks.len(), 1);
    let failed = &failure.blocks[0];
    assert_eq!((failed.name.as_str(), failed.attempts), ("charge", 1));
    assert_eq!(
        (failed.state, failed.run_id),
        (BlockState::Failed, charge.id)
    );
    assert_eq!(failed.checkpoints[0].output, json!("tx-9"));

    s.complete(refund[0].id, refund[0].lease_token, ok(json!("ok")), now)
        .unwrap();
    let alert = s.poll("q", 10, now);
    assert_eq!(names(&alert), ["alert"], "the key is still held");
    s.complete(alert[0].id, alert[0].lease_token, ok(Value::Null), now)
        .unwrap();
    let view = s.get(t.id).unwrap();
    assert_eq!(view.state, TaskState::Failed, "undone is still failed");
    assert!(!view.error.unwrap().contains("on_failure"));
    assert_eq!(view.result.unwrap()["refund"], json!("ok"));
    // Only now may the next task of the key start.
    let after = s.poll("q", 10, now);
    assert_eq!(after[0].parent_id, Some(next.id));
}

#[test]
fn failure_steps_are_skipped_after_a_success() {
    let (mut s, now) = sched();
    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    assert_eq!(run_all(&mut s, now).len(), 3);
    assert_eq!(s.get(t.id).unwrap().state, TaskState::Succeeded);
    assert_eq!(states(&s, t.id)[3].1, BlockState::Skipped);
    assert_eq!(states(&s, t.id)[4].1, BlockState::Skipped);
}

#[test]
fn a_cancelled_task_cleans_up_only_if_it_had_begun() {
    let (mut s, now) = sched();
    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    assert_eq!(s.cancel(t.id, now).unwrap().state, TaskState::Cancelled);
    assert!(s.poll("q", 10, now).is_empty(), "no worker did anything");

    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    let (waiting, _) = s.submit(with_cleanup(), now).unwrap();
    let reserve = s.poll("q", 10, now).remove(0);
    assert_eq!(s.cancel(t.id, now).unwrap().state, TaskState::Running);
    // Another task of the key, which only waits, ends at once.
    let v = s.cancel(waiting.id, now).unwrap();
    assert_eq!(v.state, TaskState::Cancelled);
    s.complete(reserve.id, reserve.lease_token, fatal(), now)
        .unwrap();
    let refund = s.poll("q", 10, now).remove(0);
    let failure = refund.failure.clone().unwrap();
    assert!(failure.cancelled && failure.error.is_none());
    assert_eq!(failure.blocks[0].state, BlockState::Cancelled);
    // Cancelling again does not stop the cleanup.
    assert_eq!(s.cancel(t.id, now).unwrap().state, TaskState::Running);
    let ack = s.heartbeat(refund.id, refund.lease_token, now).unwrap();
    assert!(!ack.cancel_requested);
    s.complete(refund.id, refund.lease_token, ok(Value::Null), now)
        .unwrap();
    assert_eq!(run_all(&mut s, now).len(), 1, "only the alert is left");
    assert_eq!(s.get(t.id).unwrap().state, TaskState::Cancelled);
}

#[test]
fn a_dead_worker_delays_the_failure_steps_until_its_lease_ends() {
    let (mut s, now) = sched();
    s.submit(with_cleanup(), now).unwrap();
    let reserve = s.poll("q", 10, now).remove(0);
    s.complete(reserve.id, reserve.lease_token, ok(Value::Null), now)
        .unwrap();
    let both = s.poll("q", 10, now);
    s.complete(both[0].id, both[0].lease_token, fatal(), now)
        .unwrap();
    assert!(s.poll("q", 10, now).is_empty());
    let later = now + Duration::from_secs(3600);
    s.tick(later);
    assert_eq!(names(&s.poll("q", 10, later)), ["refund"]);
}

#[test]
fn a_failure_step_retries_and_its_own_failure_is_reported() {
    let (mut s, now) = sched();
    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    let reserve = s.poll("q", 10, now).remove(0);
    s.complete(reserve.id, reserve.lease_token, fatal(), now)
        .unwrap();
    let refund = s.poll("q", 10, now).remove(0);
    let again = Outcome::Failure {
        error: "bank is down".into(),
        retryable: true,
    };
    s.complete(refund.id, refund.lease_token, again, now)
        .unwrap();
    assert_eq!(s.get(t.id).unwrap().state, TaskState::Running);
    let later = now + Duration::from_secs(60);
    s.tick(later);
    let refund = s.poll("q", 10, later).remove(0);
    assert_eq!(refund.attempt, 2);
    assert!(refund.failure.is_some());
    s.complete(refund.id, refund.lease_token, fatal(), later)
        .unwrap();
    let view = s.get(t.id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    let error = view.error.unwrap();
    assert!(error.starts_with("block reserve failed"), "{error}");
    assert!(
        error.contains("; on_failure: block refund failed"),
        "{error}"
    );
    assert_eq!(states(&s, t.id)[4].1, BlockState::Skipped);
}

/// Restarts after every step. Nothing may be lost, repeated or started too early.
#[test]
fn failure_steps_survive_a_restart_at_any_point() {
    let (mut s, now) = sched();
    let mut store = Fake::default();
    let (t, _) = s.submit(with_cleanup(), now).unwrap();
    let mut ran = Vec::new();
    let mut running = Vec::<LeasedTask>::new();
    for _ in 0..20 {
        store.apply(s.drain_changes());
        s = store.restore(now);
        running.extend(s.poll("q", 10, now));
        store.apply(s.drain_changes());
        s = store.restore(now);
        if running.is_empty() {
            break;
        }
        // The charge fails while the email still runs.
        running.sort_by_key(|l| l.block.clone());
        let l = running.remove(0);
        let name = l.block.clone().unwrap();
        if name == "refund" {
            assert_eq!(ran, ["reserve", "charge", "email"]);
            let failure = l.failure.clone().unwrap();
            assert_eq!(failure.blocks[0].name, "charge");
            assert!(failure.error.is_some());
        }
        let outcome = if name == "charge" {
            fatal()
        } else {
            ok(json!(name))
        };
        s.complete(l.id, l.lease_token, outcome, now).unwrap();
        ran.push(name);
    }
    assert_eq!(ran, ["reserve", "charge", "email", "refund", "alert"]);
    let view = s.get(t.id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert_eq!(view.result.unwrap()["alert"], json!("alert"));
}

#[test]
fn a_failed_block_is_kept_while_the_failure_steps_may_ask_for_it() {
    let (mut s, now) = sched();
    s.submit(with_cleanup(), now).unwrap();
    let reserve = s.poll("q", 10, now).remove(0);
    s.checkpoint(reserve.id, reserve.lease_token, "hold", json!(7), now)
        .unwrap();
    s.complete(reserve.id, reserve.lease_token, fatal(), now)
        .unwrap();
    // No worker takes the refund for a very long time.
    let later = now + Duration::from_secs(1_000_000);
    s.tick(later);
    let refund = s.poll("q", 10, later).remove(0);
    let failure = refund.failure.unwrap();
    assert_eq!(failure.blocks[0].checkpoints[0].output, json!(7));
    s.complete(refund.id, refund.lease_token, fatal(), later)
        .unwrap();
    let end = later + Duration::from_secs(1_000_000);
    s.tick(end);
    s.tick(end + Duration::from_secs(1_000_000));
    assert_eq!((s.task_count(), s.graph_count()), (0, 0), "nothing leaks");
}

#[test]
fn invalid_failure_steps_are_rejected() {
    let (mut s, now) = sched();
    let mut refused = |r: SubmitRequest| {
        assert!(matches!(s.submit(r, now), Err(Error::Invalid(_))));
    };
    refused(SubmitRequest {
        plan: None,
        ..with_cleanup()
    });
    for steps in [block("charge"), Step::sequence([]), block("no spaces")] {
        refused(SubmitRequest {
            on_failure: Some(steps),
            ..with_cleanup()
        });
    }
    refused(SubmitRequest {
        on_failure: Some(Step::Block(BlockSpec {
            name: "x".into(),
            payload: json!("\0"),
            ..BlockSpec::default()
        })),
        ..with_cleanup()
    });
}

#[test]
fn idempotency_key_of_a_task_with_a_plan_outlives_it() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let now = Instant::now();
    let r = SubmitRequest {
        queue: "q".into(),
        plan: Some(Step::Sequence(vec![block("a")])),
        idempotency_key: Some("order-7".into()),
        ..SubmitRequest::default()
    };
    let id = s.submit(r.clone(), now).unwrap().0.id;
    let t = s.poll("q", 1, now).pop().unwrap();
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Success { result: json!(1) },
        now,
    )
    .unwrap();
    assert_eq!(s.get(id).unwrap().state, TaskState::Succeeded);
    let mut db = Fake::default();
    db.apply(s.drain_changes());

    let later = now + Duration::from_secs(61);
    s.tick(later);
    db.apply(s.drain_changes());
    assert!(db.graphs.is_empty());
    assert!(
        db.keys
            .contains_key(&("q".to_owned(), "order-7".to_owned(), true))
    );

    let (again, created) = s.submit(r, later).unwrap();
    assert!(!created);
    assert_eq!(
        (again.id, again.state, again.archived),
        (id, TaskState::Succeeded, true)
    );
    assert!(s.poll("q", 10, later).is_empty());
}

#[test]
fn a_block_timeout_overrides_the_task_default() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let t0 = Instant::now();
    let quick = Step::Block(BlockSpec {
        name: "quick".into(),
        timeout_ms: Some(300),
        ..BlockSpec::default()
    });
    let r = SubmitRequest {
        queue: "q".into(),
        plan: Some(Step::Parallel(ParallelSpec {
            steps: vec![quick, block("slow")],
            join: Join::All,
            on_failure: OnFailure::WaitAll,
        })),
        timeout_ms: Some(1_000),
        max_attempts: Some(1),
        ..SubmitRequest::default()
    };
    let id = s.submit(r, t0).unwrap().0.id;
    let leased = s.poll("q", 10, t0);
    assert_eq!(leased.len(), 2);
    s.tick(t0 + Duration::from_millis(300));
    let blocks = s.get(id).unwrap().blocks.unwrap();
    assert_eq!(
        blocks.iter().map(|b| b.state).collect::<Vec<_>>(),
        [BlockState::Failed, BlockState::Active],
        "only the block with 300 ms is out of time"
    );
    s.tick(t0 + Duration::from_millis(1_000));
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::Failed);
    assert!(v.error.unwrap().contains("timeout_ms (300 ms)"));
}

mod timers {
    use super::*;

    fn sched() -> (Scheduler, Instant) {
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
        s.configure_queue("q", QueueConfig::default()).unwrap();
        (s, Instant::now())
    }

    fn at(t0: Instant, ms: u64) -> Instant {
        t0 + Duration::from_millis(ms)
    }

    fn task(plan: Step, delay_ms: Option<u64>) -> SubmitRequest {
        SubmitRequest {
            queue: "q".into(),
            plan: Some(plan),
            delay_ms,
            ..SubmitRequest::default()
        }
    }

    fn names(leased: &[LeasedTask]) -> Vec<&str> {
        leased.iter().filter_map(|t| t.block.as_deref()).collect()
    }

    fn done(s: &mut Scheduler, t: &LeasedTask, now: Instant) {
        s.complete(
            t.id,
            t.lease_token,
            Outcome::Success { result: json!(1) },
            now,
        )
        .unwrap();
    }

    #[test]
    fn a_delayed_task_starts_its_blocks_later() {
        let (mut s, t0) = sched();
        let plan = Step::Sequence(vec![block("a"), block("b")]);
        let id = s.submit(task(plan, Some(500)), t0).unwrap().0.id;
        assert_eq!(s.get(id).unwrap().state, TaskState::Sleeping);
        assert!(s.poll("q", 10, t0).is_empty());
        assert_eq!(s.queue_stats()[0].sleeping, 1);

        let mut db = Fake::default();
        db.apply(s.drain_changes());
        let mut s = db.restore(t0);
        assert_eq!(s.queue_stats()[0].sleeping, 1, "restored asleep");
        // The wake-up is stored in wall-clock milliseconds and restored onto `t0`, an instant
        // from before the wall clock moved on: it may come up to a few milliseconds early.
        s.tick(at(t0, 490));
        assert!(s.poll("q", 10, at(t0, 490)).is_empty());
        s.tick(at(t0, 500));
        assert_eq!(s.queue_stats()[0].sleeping, 0);
        let a = s.poll("q", 10, at(t0, 500));
        assert_eq!(names(&a), ["a"]);
        done(&mut s, &a[0], at(t0, 510));
        let b = s.poll("q", 10, at(t0, 510));
        done(&mut s, &b[0], at(t0, 520));
        assert_eq!(s.get(id).unwrap().state, TaskState::Succeeded);
    }

    #[test]
    fn a_block_delay_counts_from_when_the_block_would_start() {
        let (mut s, t0) = sched();
        let wait = Step::Block(BlockSpec {
            name: "b".into(),
            delay_ms: Some(300),
            ..BlockSpec::default()
        });
        let id = s
            .submit(task(Step::Sequence(vec![block("a"), wait]), None), t0)
            .unwrap()
            .0
            .id;
        let a = s.poll("q", 10, t0);
        done(&mut s, &a[0], at(t0, 100));
        let view = s.get(id).unwrap();
        assert_eq!(view.state, TaskState::Running);
        let b_run = view.blocks.unwrap()[1].run_id.unwrap();
        assert_eq!(s.get(b_run).unwrap().state, TaskState::Sleeping);
        s.tick(at(t0, 399));
        assert!(s.poll("q", 10, at(t0, 399)).is_empty());
        s.tick(at(t0, 400));
        assert_eq!(names(&s.poll("q", 10, at(t0, 400))), ["b"]);
    }

    #[test]
    fn a_block_can_sleep_and_its_task_waits_for_it() {
        let (mut s, t0) = sched();
        let id = s.submit(task(block("a"), None), t0).unwrap().0.id;
        let a = s.poll("q", 10, t0).pop().unwrap();
        s.sleep(a.id, a.lease_token, "wait", 1_000, t0).unwrap();
        assert_eq!(s.get(id).unwrap().state, TaskState::Running);
        s.tick(at(t0, 1_000));
        let again = s.poll("q", 10, at(t0, 1_000)).pop().unwrap();
        assert_eq!((again.id, again.attempt), (a.id, 1));
        done(&mut s, &again, at(t0, 1_001));
        assert_eq!(s.get(id).unwrap().state, TaskState::Succeeded);
    }

    #[test]
    fn cancelling_a_delayed_task_or_a_sleeping_block() {
        let (mut s, t0) = sched();
        let late = s.submit(task(block("a"), Some(1_000)), t0).unwrap().0.id;
        s.cancel(late, t0).unwrap();
        assert_eq!(s.get(late).unwrap().state, TaskState::Cancelled);
        assert_eq!(s.queue_stats()[0].sleeping, 0);
        s.tick(at(t0, 1_000));
        assert!(s.poll("q", 10, at(t0, 1_000)).is_empty());

        let on_failure = SubmitRequest {
            on_failure: Some(block("undo")),
            ..task(block("b"), None)
        };
        let id = s.submit(on_failure, t0).unwrap().0.id;
        let b = s.poll("q", 10, t0).pop().unwrap();
        s.sleep(b.id, b.lease_token, "wait", 60_000, t0).unwrap();
        s.cancel(id, t0).unwrap();
        assert_eq!(
            names(&s.poll("q", 10, t0)),
            ["undo"],
            "the sleeping block had run, so the failure steps run"
        );
    }
}

#[test]
fn a_compacted_graph_keeps_its_outcome_and_starts_nothing() {
    let mut g = compile(&Step::Sequence(vec![block("a"), block("b")])).unwrap();
    assert_eq!(g.advance().start, vec![0]);
    g.block_finished(0, BlockState::Failed);
    assert_eq!(g.advance().finished, Some(NodeStatus::Failed));
    g.compact();

    // A finished task is compacted; asking it again must not crash or restart anything.
    assert_eq!(g.status(), NodeStatus::Failed);
    let again = g.advance();
    assert!(again.start.is_empty() && again.cancel.is_empty());
    let cancelled = g.cancel(true);
    assert!(cancelled.start.is_empty() && cancelled.cancel.is_empty());
    assert_eq!(g.status(), NodeStatus::Failed);
}

#[test]
fn a_graph_compacted_before_it_was_decided_starts_nothing() {
    let mut g = compile(&Step::Sequence(vec![block("a"), block("b")])).unwrap();
    assert_eq!(g.advance().start, vec![0]);
    g.compact();
    let after = g.advance();
    assert!(after.start.is_empty() && after.cancel.is_empty());
    assert_eq!(g.status(), NodeStatus::Failed);
}
