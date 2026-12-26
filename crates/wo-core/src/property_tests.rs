//! Properties over generated input: whatever plan, policy or worker behaviour a client sends,
//! the scheduler neither panics nor leaves an accepted task unfinished.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use proptest::prelude::*;
use serde_json::json;

use crate::{
    BlockSpec, Join, OnFailure, Outcome, ParallelSpec, QueueConfig, RetryPolicy, Scheduler, Step,
    SubmitRequest,
};

/// Block names, with duplicates and invalid ones among them.
fn name() -> impl Strategy<Value = String> {
    prop_oneof![
        8 => "[a-h]".prop_map(String::from),
        1 => Just(String::new()),
        1 => Just("not valid!".to_owned()),
    ]
}

/// Retry policies. `extreme` adds values at and past the limits, which are refused or must
/// still not overflow. Attempts stay few, so every task can end.
fn retry(extreme: bool) -> BoxedStrategy<Option<RetryPolicy>> {
    let initial = if extreme {
        prop_oneof![Just(0u64), Just(30 * 86_400_000), Just(u64::MAX)].boxed()
    } else {
        (1u64..5_000).boxed()
    };
    let multiplier = if extreme {
        prop_oneof![Just(0.5f64), Just(100.0), Just(f64::MAX), Just(f64::NAN)].boxed()
    } else {
        (1.0f64..100.0).boxed()
    };
    let max_ms = if extreme {
        prop_oneof![Just(1u64), Just(30 * 86_400_000), Just(u64::MAX)].boxed()
    } else {
        (1u64..10_000).boxed()
    };
    let errors = if extreme {
        proptest::collection::vec("[A-C]{0,2}", 0..120).boxed()
    } else {
        proptest::collection::vec("[A-C]{1,2}", 0..3).boxed()
    };
    proptest::option::of(
        (
            proptest::option::of(initial),
            proptest::option::of(multiplier),
            proptest::option::of(max_ms),
            proptest::option::of(1u32..4),
            proptest::option::of(errors),
        )
            .prop_map(|(initial_ms, multiplier, max_ms, max_attempts, errors)| {
                RetryPolicy {
                    initial_ms,
                    multiplier,
                    max_ms,
                    max_attempts,
                    non_retryable_errors: errors,
                }
            }),
    )
    .boxed()
}

fn block(extreme: bool) -> BoxedStrategy<Step> {
    let limit = if extreme {
        prop_oneof![Just(0u64), Just(u64::MAX)].boxed()
    } else {
        (1u64..10_000).boxed()
    };
    (
        name(),
        proptest::option::of(prop_oneof![Just("q".to_owned()), Just("r".to_owned())]),
        proptest::option::of(1u32..4),
        proptest::option::of(limit.clone()),
        proptest::option::of(limit),
        retry(extreme),
    )
        .prop_map(|(name, queue, max_attempts, timeout_ms, delay_ms, retry)| {
            Step::Block(BlockSpec {
                name,
                queue,
                max_attempts,
                timeout_ms,
                delay_ms,
                retry: retry.map(Box::new),
                ..BlockSpec::default()
            })
        })
        .boxed()
}

fn plan(extreme: bool) -> BoxedStrategy<Step> {
    block(extreme)
        .prop_recursive(3, 12, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 1..4).prop_map(Step::Sequence),
                (
                    proptest::collection::vec(inner, 1..4),
                    prop_oneof![
                        Just(Join::All),
                        Just(Join::Any),
                        (0u32..5).prop_map(Join::AtLeast)
                    ],
                    prop_oneof![Just(OnFailure::FailFast), Just(OnFailure::WaitAll)],
                )
                    .prop_map(|(steps, join, on_failure)| {
                        Step::Parallel(ParallelSpec {
                            steps,
                            join,
                            on_failure,
                        })
                    }),
            ]
        })
        .boxed()
}

/// A whole request's plans and policy, and whether it may hold values past the limits.
#[allow(clippy::type_complexity)]
fn request() -> impl Strategy<Value = (bool, Option<Step>, Option<Step>, Option<RetryPolicy>)> {
    prop_oneof![9 => Just(false), 1 => Just(true)].prop_flat_map(|extreme| {
        (
            Just(extreme),
            proptest::option::of(plan(extreme)),
            proptest::option::of(plan(extreme)),
            retry(extreme),
        )
    })
}

/// Makes a plan one a client could send: no attempt count given twice, quorums that fit.
fn normalize(step: &mut Step) {
    match step {
        Step::Block(b) => {
            if b.max_attempts.is_some()
                && let Some(r) = &mut b.retry
            {
                r.max_attempts = None;
            }
        }
        Step::Sequence(steps) => steps.iter_mut().for_each(normalize),
        Step::Parallel(p) => {
            let n = u32::try_from(p.steps.len()).unwrap();
            if let Join::AtLeast(k) = &mut p.join {
                *k = (*k).clamp(1, n);
            }
            p.steps.iter_mut().for_each(normalize);
        }
    }
}

/// Mostly plans with unique block names, which a client would send; sometimes as generated.
fn unique_names() -> impl Strategy<Value = bool> {
    prop_oneof![9 => Just(true), 1 => Just(false)]
}

fn rename(step: &mut Step, next: &mut usize) {
    match step {
        Step::Block(b) => {
            b.name = format!("b{next}");
            *next += 1;
        }
        Step::Sequence(steps) => steps.iter_mut().for_each(|s| rename(s, next)),
        Step::Parallel(p) => p.steps.iter_mut().for_each(|s| rename(s, next)),
    }
}

/// What a worker answers: success, or a failure that is retryable or not, with an error.
fn outcomes() -> impl Strategy<Value = Vec<(u8, String)>> {
    proptest::collection::vec((0u8..3, "[A-C]{0,3}"), 1..16)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn any_plan_ends_without_a_panic(
        (extreme, plan, on_failure, task_retry) in request(),
        max_attempts in proptest::option::of(0u32..4),
        answers in outcomes(),
        unique in unique_names(),
    ) {
        let (mut plan, mut on_failure, mut task_retry) = (plan, on_failure, task_retry);
        if !extreme {
            if plan.is_none() {
                on_failure = None;
            }
            plan.iter_mut().chain(on_failure.iter_mut()).for_each(normalize);
            if max_attempts.is_some()
                && let Some(r) = &mut task_retry
            {
                r.max_attempts = None;
            }
        }
        if unique {
            let mut next = 0;
            plan.iter_mut().chain(on_failure.iter_mut()).for_each(|p| rename(p, &mut next));
        }
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
        for q in ["q", "r"] {
            s.configure_queue(q, QueueConfig { max_running: 64, max_attempts: 3, ..QueueConfig::default() })
                .unwrap();
        }
        let mut now = Instant::now();
        let req = SubmitRequest {
            queue: "q".into(),
            payload: json!({}),
            plan,
            on_failure,
            retry: task_retry,
            max_attempts,
            ..SubmitRequest::default()
        };
        // Refusing a request is fine; panicking is not.
        let Ok((view, _)) = s.submit(req, now) else {
            return Ok(());
        };
        let mut answer = answers.iter().cycle();
        for _ in 0..500 {
            if s.get(view.id).is_some_and(|v| v.state.is_terminal()) {
                break;
            }
            // Long enough for any retry wait, delay or lease to pass.
            now += Duration::from_secs(31 * 86_400);
            s.tick(now);
            for q in ["q", "r"] {
                for t in s.poll(q, 64, now) {
                    let (kind, error) = answer.next().unwrap();
                    let outcome = match kind {
                        0 => Outcome::Success { result: json!(1) },
                        k => Outcome::Failure { error: error.clone(), retryable: *k == 1 },
                    };
                    // A late answer may be refused; that is not a panic either.
                    let _ = s.complete(t.id, t.lease_token, outcome, now);
                }
            }
            let _ = s.drain_changes();
        }
        let end = s.get(view.id).unwrap();
        prop_assert!(end.state.is_terminal(), "still {:?}: {end:?}", end.state);
    }
}
