//! End to end: a multi-block task over real HTTP, with SDK workers, a worker that dies
//! mid-block, resume from sub-block checkpoints and fencing of the dead worker.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::Notify;
use wo_core::Scheduler;
use wo_sdk::{
    BlockSpec, BlockState, Client, Handler, HandlerError, QueueConfig, Step, SubmitRequest,
    TaskContext, TaskState, Worker, WorkerConfig,
};
use wo_server::{api, state::AppState};

async fn start_server() -> String {
    let state = AppState::in_memory(Scheduler::new(
        QueueConfig::default(),
        Duration::from_secs(60),
    ))
    .unwrap();
    let ticker = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            ticker.tick();
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, api::router(state)).await.unwrap();
    });
    format!("http://{addr}")
}

/// Records every side effect, so the test can count how often each one really ran.
#[derive(Default)]
struct Ledger {
    effects: Mutex<HashMap<String, u32>>,
    /// Idempotency keys seen per sub-block.
    keys: Mutex<HashMap<String, Vec<String>>>,
    /// Fencing token of the attempt that hung.
    hung_token: Mutex<Option<(wo_sdk::TaskId, u64)>>,
}

impl Ledger {
    fn effect(&self, name: &str, key: String) {
        *self.effects.lock().unwrap().entry(name.into()).or_default() += 1;
        self.keys
            .lock()
            .unwrap()
            .entry(name.into())
            .or_default()
            .push(key);
    }

    fn count(&self, name: &str) -> u32 {
        self.effects.lock().unwrap().get(name).copied().unwrap_or(0)
    }
}

struct Payments {
    ledger: Arc<Ledger>,
    /// When set, the first attempt of `settle` hangs after its second sub-block,
    /// as if the process froze, and signals here.
    hang: Option<Arc<Notify>>,
}

impl Handler for Payments {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        let block = ctx.block.clone().unwrap_or_default();
        match block.as_str() {
            "validate" => Ok(json!({"valid": true, "amount": ctx.task_payload["amount"]})),
            "hold-a" | "hold-b" => {
                assert_eq!(ctx.results["validate"]["valid"], json!(true));
                Ok(json!(format!("{block}-ok")))
            }
            "settle" => {
                let ledger = Arc::clone(&self.ledger);
                let debit: Value = ctx
                    .sub_block("debit", |key| async move {
                        ledger.effect("debit", key);
                        Ok(json!({"debited": 100}))
                    })
                    .await?;
                let ledger = Arc::clone(&self.ledger);
                ctx.sub_block("credit", |key| async move {
                    ledger.effect("credit", key);
                    Ok(json!({"credited": 100}))
                })
                .await?;
                if ctx.attempt == 1
                    && let Some(hang) = &self.hang
                {
                    *self.ledger.hung_token.lock().unwrap() = Some((ctx.id, ctx.fencing_token));
                    hang.notify_one();
                    std::future::pending::<()>().await;
                }
                let ledger = Arc::clone(&self.ledger);
                ctx.sub_block("notify", |key| async move {
                    ledger.effect("notify", key);
                    Ok(Value::Null)
                })
                .await?;
                Ok(json!({"settled": debit["debited"], "attempt": ctx.attempt}))
            }
            other => Err(HandlerError::fatal(format!("unknown block {other}"))),
        }
    }
}

fn plan() -> Step {
    Step::sequence([
        Step::block("validate"),
        Step::parallel([Step::block("hold-a"), Step::block("hold-b")]),
        Step::Block(BlockSpec {
            name: "settle".into(),
            max_attempts: Some(3),
            ..BlockSpec::default()
        }),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_resumes_from_its_checkpoints_after_its_worker_dies() {
    let base = start_server().await;
    let client = Client::new(&base).unwrap();
    client
        .configure_queue(
            "payments",
            &QueueConfig {
                lease_ms: 600,
                max_attempts: 3,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let ledger = Arc::new(Ledger::default());
    let hang = Arc::new(Notify::new());

    // Worker 1 runs in its own runtime, standing in for a separate process, and freezes in
    // the middle of `settle`.
    let process1 = tokio::runtime::Runtime::new().unwrap();
    {
        let cfg = WorkerConfig {
            poll_wait: Duration::from_millis(200),
            ..WorkerConfig::new("payments")
        };
        let worker = Worker::new(client.clone(), cfg);
        let handler = Arc::new(Payments {
            ledger: Arc::clone(&ledger),
            hang: Some(Arc::clone(&hang)),
        });
        process1.spawn(worker.run(handler, std::future::pending()));
    }

    let task = client
        .submit(&SubmitRequest {
            queue: "payments".into(),
            payload: json!({"amount": 100}),
            idempotency_key: Some("transfer-1".into()),
            plan: Some(plan()),
            ..SubmitRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(task.state, TaskState::Running);

    tokio::time::timeout(Duration::from_secs(10), hang.notified())
        .await
        .expect("settle reached its second sub-block");
    // The process dies: no more heartbeats, the lease will run out.
    process1.shutdown_background();
    let (run_id, stale_token) = ledger.hung_token.lock().unwrap().unwrap();

    // Worker 2 picks the block up once the lease expires.
    let started = Instant::now();
    let w2 = {
        let cfg = WorkerConfig {
            poll_wait: Duration::from_millis(200),
            ..WorkerConfig::new("payments")
        };
        let handler = Arc::new(Payments {
            ledger: Arc::clone(&ledger),
            hang: None,
        });
        tokio::spawn(Worker::new(client.clone(), cfg).run(handler, std::future::pending()))
    };

    let done = loop {
        let view = client.get(task.id).await.unwrap();
        if view.state.is_terminal() {
            break view;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "task did not finish: {view:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    w2.abort();

    assert_eq!(done.state, TaskState::Succeeded, "{done:?}");
    let blocks = done.blocks.clone().unwrap();
    assert!(blocks.iter().all(|b| b.state == BlockState::Succeeded));
    let result = done.result.clone().unwrap();
    assert_eq!(result["settle"], json!({"settled": 100, "attempt": 2}));
    assert_eq!(result["hold-a"], json!("hold-a-ok"));

    // Each side effect ran exactly once: attempt 2 skipped debit and credit.
    assert_eq!(
        (
            ledger.count("debit"),
            ledger.count("credit"),
            ledger.count("notify")
        ),
        (1, 1, 1)
    );
    let settle = client.get(run_id).await.unwrap();
    assert_eq!(settle.attempt, 2);
    let cps: Vec<_> = settle
        .checkpoints
        .iter()
        .map(|c| (c.name.as_str(), c.attempt))
        .collect();
    assert_eq!(cps, [("debit", 1), ("credit", 1), ("notify", 2)]);

    // The frozen worker wakes up: the orchestrator fences it off.
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("{base}/v1/tasks/{run_id}/checkpoint"))
        .json(&json!({"lease_token": stale_token, "name": "late", "output": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "lease_lost");

    // Resubmitting with the same idempotency key returns the finished task.
    let again = client
        .submit(&SubmitRequest {
            queue: "payments".into(),
            idempotency_key: Some("transfer-1".into()),
            plan: Some(plan()),
            ..SubmitRequest::default()
        })
        .await
        .unwrap();
    assert_eq!((again.id, again.state), (task.id, TaskState::Succeeded));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_block_task_can_be_awaited_synchronously() {
    let base = start_server().await;
    let client = Client::new(&base).unwrap();
    let ledger = Arc::new(Ledger::default());
    let handler = Arc::new(Payments { ledger, hang: None });
    let cfg = WorkerConfig {
        poll_wait: Duration::from_millis(200),
        ..WorkerConfig::new("payments")
    };
    let w = tokio::spawn(Worker::new(client.clone(), cfg).run(handler, std::future::pending()));

    let t0 = Instant::now();
    let view = client
        .submit_and_wait(
            &SubmitRequest {
                queue: "payments".into(),
                payload: json!({"amount": 5}),
                plan: Some(plan()),
                ..SubmitRequest::default()
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(view.state, TaskState::Succeeded, "{view:?}");
    assert_eq!(view.result.unwrap()["validate"]["amount"], json!(5));
    eprintln!("4-block task, sync round trip: {:?}", t0.elapsed());
    w.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_branch_cancels_its_sibling_and_fails_the_task() {
    struct Slow;
    impl Handler for Slow {
        async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
            match ctx.block.as_deref() {
                Some("bad") => Err(HandlerError::fatal("no funds")),
                _ => {
                    // Runs until told to stop.
                    ctx.cancelled().await;
                    Err(HandlerError::fatal("stopped"))
                }
            }
        }
    }
    let base = start_server().await;
    let client = Client::new(&base).unwrap();
    client
        .configure_queue(
            "q",
            &QueueConfig {
                lease_ms: 300,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let cfg = WorkerConfig {
        poll_wait: Duration::from_millis(200),
        ..WorkerConfig::new("q")
    };
    let w =
        tokio::spawn(Worker::new(client.clone(), cfg).run(Arc::new(Slow), std::future::pending()));
    let view = client
        .submit_and_wait(
            &SubmitRequest {
                queue: "q".into(),
                plan: Some(Step::sequence([
                    Step::parallel([Step::block("slow"), Step::block("bad")]),
                    Step::block("never"),
                ])),
                ..SubmitRequest::default()
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert_eq!(view.error.as_deref(), Some("block bad failed: no funds"));
    let blocks = view.blocks.unwrap();
    assert_eq!(blocks[2].state, BlockState::Skipped);
    // The slow branch hears about the cancel on its next heartbeat (lease / 3).
    let slow = blocks[0].run_id.unwrap();
    let t0 = Instant::now();
    loop {
        let v = client.get(slow).await.unwrap();
        if v.state == TaskState::Cancelled {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(3),
            "slow branch not cancelled: {v:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w.abort();
}
