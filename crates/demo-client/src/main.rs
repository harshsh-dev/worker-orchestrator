//! Demo client: integrates with the orchestrator through the SDK the way an external
//! service would. It runs both sides:
//!
//! - a producer that submits tasks with a wave-shaped rate (so the queue's concurrency
//!   limit is hit at the peaks), some with concurrency keys, some synchronously;
//! - a worker pool that executes them with simulated work and occasional failures.
//! - a share of the requests (`FLOW_FRACTION`) are multi-block tasks: an order that is
//!   validated, then reserves stock and charges in parallel, then ships in three
//!   checkpointed sub-blocks (pick, pack, label).
//!
//! All settings come from environment variables; see `Config::from_env`.

use std::f64::consts::TAU;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::RngExt;
use serde_json::{Value, json};
use tracing::Instrument;
use wo_sdk::{
    BlockSpec, Client, Handler, HandlerError, QueueConfig, Step, SubmitRequest, TaskContext,
    Worker, WorkerConfig,
};

#[derive(Debug, Clone)]
struct Config {
    url: String,
    queue: String,
    max_running: u32,
    worker_concurrency: usize,
    workers: usize,
    min_rate: f64,
    max_rate: f64,
    wave_period: Duration,
    work_ms_min: u64,
    work_ms_max: u64,
    keyed_fraction: f64,
    keys: u32,
    fail_fraction: f64,
    sync_every: u64,
    flow_fraction: f64,
}

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

impl Config {
    fn from_env() -> Self {
        Self {
            url: env("ORCH_URL", "http://localhost:8080".to_owned()),
            queue: env("QUEUE", "demo".to_owned()),
            max_running: env("MAX_RUNNING", 500),
            workers: env("WORKERS", 2),
            worker_concurrency: env("WORKER_CONCURRENCY", 400),
            min_rate: env("MIN_RATE", 50.0),
            max_rate: env("MAX_RATE", 700.0),
            wave_period: Duration::from_secs(env("WAVE_PERIOD_SECS", 120)),
            work_ms_min: env("WORK_MS_MIN", 100),
            work_ms_max: env("WORK_MS_MAX", 1_500),
            keyed_fraction: env("KEYED_FRACTION", 0.3),
            keys: env("KEYS", 500),
            fail_fraction: env("FAIL_FRACTION", 0.05),
            sync_every: env("SYNC_EVERY", 50),
            flow_fraction: env("FLOW_FRACTION", 0.2),
        }
    }
}

/// Simulated work: sleeps for `work_ms`, fails if asked to.
struct DemoHandler;

impl Handler for DemoHandler {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        if ctx.block.as_deref() == Some("ship") {
            return ship(ctx).await;
        }
        let work_ms = ctx
            .payload
            .get("work_ms")
            .and_then(Value::as_u64)
            .unwrap_or(100);
        let fail = ctx
            .payload
            .get("fail")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let attempt = ctx.attempt;
        let span = tracing::info_span!("demo.work", work_ms);
        async {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(work_ms)) => {}
                () = ctx.cancelled() => return Err(HandlerError::fatal("cancelled")),
            }
            match fail.as_str() {
                // Transient failures succeed on retry.
                "transient" if attempt == 1 => {
                    Err(HandlerError::retryable("simulated transient error"))
                }
                "fatal" => Err(HandlerError::fatal("simulated permanent error")),
                _ => Ok(json!({ "worked_ms": work_ms, "attempt": attempt })),
            }
        }
        .instrument(span)
        .await
    }
}

/// The last block of an order: three sub-blocks, each checkpointed. A retried attempt
/// skips the ones already done.
async fn ship(mut ctx: TaskContext) -> Result<Value, HandlerError> {
    let work_ms = ctx
        .payload
        .get("work_ms")
        .and_then(Value::as_u64)
        .unwrap_or(100)
        / 3;
    for step in ["pick", "pack", "label"] {
        ctx.sub_block(step, |_idempotency_key| async move {
            tokio::time::sleep(Duration::from_millis(work_ms)).await;
            Ok(json!({ "done": step }))
        })
        .await?;
    }
    Ok(json!({ "shipped": true, "attempt": ctx.attempt }))
}

fn block(name: &str, work_ms: u64, fail: &str) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        payload: json!({ "work_ms": work_ms, "fail": fail }),
        ..BlockSpec::default()
    })
}

/// An order: validate, then stock and payment in parallel, then ship.
fn make_order(cfg: &Config, n: u64) -> SubmitRequest {
    let mut rng = rand::rng();
    let mut work = || rng.random_range(cfg.work_ms_min..=cfg.work_ms_max.max(cfg.work_ms_min)) / 3;
    let (w1, w2, w3, w4) = (work(), work(), work(), work());
    let fail = if rand::rng().random_bool(cfg.fail_fraction.clamp(0.0, 1.0)) {
        "transient"
    } else {
        ""
    };
    let plan = Step::sequence([
        block("validate", w1, ""),
        Step::parallel([block("reserve-stock", w2, ""), block("charge", w3, fail)]),
        block("ship", w4 * 3, ""),
    ]);
    SubmitRequest {
        queue: cfg.queue.clone(),
        payload: json!({ "order": n }),
        idempotency_key: Some(format!("order-{}-{n}", std::process::id())),
        plan: Some(plan),
        ..SubmitRequest::default()
    }
}

fn make_request(cfg: &Config, n: u64) -> SubmitRequest {
    if rand::rng().random_bool(cfg.flow_fraction.clamp(0.0, 1.0)) {
        return make_order(cfg, n);
    }
    let mut rng = rand::rng();
    let work_ms = rng.random_range(cfg.work_ms_min..=cfg.work_ms_max.max(cfg.work_ms_min));
    let fail = if rng.random_bool(cfg.fail_fraction.clamp(0.0, 1.0)) {
        if rng.random_bool(0.7) {
            "transient"
        } else {
            "fatal"
        }
    } else {
        ""
    };
    let concurrency_key = rng
        .random_bool(cfg.keyed_fraction.clamp(0.0, 1.0))
        .then(|| format!("key-{}", rng.random_range(0..cfg.keys.max(1))));
    SubmitRequest {
        queue: cfg.queue.clone(),
        payload: json!({ "n": n, "work_ms": work_ms, "fail": fail }),
        concurrency_key,
        idempotency_key: Some(format!("demo-{}-{n}", std::process::id())),
        ..SubmitRequest::default()
    }
}

async fn produce(client: Client, cfg: Config) {
    let start = Instant::now();
    let tick = Duration::from_millis(100);
    let mut interval = tokio::time::interval(tick);
    let mut n: u64 = 0;
    let mut carry = 0.0;
    loop {
        interval.tick().await;
        let phase = start.elapsed().as_secs_f64() / cfg.wave_period.as_secs_f64();
        let rate = cfg.min_rate + (cfg.max_rate - cfg.min_rate) * (1.0 - (phase * TAU).cos()) / 2.0;
        carry += rate * tick.as_secs_f64();
        while carry >= 1.0 {
            carry -= 1.0;
            n += 1;
            let req = make_request(&cfg, n);
            let client = client.clone();
            let sync = cfg.sync_every > 0 && n.is_multiple_of(cfg.sync_every);
            let span = tracing::info_span!("demo.request", n, sync);
            tokio::spawn(
                async move {
                    if sync {
                        let t0 = Instant::now();
                        match client.submit_and_wait(&req, Duration::from_secs(5)).await {
                            Ok(task) => tracing::info!(state = ?task.state, latency_ms = t0.elapsed().as_millis() as u64, "sync call answered"),
                            Err(err) => tracing::warn!(%err, "sync submit failed"),
                        }
                    } else if let Err(err) = client.submit(&req).await {
                        tracing::warn!(%err, "submit failed");
                    }
                }
                .instrument(span),
            );
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _telemetry = wo_telemetry::init("demo-client");
    let cfg = Config::from_env();
    tracing::info!(?cfg, "demo client starting");
    let client = Client::from_env(&cfg.url)?;

    // Wait for the orchestrator, then set the queue's concurrency limit.
    let queue_config = QueueConfig {
        max_running: cfg.max_running,
        max_per_key: 1,
        lease_ms: 10_000,
        max_attempts: 3,
        retry_backoff_ms: 500,
        ..QueueConfig::default()
    };
    loop {
        match client.configure_queue(&cfg.queue, &queue_config).await {
            Ok(_) => break,
            Err(err) => {
                tracing::info!(%err, "waiting for orchestrator");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }

    let handler = Arc::new(DemoHandler);
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut workers = Vec::new();
    for i in 0..cfg.workers {
        let config = WorkerConfig {
            worker_id: format!("demo-worker-{i}"),
            concurrency: cfg.worker_concurrency,
            ..WorkerConfig::new(cfg.queue.clone())
        };
        let mut stop = stop_rx.clone();
        let worker = Worker::new(client.clone(), config);
        let handler = Arc::clone(&handler);
        workers.push(tokio::spawn(async move {
            worker
                .run(handler, async move {
                    let _ = stop.wait_for(|s| *s).await;
                })
                .await;
        }));
    }
    let producer = tokio::spawn(produce(client.clone(), cfg.clone()));

    tokio::signal::ctrl_c().await?;
    tracing::info!("stopping");
    producer.abort();
    let _ = stop_tx.send(true);
    for w in workers {
        let _ = w.await;
    }
    Ok(())
}
