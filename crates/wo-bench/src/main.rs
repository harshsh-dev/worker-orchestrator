//! Benchmark for the orchestrator.
//!
//! Phase 1 (submit): `CONCURRENCY` clients submit tasks back to back for `SECS` seconds.
//! Reports accepted submits per second and reply latency. With a store configured, every
//! reply means the task was committed, so this is the durable submit rate.
//!
//! Phase 2 (drain): `WORKERS` SDK workers with a no-op handler run everything that was
//! submitted. Reports completed tasks per second (poll + complete round trips included).
//!
//! Env: ORCH_URL (http://localhost:8080), QUEUE (bench), CONCURRENCY (64), SECS (20),
//! WORKERS (4), WORKER_CONCURRENCY (500), MAX_RUNNING (2000), KEYS (0 = no concurrency key).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use wo_sdk::{
    Client, Handler, HandlerError, QueueConfig, SubmitRequest, TaskContext, Worker, WorkerConfig,
};

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

struct Noop(Arc<AtomicU64>);

impl Handler for Noop {
    async fn handle(&self, _ctx: TaskContext) -> Result<Value, HandlerError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Value::Null)
    }
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)].as_secs_f64() * 1000.0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url: String = env_or("ORCH_URL", "http://localhost:8080".to_owned());
    let queue: String = env_or("QUEUE", "bench".to_owned());
    let concurrency: usize = env_or("CONCURRENCY", 64);
    let secs: u64 = env_or("SECS", 20);
    let workers: usize = env_or("WORKERS", 4);
    let worker_concurrency: usize = env_or("WORKER_CONCURRENCY", 500);
    let max_running: u32 = env_or("MAX_RUNNING", 2000);
    let keys: u64 = env_or("KEYS", 0);
    // Send an idempotency key with every task, as a caller that needs exactly-once submits does.
    let idempotent: bool = env_or("IDEMPOTENT", false);
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());

    let client = Client::from_env(url)?;
    let config = QueueConfig {
        max_running,
        ..QueueConfig::default()
    };
    client.configure_queue(&queue, &config).await?;

    // Phase 1: submit.
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(concurrency);
    for c in 0..concurrency {
        let (client, queue, stop, errors) = (
            client.clone(),
            queue.clone(),
            Arc::clone(&stop),
            Arc::clone(&errors),
        );
        tasks.push(tokio::spawn(async move {
            let mut latencies = Vec::new();
            let mut i: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                i += 1;
                let request = SubmitRequest {
                    queue: queue.clone(),
                    payload: json!({ "c": c, "i": i }),
                    concurrency_key: (keys > 0)
                        .then(|| format!("k{}", (c as u64 * 7919 + i) % keys)),
                    idempotency_key: idempotent.then(|| format!("bench-{run}-{c}-{i}")),
                    ..SubmitRequest::default()
                };
                let t = Instant::now();
                match client.submit(&request).await {
                    Ok(_) => latencies.push(t.elapsed()),
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            latencies
        }));
    }
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let mut latencies = Vec::new();
    for t in tasks {
        latencies.extend(t.await?);
    }
    let elapsed = started.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let submitted = latencies.len() as u64;
    println!(
        "submit: {submitted} accepted in {elapsed:.1}s = {:.0}/s, errors {}, latency ms p50 {:.2} p95 {:.2} p99 {:.2} max {:.2}",
        submitted as f64 / elapsed,
        errors.load(Ordering::Relaxed),
        percentile(&latencies, 0.50),
        percentile(&latencies, 0.95),
        percentile(&latencies, 0.99),
        percentile(&latencies, 1.0),
    );

    // Phase 2: drain with no-op workers.
    let done = Arc::new(AtomicU64::new(0));
    let handler = Arc::new(Noop(Arc::clone(&done)));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let mut pool = Vec::new();
    for w in 0..workers {
        let mut config = WorkerConfig::new(queue.clone());
        config.worker_id = format!("bench-{w}");
        config.concurrency = worker_concurrency;
        config.max_batch = 256;
        config.poll_wait = Duration::from_millis(500);
        let worker = Worker::new(client.clone(), config);
        let (handler, mut stop_rx) = (Arc::clone(&handler), stop_rx.clone());
        pool.push(tokio::spawn(async move {
            worker
                .run(handler, async move {
                    let _ = stop_rx.wait_for(|s| *s).await;
                })
                .await;
        }));
    }
    let limit = Duration::from_secs(env_or("DRAIN_SECS", 120));
    while done.load(Ordering::Relaxed) < submitted && started.elapsed() < limit {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let completed = done.load(Ordering::Relaxed);
    // Let the last completions reach the orchestrator before stopping.
    let _ = stop_tx.send(true);
    for p in pool {
        p.await?;
    }
    println!(
        "drain: {completed} executed in {elapsed:.1}s = {:.0}/s ({workers} workers x {worker_concurrency} slots, max_running {max_running})",
        completed as f64 / elapsed
    );
    Ok(())
}
