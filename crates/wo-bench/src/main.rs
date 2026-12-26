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
//! WORKERS (4), WORKER_CONCURRENCY (500), MAX_RUNNING (2000), KEYS (0 = no concurrency key),
//! BATCH (1; above 1, each client submits that many tasks per request to the batch endpoint),
//! TOTAL (0 = for SECS seconds), PHASE (both, submit or drain).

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
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted
        .get(idx)
        .or(sorted.last())
        .map_or(0.0, |d| d.as_secs_f64() * 1000.0)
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
    // Submit exactly this many tasks instead of for SECS seconds (0: for SECS seconds).
    let total: u64 = env_or("TOTAL", 0);
    // Tasks per submit request: above 1, the batch endpoint.
    let batch: u64 = env_or("BATCH", 1).max(1);
    // "submit", "drain" (TOTAL tasks already queued) or "both".
    let phase: String = env_or("PHASE", "both".to_owned());
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());

    let client = Client::from_env(url)?;
    let config = QueueConfig {
        max_running,
        ..QueueConfig::default()
    };
    client.configure_queue(&queue, &config).await?;

    let submitted = if phase == "drain" {
        total
    } else {
        submit(
            &client,
            &queue,
            concurrency,
            secs,
            total,
            batch,
            keys,
            idempotent,
            run,
        )
        .await?
    };
    if phase != "submit" {
        drain(
            &client,
            &queue,
            submitted,
            workers,
            worker_concurrency,
            max_running,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn submit(
    client: &Client,
    queue: &str,
    concurrency: usize,
    secs: u64,
    total: u64,
    batch: u64,
    keys: u64,
    idempotent: bool,
    run: u128,
) -> Result<u64, Box<dyn std::error::Error>> {
    // Phase 1: submit.
    let stop = Arc::new(AtomicBool::new(false));
    let issued = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(concurrency);
    for c in 0..concurrency {
        let (client, queue, stop, errors, issued) = (
            client.clone(),
            queue.to_owned(),
            Arc::clone(&stop),
            Arc::clone(&errors),
            Arc::clone(&issued),
        );
        tasks.push(tokio::spawn(async move {
            let mut latencies = Vec::new();
            let mut i: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                let mut n = batch;
                if total > 0 {
                    let before = issued.fetch_add(batch, Ordering::Relaxed);
                    if before >= total {
                        break;
                    }
                    n = n.min(total - before);
                }
                let requests: Vec<_> = (0..n)
                    .map(|_| {
                        i += 1;
                        SubmitRequest {
                            queue: queue.clone(),
                            payload: json!({ "c": c, "i": i }),
                            concurrency_key: (keys > 0)
                                .then(|| format!("k{}", (c as u64 * 7919 + i) % keys)),
                            idempotency_key: idempotent.then(|| format!("bench-{run}-{c}-{i}")),
                            ..SubmitRequest::default()
                        }
                    })
                    .collect();
                let t = Instant::now();
                if batch == 1
                    && let [one] = requests.as_slice()
                {
                    match client.submit(one).await {
                        Ok(_) => latencies.push(t.elapsed()),
                        Err(_) => {
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    continue;
                }
                // Latency of a batch counts for each of its tasks.
                match client.submit_batch(&requests).await {
                    Ok(results) => {
                        let took = t.elapsed();
                        for r in results {
                            match r {
                                Ok(_) => latencies.push(took),
                                Err(_) => {
                                    errors.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                    Err(_) => {
                        errors.fetch_add(n, Ordering::Relaxed);
                    }
                }
            }
            latencies
        }));
    }
    if total == 0 {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        stop.store(true, Ordering::Relaxed);
    }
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
    Ok(submitted)
}

async fn drain(
    client: &Client,
    queue: &str,
    submitted: u64,
    workers: usize,
    worker_concurrency: usize,
    max_running: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    // Phase 2: drain with no-op workers.
    let done = Arc::new(AtomicU64::new(0));
    let handler = Arc::new(Noop(Arc::clone(&done)));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let started = Instant::now();
    let mut pool = Vec::new();
    for w in 0..workers {
        let mut config = WorkerConfig::new(queue.to_owned());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_of_none_one_and_many() {
        let ms = |v: &[u64]| {
            v.iter()
                .map(|&m| Duration::from_millis(m))
                .collect::<Vec<_>>()
        };
        assert_eq!(percentile(&[], 0.99), 0.0);
        assert_eq!(percentile(&ms(&[7]), 0.5), 7.0);
        let many = ms(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        assert_eq!(percentile(&many, 0.0), 1.0);
        assert_eq!(percentile(&many, 0.5), 6.0);
        // The nearest rank over n - 1 gaps: 9 × 0.25 = 2.25, so the 3rd value.
        assert_eq!(percentile(&many, 0.25), 3.0);
        assert_eq!(percentile(&many, 1.0), 10.0);
        // Out-of-range fractions stay within the data.
        assert_eq!(percentile(&many, 2.0), 10.0);
    }
}
