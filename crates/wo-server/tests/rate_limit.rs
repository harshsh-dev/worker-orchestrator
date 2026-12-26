//! The rate a downstream system sees, with real workers over HTTP.

use std::error::Error;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use wo_core::{LimitMode, QueueConfig, RateLimit, ResourceConfig, Scheduler, SubmitRequest};
use wo_sdk::{Client, Handler, HandlerError, TaskContext, Worker, WorkerConfig};
use wo_server::{api, state::AppState};

type TestResult = Result<(), Box<dyn Error>>;

/// The downstream system: records when each call arrives.
#[derive(Clone, Default)]
struct Downstream(Arc<Mutex<Vec<Instant>>>);

impl Downstream {
    fn call(&self) {
        let mut calls = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        calls.push(Instant::now());
    }

    fn calls(&self) -> Vec<Instant> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Caller {
    downstream: Downstream,
    /// Longest delay before the call, standing in for slow steps.
    max_delay_ms: u64,
}

impl Handler for Caller {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        if let Some(n) = ctx.payload.as_u64()
            && self.max_delay_ms > 0
        {
            tokio::time::sleep(Duration::from_millis(n * 137 % self.max_delay_ms)).await;
        }
        ctx.acquire("downstream").await?;
        self.downstream.call();
        Ok(json!(null))
    }
}

fn resource(rate_per_sec: u32, mode: LimitMode) -> ResourceConfig {
    ResourceConfig {
        limit: RateLimit {
            rate_per_sec,
            burst: 1,
        },
        mode,
    }
}

/// Runs `tasks` tasks; returns the calls per second the downstream system saw.
async fn measure(mode: LimitMode, tasks: u64, max_delay_ms: u64) -> Result<f64, Box<dyn Error>> {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let st = AppState::in_memory(sched)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let client = Client::new(format!("http://{}", listener.local_addr()?))?;
    let app = api::router(st);
    tokio::spawn(async move { axum::serve(listener, app).await });

    client
        .configure_resource("downstream", &resource(100, mode))
        .await?;
    let config = QueueConfig {
        max_running: 1_000,
        resource: Some("downstream".into()),
        ..QueueConfig::default()
    };
    client.configure_queue("q", &config).await?;
    for n in 0..tasks {
        let request = SubmitRequest {
            queue: "q".into(),
            payload: json!(n),
            ..SubmitRequest::default()
        };
        client.submit(&request).await?;
    }

    let downstream = Downstream::default();
    let handler = Arc::new(Caller {
        downstream: downstream.clone(),
        max_delay_ms,
    });
    let mut config = WorkerConfig::new("q");
    config.concurrency = 200;
    let worker = tokio::spawn(Worker::new(client, config).run(handler, std::future::pending()));
    let calls = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let calls = downstream.calls();
            if calls.len() as u64 >= tasks {
                return calls;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    worker.abort();
    let (Some(first), Some(last)) = (calls.first(), calls.last()) else {
        return Err("no calls".into());
    };
    Ok((calls.len() - 1) as f64 / last.duration_since(*first).as_secs_f64())
}

#[tokio::test]
async fn limiting_task_starts_holds_the_rate_of_prompt_calls() -> TestResult {
    let rate = measure(LimitMode::TaskStart, 500, 0).await?;
    println!("task_start: {rate:.1} calls per second (limit 100)");
    assert!((95.0..=105.0).contains(&rate), "{rate}");
    Ok(())
}

#[tokio::test]
async fn limiting_each_call_holds_the_rate_despite_slow_steps() -> TestResult {
    let rate = measure(LimitMode::PerCall, 500, 1_000).await?;
    println!("per_call: {rate:.1} calls per second (limit 100)");
    assert!((95.0..=105.0).contains(&rate), "{rate}");
    Ok(())
}
