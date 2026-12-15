use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::sync::{Semaphore, watch};
use tracing::{Instrument, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use wo_core::{LeasedTask, Outcome, TaskId};

use crate::client::Client;
use crate::propagation;

/// What a handler receives for one execution.
#[derive(Debug, Clone)]
pub struct TaskContext {
    pub id: TaskId,
    pub queue: String,
    /// 1 for the first execution, 2 for the first retry, and so on.
    pub attempt: u32,
    pub payload: Value,
    cancel: watch::Receiver<bool>,
}

impl TaskContext {
    /// True once the task's cancellation was requested. Handlers should stop early when possible.
    pub fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    /// Resolves when cancellation is requested.
    pub async fn cancelled(&mut self) {
        let _ = self.cancel.wait_for(|c| *c).await;
    }
}

/// A handler failure. Retryable failures are retried with backoff until attempts run out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerError {
    pub message: String,
    pub retryable: bool,
}

impl HandlerError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }
}

/// Task logic. Implemented by the integrating service.
pub trait Handler: Send + Sync + 'static {
    fn handle(&self, ctx: TaskContext) -> impl Future<Output = Result<Value, HandlerError>> + Send;
}

/// Worker settings.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub queue: String,
    pub worker_id: String,
    /// Executions this worker runs at once. This is the worker's own capacity; the queue's
    /// `max_running` is the global limit across all workers.
    pub concurrency: usize,
    /// Most tasks taken in one poll.
    pub max_batch: usize,
    /// Long-poll duration when no work is available.
    pub poll_wait: Duration,
    /// How long to wait for in-flight executions on shutdown.
    pub drain_timeout: Duration,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            worker_id: format!("worker-{}", std::process::id()),
            concurrency: 100,
            max_batch: 64,
            poll_wait: Duration::from_secs(20),
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// Pulls tasks of one queue and runs them on a [`Handler`].
///
/// Flow control: the worker only asks for as many tasks as it has free slots ("credits"),
/// so it can never be overloaded by the orchestrator.
pub struct Worker {
    client: Client,
    config: WorkerConfig,
}

impl Worker {
    pub fn new(client: Client, config: WorkerConfig) -> Self {
        Self { client, config }
    }

    /// Runs until `shutdown` resolves, then waits up to `drain_timeout` for in-flight work.
    pub async fn run<H: Handler>(self, handler: Arc<H>, shutdown: impl Future<Output = ()>) {
        let concurrency = self.config.concurrency.max(1);
        let slots = Arc::new(Semaphore::new(concurrency));
        let mut backoff = Duration::from_millis(200);
        tokio::pin!(shutdown);
        tracing::info!(queue = %self.config.queue, worker = %self.config.worker_id, concurrency, "worker started");

        loop {
            let first = tokio::select! {
                permit = Arc::clone(&slots).acquire_owned() => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                },
                () = &mut shutdown => break,
            };
            let credits = 1 + slots
                .available_permits()
                .min(self.config.max_batch.saturating_sub(1));
            let polled = tokio::select! {
                r = self.client.poll(&self.config.queue, &self.config.worker_id, credits, self.config.poll_wait) => r,
                () = &mut shutdown => break,
            };
            let tasks = match polled {
                Ok(tasks) => {
                    backoff = Duration::from_millis(200);
                    tasks
                }
                Err(err) => {
                    tracing::warn!(%err, ?backoff, "poll failed; retrying");
                    drop(first);
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
            };
            let mut first = Some(first);
            for task in tasks {
                let permit = match first.take() {
                    Some(p) => p,
                    None => match Arc::clone(&slots).acquire_owned().await {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };
                let client = self.client.clone();
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    execute(client, handler, task).await;
                    drop(permit);
                });
            }
        }

        tracing::info!("worker draining");
        let all = u32::try_from(concurrency).unwrap_or(u32::MAX);
        if tokio::time::timeout(self.config.drain_timeout, slots.acquire_many(all))
            .await
            .is_err()
        {
            tracing::warn!(
                "drain timed out; unfinished tasks will be retried after their leases expire"
            );
        }
        tracing::info!("worker stopped");
    }
}

async fn execute<H: Handler>(client: Client, handler: Arc<H>, task: LeasedTask) {
    let span = tracing::info_span!(
        "task.execute",
        otel.name = format!("execute {}", task.queue),
        otel.kind = "consumer",
        task.id = %task.id,
        task.queue = %task.queue,
        task.attempt = task.attempt,
        task.outcome = field::Empty,
        otel.status_code = field::Empty,
    );
    if let Some(tp) = &task.trace_context
        && let Err(err) = span.set_parent(propagation::context_from_traceparent(tp))
    {
        tracing::debug!(?err, "could not set trace parent");
    }

    async move {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let ctx = TaskContext {
            id: task.id,
            queue: task.queue.clone(),
            attempt: task.attempt,
            payload: task.payload.clone(),
            cancel: cancel_rx,
        };
        let every = Duration::from_millis(task.lease_ms / 3).max(Duration::from_millis(100));
        let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        let work = handler.handle(ctx);
        tokio::pin!(work);

        let result = loop {
            tokio::select! {
                r = &mut work => break Some(r),
                _ = heartbeat.tick() => match client.heartbeat(task.id, task.lease_token).await {
                    Ok(true) => { let _ = cancel_tx.send(true); }
                    Ok(false) => {}
                    Err(err) if err.is_lease_lost() => {
                        tracing::warn!("lease lost; abandoning execution");
                        break None;
                    }
                    Err(err) => tracing::warn!(%err, "heartbeat failed"),
                },
            }
        };
        let Some(result) = result else { return };

        let span = tracing::Span::current();
        let outcome = match result {
            Ok(value) => {
                span.record("task.outcome", "success");
                Outcome::Success { result: value }
            }
            Err(e) => {
                span.record("task.outcome", if e.retryable { "retryable_error" } else { "fatal_error" });
                span.record("otel.status_code", "ERROR");
                tracing::warn!(error = %e.message, retryable = e.retryable, "handler failed");
                Outcome::Failure {
                    error: e.message,
                    retryable: e.retryable,
                }
            }
        };
        if let Err(err) = client.complete(task.id, task.lease_token, &outcome).await {
            tracing::warn!(%err, "could not report completion; the task will be retried after its lease expires");
        }
    }
    .instrument(span)
    .await;
}
