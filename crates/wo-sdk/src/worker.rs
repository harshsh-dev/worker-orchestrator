use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use std::collections::HashMap;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::sync::{Semaphore, watch};
use tracing::{Instrument, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use wo_core::{
    AwaitRequest, ChildGroup, Failure, Join, LeasedTask, MAX_SPAWN_BATCH, OnFailure, Outcome,
    ParentClose, SpawnRequest, SubmitRequest, TaskId, TaskView,
};

use crate::client::Client;
use crate::propagation;

/// Same as `wo_telemetry::HISTORY`; the SDK does not depend on that crate.
const HISTORY: &str = "wo::history";

/// What a handler receives for one execution.
#[derive(Debug, Clone)]
pub struct TaskContext {
    /// Id of this execution. Stable across retries.
    pub id: TaskId,
    pub queue: String,
    /// 1 for the first execution, 2 for the first retry, and so on.
    pub attempt: u32,
    pub payload: Value,
    /// For a block of a multi-block task: the task's id.
    pub parent_id: Option<TaskId>,
    /// For a block of a multi-block task: the block's name. Dispatch on it.
    pub block: Option<String>,
    /// For a block: the task's input.
    pub task_payload: Value,
    /// For a block: results of the task's blocks that already succeeded, by name.
    pub results: Map<String, Value>,
    /// For a block of the task's `on_failure` steps: what went wrong.
    pub failure: Option<Failure>,
    /// Lease token of this attempt, also usable as a fencing token downstream: it is
    /// strictly larger for every new lease, so a system that remembers the largest token
    /// it has seen can reject writes from a stale worker.
    pub fencing_token: u64,
    checkpoints: HashMap<String, Value>,
    /// Children spawned per group by this run of the handler: where its next spawn starts.
    spawned: HashMap<String, u32>,
    client: Client,
    cancel: watch::Receiver<bool>,
}

impl TaskContext {
    /// Runs one sub-block: a step whose completion is recorded durably before the handler
    /// moves on. If an earlier attempt already completed it, `f` is not run and the saved
    /// output is returned instead, so a retried execution resumes after its last
    /// completed sub-block.
    ///
    /// `f` receives an idempotency key that is the same on every attempt. Pass it to the
    /// system the sub-block writes to: if the worker crashes after the write but before
    /// the checkpoint is saved, the sub-block runs again and the key lets that system
    /// drop the duplicate.
    ///
    /// Sub-blocks of one execution run one after another (this takes `&mut self`), and
    /// their names must be unique within the execution.
    pub async fn sub_block<T, F, Fut>(&mut self, name: &str, f: F) -> Result<T, HandlerError>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<T, HandlerError>>,
    {
        if let Some(saved) = self.checkpoints.get(name) {
            tracing::debug!(sub_block = name, "sub-block already completed; skipping");
            return serde_json::from_value(saved.clone()).map_err(|e| {
                HandlerError::fatal(format!("checkpoint {name} does not decode: {e}"))
            });
        }
        let span = tracing::info_span!(
            "task.sub_block",
            otel.name = format!("sub-block {name}"),
            sub_block = name
        );
        let out = f(self.idempotency_key(name)).instrument(span).await?;
        let value = serde_json::to_value(&out)
            .map_err(|e| HandlerError::fatal(format!("sub-block {name} output: {e}")))?;
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match self
                .client
                .checkpoint(self.id, self.fencing_token, name, &value)
                .await
            {
                Ok(_) => break,
                Err(err) if err.is_lease_lost() => {
                    return Err(HandlerError::lease_lost());
                }
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "checkpoint {name} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not save checkpoint {name}: {err}"
                        )));
                    }
                    tracing::warn!(%err, sub_block = name, "checkpoint failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
        self.checkpoints.insert(name.to_owned(), value);
        Ok(out)
    }

    /// Sleeps durably: the orchestrator ends this attempt's lease, frees the worker and runs
    /// the handler again from the start once `duration` has passed, also across restarts of
    /// the orchestrator or the worker. Return the error at once, with `?`:
    ///
    /// ```ignore
    /// ctx.sleep("cool-down", Duration::from_secs(600)).await?;
    /// ```
    ///
    /// When the handler runs again, this sleep is recorded under `name`, so the call returns
    /// `Ok(())` at once; put work that must not repeat before it into sub-blocks. Names are
    /// shared with sub-blocks and must be unique within the execution. A sleep does not use
    /// up an attempt, and the execution keeps its concurrency key while it sleeps.
    pub async fn sleep(&mut self, name: &str, duration: Duration) -> Result<(), HandlerError> {
        if self.checkpoints.contains_key(name) {
            return Ok(());
        }
        let ms = u64::try_from(duration.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match self
                .client
                .sleep(self.id, self.fencing_token, name, ms)
                .await
            {
                // Asleep, or ended; either way this attempt is over.
                Ok(_) => return Err(HandlerError::sleeping()),
                // A lost answer to an earlier try that put it to sleep also ends up here.
                Err(err) if err.is_lease_lost() => return Err(HandlerError::lease_lost()),
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "sleep {name} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not start sleep {name}: {err}"
                        )));
                    }
                    tracing::warn!(%err, sleep = name, "sleep failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Starts child tasks: ordinary tasks, with or without a plan, in any queue. Each call
    /// adds them to group `group`, numbered in the order given. Returns their ids once they
    /// are durable.
    ///
    /// Spawning is idempotent: when the handler runs again (after a wait, a crash or a
    /// retry), repeating the same calls in the same order creates no child twice. So keep
    /// what a run spawns the same on every run, and spawn before awaiting the group. A large
    /// list is sent in calls of 1,000, each its own store transaction.
    ///
    /// Unfinished children are cancelled when this execution ends; see [`Self::spawn_with`].
    pub async fn spawn(
        &mut self,
        group: &str,
        children: Vec<SubmitRequest>,
    ) -> Result<Vec<TaskId>, HandlerError> {
        self.spawn_with(group, children, ParentClose::Cancel).await
    }

    /// Like [`Self::spawn`], with what happens to unfinished children when this execution
    /// ends: `Cancel` them (the default) or `Abandon` them to run on.
    pub async fn spawn_with(
        &mut self,
        group: &str,
        children: Vec<SubmitRequest>,
        on_parent_close: ParentClose,
    ) -> Result<Vec<TaskId>, HandlerError> {
        let mut ids = Vec::with_capacity(children.len());
        let mut start = self.spawned.get(group).copied().unwrap_or(0);
        let mut rest = children.into_iter().peekable();
        while rest.peek().is_some() {
            let chunk: Vec<SubmitRequest> = rest.by_ref().take(MAX_SPAWN_BATCH).collect();
            let len = u32::try_from(chunk.len()).unwrap_or(u32::MAX);
            let request = SpawnRequest {
                lease_token: self.fencing_token,
                group: group.to_owned(),
                start,
                children: chunk,
                on_parent_close,
            };
            let ack = self
                .durably(&format!("spawn into {group}"), || {
                    self.client.spawn(self.id, &request)
                })
                .await?;
            ids.extend(ack.ids);
            start = start.saturating_add(len);
            self.spawned.insert(group.to_owned(), start);
        }
        Ok(ids)
    }

    /// Waits until every child of `group` succeeded, or one failed (the rest are then
    /// cancelled). Return the error at once, with `?`:
    ///
    /// ```ignore
    /// let ids = ctx.spawn("rows", rows).await?;
    /// let group = ctx.await_all("rows").await?;
    /// if group.outcome == Some(NodeStatus::Failed) { /* ... */ }
    /// ```
    ///
    /// If the join is not decided yet, the lease ends, the worker is freed, and the handler
    /// runs again from the start once it is; its spawns then answer from what is recorded and
    /// this call returns the group. The wait does not use up an attempt, and the execution
    /// keeps its concurrency key meanwhile. Put work that must not repeat before it into
    /// sub-blocks.
    pub async fn await_all(&self, group: &str) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::All, OnFailure::FailFast)
            .await
    }

    /// Waits for the first child of `group` to succeed; the rest are then cancelled.
    pub async fn await_any(&self, group: &str) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::Any, OnFailure::FailFast)
            .await
    }

    /// Waits until `n` children of `group` succeeded; the rest are then cancelled.
    pub async fn await_at_least(&self, group: &str, n: u32) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::AtLeast(n), OnFailure::FailFast)
            .await
    }

    /// Waits for a group of children with any join (see [`Self::await_all`]). The first
    /// await of a group fixes its join and closes it to new children.
    pub async fn await_children(
        &self,
        group: &str,
        join: Join,
        on_failure: OnFailure,
    ) -> Result<ChildGroup, HandlerError> {
        let request = AwaitRequest {
            lease_token: self.fencing_token,
            group: group.to_owned(),
            join,
            on_failure,
        };
        let group_now = self
            .durably(&format!("await {group}"), || {
                self.client.await_children(self.id, &request)
            })
            .await?;
        if group_now.outcome.is_some() {
            Ok(group_now)
        } else {
            // Waiting, or ended (it was cancelled); either way this attempt is over.
            Err(HandlerError::waiting())
        }
    }

    /// The children of `group`, in the order they were spawned, with their results.
    pub async fn children(&self, group: &str) -> Result<Vec<TaskView>, HandlerError> {
        let mut out = Vec::new();
        let mut start = 0;
        loop {
            let page = self
                .client
                .children(self.id, group, start, 1_000)
                .await
                .map_err(|e| HandlerError::retryable(format!("could not list {group}: {e}")))?;
            out.extend(page.children);
            match page.next {
                Some(next) => start = next,
                None => return Ok(out),
            }
        }
    }

    /// Sends a request that must be durable before the handler goes on, retrying brief
    /// outages. A lost lease or a refusal ends the attempt.
    async fn durably<T, F, Fut>(&self, what: &str, mut send: F) -> Result<T, HandlerError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, crate::client::ClientError>>,
    {
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match send().await {
                Ok(v) => return Ok(v),
                Err(err) if err.is_lease_lost() => return Err(HandlerError::lease_lost()),
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!("{what} was rejected: {err}")));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!("could not {what}: {err}")));
                    }
                    tracing::warn!(%err, ?backoff, "{what} failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Output of a sub-block completed by this or an earlier attempt.
    pub fn checkpoint(&self, name: &str) -> Option<&Value> {
        self.checkpoints.get(name)
    }

    /// Idempotency key for a sub-block: identical on every attempt of this execution.
    pub fn idempotency_key(&self, sub_block: &str) -> String {
        format!("{}:{sub_block}", self.id)
    }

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
    /// The lease was lost: another worker may own the execution now, so this one must
    /// stop without reporting.
    lease_lost: bool,
    /// The execution went to sleep: stop without reporting.
    sleeping: bool,
    /// The execution waits for its children: stop without reporting.
    waiting: bool,
}

impl HandlerError {
    fn lease_lost() -> Self {
        Self {
            lease_lost: true,
            ..Self::retryable("lease lost")
        }
    }

    fn sleeping() -> Self {
        Self {
            sleeping: true,
            ..Self::retryable("sleeping")
        }
    }

    fn waiting() -> Self {
        Self {
            waiting: true,
            ..Self::retryable("waiting for children")
        }
    }

    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
            lease_lost: false,
            sleeping: false,
            waiting: false,
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            retryable: false,
            ..Self::retryable(message)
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
        let worker_id: Arc<str> = self.config.worker_id.as_str().into();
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
                let worker_id = Arc::clone(&worker_id);
                tokio::spawn(async move {
                    execute(client, handler, task, worker_id).await;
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

async fn execute<H: Handler>(
    client: Client,
    handler: Arc<H>,
    task: LeasedTask,
    worker_id: Arc<str>,
) {
    let span = tracing::info_span!(
        "task.execute",
        otel.name = match &task.block {
            Some(b) => format!("execute {} {b}", task.queue),
            None => format!("execute {}", task.queue),
        },
        workflow.id = %task.parent_id.unwrap_or(task.id),
        activity = task.block.as_deref().unwrap_or(&task.queue),
        otel.kind = "consumer",
        task.id = %task.id,
        task.queue = %task.queue,
        attempt = task.attempt,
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
        let started = tokio::time::Instant::now();
        tracing::info!(
            target: HISTORY,
            status = "running",
            worker = &*worker_id,
            queue_wait_ms = task.queue_wait_ms,
            "activity started"
        );
        if !task.checkpoints.is_empty() {
            tracing::info!(
                completed = task.checkpoints.len(),
                "resuming after earlier attempts"
            );
        }
        let ctx = TaskContext {
            id: task.id,
            queue: task.queue.clone(),
            attempt: task.attempt,
            payload: task.payload.clone(),
            parent_id: task.parent_id,
            block: task.block.clone(),
            task_payload: task.task_payload.clone(),
            results: task.results.clone(),
            failure: task.failure.clone(),
            fencing_token: task.lease_token,
            checkpoints: task
                .checkpoints
                .iter()
                .map(|c| (c.name.clone(), c.output.clone()))
                .collect(),
            spawned: HashMap::new(),
            client: client.clone(),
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
        if let Err(e) = &result
            && e.sleeping
        {
            tracing::info!(
                target: HISTORY,
                status = "sleeping",
                worker = &*worker_id,
                "activity sleeps; the worker is free"
            );
            return;
        }
        if let Err(e) = &result
            && e.waiting
        {
            tracing::info!(
                target: HISTORY,
                status = "waiting",
                worker = &*worker_id,
                "activity waits for its children; the worker is free"
            );
            return;
        }
        if let Err(e) = &result
            && e.lease_lost
        {
            tracing::warn!("lease lost during a sub-block; abandoning execution");
            return;
        }
        let duration_ms = started.elapsed().as_millis() as u64;
        let outcome = match result {
            Ok(value) => {
                tracing::info!(
                    target: HISTORY,
                    status = "completed",
                    worker = &*worker_id,
                    duration_ms,
                    "activity completed"
                );
                span.record("task.outcome", "success");
                Outcome::Success { result: value }
            }
            Err(e) => {
                span.record(
                    "task.outcome",
                    if e.retryable {
                        "retryable_error"
                    } else {
                        "fatal_error"
                    },
                );
                span.record("otel.status_code", "ERROR");
                tracing::warn!(
                    target: HISTORY,
                    status = "failed",
                    worker = &*worker_id,
                    duration_ms,
                    error = %e.message,
                    retryable = e.retryable,
                    "attempt failed"
                );
                Outcome::Failure {
                    // The orchestrator refuses NUL characters, which it cannot store.
                    error: e.message.replace('\0', "\u{FFFD}"),
                    retryable: e.retryable,
                }
            }
        };
        report(&client, &task, outcome).await;
    }
    .instrument(span)
    .await;
}

/// Reports an outcome. Finished work must not be lost to a brief outage, so this retries
/// for as long as the lease can still be held. If the orchestrator refuses the outcome
/// itself, the execution is reported as failed instead of running again to the same end.
async fn report(client: &Client, task: &LeasedTask, mut outcome: Outcome) {
    let give_up = tokio::time::Instant::now() + Duration::from_millis(task.lease_ms);
    let mut backoff = Duration::from_millis(100);
    let mut retried = false;
    let mut rejected = false;
    loop {
        match client.complete(task.id, task.lease_token, &outcome).await {
            Ok(_) => return,
            Err(err) if err.is_lease_lost() => {
                if retried {
                    tracing::info!("lease no longer held; an earlier report was probably recorded");
                } else {
                    tracing::warn!("lease lost before the outcome was reported");
                }
                return;
            }
            Err(err) if err.is_rejected() => {
                tracing::warn!(%err, "the orchestrator rejected the outcome");
                if rejected {
                    return;
                }
                rejected = true;
                outcome = Outcome::Failure {
                    error: format!("outcome rejected: {err}"),
                    retryable: matches!(
                        outcome,
                        Outcome::Failure {
                            retryable: true,
                            ..
                        }
                    ),
                };
            }
            Err(err) => {
                if tokio::time::Instant::now() + backoff >= give_up {
                    tracing::warn!(%err, "could not report completion; the task will be retried after its lease expires");
                    return;
                }
                tracing::warn!(%err, ?backoff, "could not report completion; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
                retried = true;
            }
        }
    }
}
