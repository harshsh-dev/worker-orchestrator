//! Domain types shared by the scheduler, the server API and the SDK.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::plan::{BlockState, NodeStatus, Step};

/// Identifier of a task. Stable across retries.
pub type TaskId = Uuid;

/// Lifecycle state of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    /// Waiting for a concurrency permit (or for its concurrency key to free up).
    Queued,
    /// Leased to a worker and executing.
    Running,
    /// Failed with a retryable error; waiting for its backoff to elapse.
    RetryWait,
    /// Waiting for a timer: a delayed start (`delay_ms`) or a durable sleep of its handler.
    /// Holds no worker, lease or permit.
    Sleeping,
    /// Waiting for child tasks it spawned (see `Scheduler::await_children`). Holds no
    /// worker, lease or permit.
    Waiting,
    Succeeded,
    /// Failed permanently (non-retryable error, or attempts exhausted). Dead-lettered.
    Failed,
    Cancelled,
    /// Was not started before its start deadline.
    Expired,
}

impl TaskState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled | TaskState::Expired
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TaskState::Queued => "queued",
            TaskState::Running => "running",
            TaskState::RetryWait => "retry_wait",
            TaskState::Sleeping => "sleeping",
            TaskState::Waiting => "waiting",
            TaskState::Succeeded => "succeeded",
            TaskState::Failed => "failed",
            TaskState::Cancelled => "cancelled",
            TaskState::Expired => "expired",
        }
    }
}

/// Per-queue limits and defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueConfig {
    /// Maximum executions running at once in this queue. The rest wait.
    pub max_running: u32,
    /// Maximum executions running at once per concurrency key (1 = strictly serial per key).
    pub max_per_key: u32,
    /// Lease duration. A worker must heartbeat or complete within this time.
    pub lease_ms: u64,
    /// Default attempts per task, including the first.
    pub max_attempts: u32,
    /// Base retry backoff; doubles each attempt, capped at 60 s.
    pub retry_backoff_ms: u64,
    /// How long after a task finished its idempotency key still returns that task instead
    /// of starting a new one. Outlasts the retention of the task itself: once the task is
    /// removed, the key keeps a compact record of its outcome. 0 = only while the task is kept.
    pub idempotency_ttl_ms: u64,
    /// Paused: workers get no new tasks, running ones finish. Changed only by
    /// `Scheduler::control_queue`; `configure_queue` keeps the current value.
    pub paused: bool,
    /// New tasks are refused (`Error::QueueClosed`); a known idempotency key still returns its
    /// task. Changed like `paused`.
    pub reject_submits: bool,
}

/// Default for [`QueueConfig::idempotency_ttl_ms`]: 7 days.
pub const DEFAULT_IDEMPOTENCY_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// Longest [`QueueConfig::idempotency_ttl_ms`]: 400 days.
pub const MAX_IDEMPOTENCY_TTL_MS: u64 = 400 * 24 * 60 * 60 * 1000;

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_running: 100,
            max_per_key: 1,
            lease_ms: 30_000,
            max_attempts: 3,
            retry_backoff_ms: 500,
            idempotency_ttl_ms: DEFAULT_IDEMPOTENCY_TTL_MS,
            paused: false,
            reject_submits: false,
        }
    }
}

/// A request to run a task.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SubmitRequest {
    pub queue: String,
    #[serde(default)]
    pub payload: Value,
    /// Tasks sharing a key are limited by the queue's `max_per_key` and keep arrival order.
    /// For a task with a plan, the key is held from its first block to the end of its last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    /// Resubmitting with the same key (per queue) returns the original task instead of a new one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// How long after the task finished its `idempotency_key` keeps returning it, instead of
    /// the queue's `idempotency_ttl_ms`. 0 = only while the task is kept (`RETENTION_SECS`):
    /// enough for a key that only makes a retried submit safe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_ttl_ms: Option<u64>,
    /// Higher runs first. Default 0.
    #[serde(default)]
    pub priority: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// If the task has not started within this many milliseconds, it expires instead of running late.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_deadline_ms: Option<u64>,
    /// Starts the task this many milliseconds after the submit, not at once. It waits as
    /// `sleeping`, holding nothing. With a plan, the whole task waits. Must be shorter than
    /// `start_deadline_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u64>,
    /// Longest one attempt may run, even while its worker heartbeats. Then the attempt fails
    /// and is retried like any error. For a task with a plan: the default of its blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Longest all attempts together may take, counted from the first start. Then the
    /// execution fails without another retry. For a task with a plan: the default of its blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u64>,
    /// W3C traceparent of the submitter. Usually filled in by the server from request headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<String>,
    /// Blocks to run, in sequence or in parallel. Without a plan the task is a single
    /// block that runs `payload` on `queue`. With a plan, `queue`, `priority` and
    /// `max_attempts` are defaults for its blocks, and `payload` is the task input
    /// every block receives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<Step>,
    /// Steps to run if the plan fails, or is cancelled after a worker took one of its
    /// blocks. They start once every block of the plan has stopped, and get a [`Failure`].
    /// The task ends after them, still as failed or cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<Step>,
    /// How failed attempts are retried; for a multi-block task, the default of its blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
}

/// How a task's (or block's) failed attempts are retried. Unset fields come from the level
/// above: a block's from its task, a task's from its queue (`retry_backoff_ms`,
/// `max_attempts`), then the defaults (multiplier 2, at most 60 s).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Wait before the second attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_ms: Option<u64>,
    /// Each further wait is this many times the one before (at least 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multiplier: Option<f64>,
    /// Longest wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ms: Option<u64>,
    /// Attempts in all, the first included. Same as `max_attempts` beside it; set one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// A failure whose error starts with one of these is not retried, even if the worker
    /// marked it retryable (for example `"ValidationError"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_retryable_errors: Option<Vec<String>>,
}

impl RetryPolicy {
    /// This policy, with unset fields taken from `base`.
    pub fn or(&self, base: &RetryPolicy) -> RetryPolicy {
        RetryPolicy {
            initial_ms: self.initial_ms.or(base.initial_ms),
            multiplier: self.multiplier.or(base.multiplier),
            max_ms: self.max_ms.or(base.max_ms),
            max_attempts: self.max_attempts.or(base.max_attempts),
            non_retryable_errors: self
                .non_retryable_errors
                .clone()
                .or_else(|| base.non_retryable_errors.clone()),
        }
    }

    /// True if a failure with this error must not be retried.
    pub fn refuses(&self, error: &str) -> bool {
        self.non_retryable_errors
            .as_ref()
            .is_some_and(|list| list.iter().any(|p| error.starts_with(p.as_str())))
    }
}

/// The retry policy a task uses, every field resolved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveRetry {
    pub initial_ms: u64,
    pub multiplier: f64,
    pub max_ms: u64,
    pub max_attempts: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub non_retryable_errors: Vec<String>,
}

impl EffectiveRetry {
    /// Wait before the attempt after attempt number `attempt` (1 for the first).
    pub fn backoff(&self, attempt: u32) -> std::time::Duration {
        let exp = i32::try_from(attempt.saturating_sub(1)).unwrap_or(i32::MAX);
        #[allow(clippy::cast_precision_loss)]
        let ms = self.initial_ms as f64 * self.multiplier.powi(exp);
        #[allow(clippy::cast_precision_loss)]
        let max = self.max_ms as f64;
        if ms.is_nan() || ms >= max {
            std::time::Duration::from_millis(self.max_ms)
        } else {
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            std::time::Duration::from_millis(ms as u64)
        }
    }
}

/// Why the plan of a task did not succeed, for the blocks of its `on_failure` steps.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Failure {
    /// The task was cancelled; otherwise a block failed.
    pub cancelled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Blocks that started and did not succeed. Their work may be done in part or, if only
    /// the answer got lost, completely.
    #[serde(default)]
    pub blocks: Vec<FailedBlock>,
}

/// A block that started and did not succeed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FailedBlock {
    pub name: String,
    /// `failed` or `cancelled`.
    pub state: BlockState,
    /// The block's execution. Its sub-blocks used the idempotency keys `<run_id>:<name>`.
    pub run_id: TaskId,
    /// How many times a worker took it. 0: it never ran.
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Sub-blocks it completed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,
}

impl FailedBlock {
    /// The key its sub-block `name` ran with, for example to look up or reverse a payment.
    pub fn idempotency_key(&self, name: &str) -> String {
        format!("{}:{name}", self.run_id)
    }
}

/// Public view of one block of a multi-block task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockView {
    pub name: String,
    pub state: BlockState,
    /// The scheduler execution that runs this block (its attempts, lease and checkpoints).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Public view of a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskView {
    pub id: TaskId,
    pub queue: String,
    pub state: TaskState,
    pub attempt: u32,
    pub max_attempts: u32,
    pub priority: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// For a block execution: the multi-block task it belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<TaskId>,
    /// For a block execution: the block's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block: Option<String>,
    /// Sub-blocks completed so far, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,
    /// For a multi-block task: its blocks in plan order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Vec<BlockView>>,
    /// True when the task itself was removed after its retention and only its idempotency
    /// record is left: the state is final, but result, error and blocks are gone.
    #[serde(default, skip_serializing_if = "is_false")]
    pub archived: bool,
    /// The retry policy in effect (in task details).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<EffectiveRetry>,
    /// While waiting for a retry: when it starts (unix ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at_ms: Option<u64>,
    /// Milliseconds since the Unix epoch. Set on archived tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    /// For a child task: the execution that spawned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_by: Option<SpawnedBy>,
    /// For an execution that spawned child tasks: its groups of children.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ChildGroup>,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // serde passes a reference
fn is_false(b: &bool) -> bool {
    !*b
}

/// What an idempotency key keeps of its task after the task was removed: enough to answer
/// a repeated submit with the original task instead of running it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyRecord {
    pub queue: String,
    pub key: String,
    /// True for a task with a plan. Keys of tasks with and without a plan are separate.
    pub graph: bool,
    pub task_id: TaskId,
    pub state: TaskState,
    pub attempt: u32,
    pub max_attempts: u32,
    pub priority: u8,
    pub created_at_ms: u64,
    pub finished_at_ms: u64,
    /// After this, the key may start a new task.
    pub expires_at_ms: u64,
}

impl KeyRecord {
    pub fn view(&self) -> TaskView {
        TaskView {
            id: self.task_id,
            queue: self.queue.clone(),
            state: self.state,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
            priority: self.priority,
            concurrency_key: None,
            result: None,
            error: None,
            created_at_ms: self.created_at_ms,
            parent_id: None,
            block: None,
            checkpoints: Vec::new(),
            blocks: None,
            archived: true,
            retry: None,
            next_retry_at_ms: None,
            finished_at_ms: Some(self.finished_at_ms),
            spawned_by: None,
            children: Vec::new(),
        }
    }
}

/// A completed sub-block: a resume point inside one block execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub name: String,
    #[serde(default)]
    pub output: Value,
    /// Attempt that recorded it.
    pub attempt: u32,
    pub at_ms: u64,
}

/// A task handed to a worker under a lease.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeasedTask {
    pub id: TaskId,
    pub queue: String,
    pub attempt: u32,
    pub payload: Value,
    /// Also the fencing token: it grows with every lease, never repeats, and every write
    /// for this execution (heartbeat, checkpoint, complete) must carry it. Pass it to
    /// downstream systems that can reject writes from a stale holder.
    pub lease_token: u64,
    pub lease_ms: u64,
    /// How long this attempt was ready before a worker took it.
    #[serde(default)]
    pub queue_wait_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<String>,
    /// For a block execution: the multi-block task it belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<TaskId>,
    /// For a block execution: the block's name, for the handler to dispatch on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block: Option<String>,
    /// For a block execution: the task's input.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub task_payload: Value,
    /// For a block execution: results of the task's blocks that already succeeded, by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub results: Map<String, Value>,
    /// For a block of a task's `on_failure` steps: what went wrong.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
    /// Sub-blocks completed by earlier attempts. The handler skips them and resumes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,
}

/// Result reported by a worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Success {
        #[serde(default)]
        result: Value,
    },
    Failure {
        error: String,
        #[serde(default)]
        retryable: bool,
    },
}

/// Snapshot of one queue, for metrics and the API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStats {
    pub name: String,
    pub max_running: u32,
    pub running: u32,
    /// Ready to run as soon as a permit frees.
    pub ready: usize,
    /// Blocked behind another task with the same concurrency key.
    pub key_blocked: usize,
    /// Waiting for a retry backoff.
    pub retry_wait: usize,
    /// Waiting for a timer: a delayed start or a durable sleep.
    #[serde(default)]
    pub sleeping: usize,
    /// Waiting in the store, not in memory: loaded as the tasks ahead of them start.
    #[serde(default)]
    pub paged: u64,
    /// Workers get no new tasks.
    #[serde(default)]
    pub paused: bool,
    /// New tasks are refused.
    #[serde(default)]
    pub reject_submits: bool,
}

/// An operator's action on a queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueAction {
    /// Stop handing out tasks (and, if asked, refuse new ones).
    Pause,
    /// Refuse new tasks; queued ones still run, until the queue is empty.
    Drain,
    /// Hand out tasks and accept new ones again.
    Resume,
}

impl QueueAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Drain => "drain",
            Self::Resume => "resume",
        }
    }
}

/// Who did what to a queue, when and why, and the state it left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Unique per action, so writing it twice (a retried store write) stores it once.
    #[serde(default = "Uuid::nil")]
    pub entry_id: Uuid,
    pub at_ms: u64,
    pub actor: String,
    pub action: QueueAction,
    pub queue: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// State after the action.
    pub paused: bool,
    pub reject_submits: bool,
}

/// Durable snapshot of a task: everything needed to rebuild the scheduler after a restart.
/// Times are milliseconds since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: TaskId,
    pub queue: String,
    pub state: TaskState,
    pub payload: Value,
    pub concurrency_key: Option<String>,
    pub idempotency_key: Option<String>,
    /// Overrides the queue's `idempotency_ttl_ms`.
    #[serde(default)]
    pub idempotency_ttl_ms: Option<u64>,
    pub priority: u8,
    pub attempt: u32,
    pub max_attempts: u32,
    pub seq: u64,
    pub created_at_ms: u64,
    pub start_deadline_ms: Option<u64>,
    pub retry_at_ms: Option<u64>,
    pub lease_token: Option<u64>,
    pub lease_expires_ms: Option<u64>,
    pub cancel_requested: bool,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub trace_context: Option<String>,
    pub finished_at_ms: Option<u64>,
    /// For a block execution: the multi-block task it belongs to, and the block's name.
    pub parent_id: Option<TaskId>,
    pub block: Option<String>,
    pub checkpoints: Vec<Checkpoint>,
    /// Time limits, if the execution has any.
    #[serde(default)]
    pub timeouts: Option<Timeouts>,
    /// Retry settings of its own, beside the queue's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
    /// When a sleeping execution wakes up.
    #[serde(default)]
    pub wake_at_ms: Option<u64>,
    /// For a child task: the execution that spawned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_by: Option<SpawnedBy>,
    /// For an execution that spawned child tasks: its groups of children.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ChildGroup>,
}

/// Most children one spawn call may create. A larger fan-out is sent in several calls,
/// each its own store transaction.
pub const MAX_SPAWN_BATCH: usize = 1_000;
/// Most children in one group.
pub const MAX_GROUP_CHILDREN: u32 = 1_000_000;
/// Most groups of children one execution may spawn.
pub const MAX_CHILD_GROUPS: usize = 100;

/// What happens to unfinished children when the execution that spawned them ends, however
/// it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentClose {
    /// Cancel them.
    #[default]
    Cancel,
    /// Let them run to their end.
    Abandon,
}

/// A running execution asks to start child tasks in group `group`. Children are numbered
/// in the order they are spawned, from 0; `start` is the number of the first one here. A
/// call is idempotent: children whose number the group already has are not created again,
/// so a handler that runs again after a crash can repeat its spawns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpawnRequest {
    pub lease_token: u64,
    pub group: String,
    #[serde(default)]
    pub start: u32,
    /// Ordinary submits, with or without a plan. They may not set an `idempotency_key`.
    pub children: Vec<SubmitRequest>,
    /// Set by the first spawn of the group; later ones must agree.
    #[serde(default)]
    pub on_parent_close: ParentClose,
}

/// Answer to a spawn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnAck {
    /// The ids of the children of the request, in order.
    pub ids: Vec<TaskId>,
    /// Children in the group so far.
    pub spawned: u32,
    pub cancel_requested: bool,
}

/// A running execution waits for a group of its children.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AwaitRequest {
    pub lease_token: u64,
    pub group: String,
    /// How many children must succeed; `at_least` counts the children spawned so far.
    #[serde(default)]
    pub join: crate::plan::Join,
    #[serde(default)]
    pub on_failure: crate::plan::OnFailure,
}

/// Answer to an await.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitAck {
    /// The group, with `outcome` set if its join is decided: the handler then goes on.
    /// Otherwise the execution's lease has ended: it waits, or it ended (it was cancelled).
    pub group: ChildGroup,
}

/// A page of the children of one group (`GET /v1/tasks/{id}/children`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChildrenPage {
    pub group: ChildGroup,
    /// Children in number order. One removed after its retention is left out.
    pub children: Vec<TaskView>,
    /// `start` of the next page, if there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u32>,
}

/// Link from a child task to the execution that spawned it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnedBy {
    pub parent: TaskId,
    pub group: String,
    /// Number of the child in its group, from 0.
    pub index: u32,
    #[serde(default)]
    pub on_parent_close: ParentClose,
}

/// A group of child tasks of one execution, and how far they got. Counts only grow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildGroup {
    pub name: String,
    /// Children created so far.
    pub spawned: u32,
    pub succeeded: u32,
    /// Failed or expired.
    pub failed: u32,
    pub cancelled: u32,
    #[serde(default)]
    pub on_parent_close: ParentClose,
    /// Set by the first await: from then on the group takes no new children.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<crate::plan::Join>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<crate::plan::OnFailure>,
    /// Set once the join is decided. Final: later ends of children only change the counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<NodeStatus>,
}

impl ChildGroup {
    pub fn new(name: String, on_parent_close: ParentClose) -> Self {
        Self {
            name,
            spawned: 0,
            succeeded: 0,
            failed: 0,
            cancelled: 0,
            on_parent_close,
            join: None,
            on_failure: None,
            outcome: None,
        }
    }

    /// Children that have ended.
    pub fn finished(&self) -> u32 {
        self.succeeded
            .saturating_add(self.failed)
            .saturating_add(self.cancelled)
    }

    /// True while a child has not ended.
    pub fn has_unfinished(&self) -> bool {
        self.finished() < self.spawned
    }

    /// The join's outcome from the counts, if it is decided. `None` before the first await.
    pub fn evaluate(&self) -> Option<NodeStatus> {
        use crate::plan::{Join, OnFailure};
        let n = self.spawned;
        let need = match self.join? {
            Join::All => n,
            Join::Any => 1,
            Join::AtLeast(k) => k,
        };
        let bad = self.failed.saturating_add(self.cancelled);
        if self.succeeded >= need {
            Some(NodeStatus::Succeeded)
        } else if bad > n.saturating_sub(need) {
            match self.on_failure.unwrap_or_default() {
                OnFailure::FailFast => Some(NodeStatus::Failed),
                OnFailure::WaitAll if !self.has_unfinished() => Some(NodeStatus::Failed),
                OnFailure::WaitAll => None,
            }
        } else {
            None
        }
    }
}

/// Time limits of an execution and their current deadlines. Durations in milliseconds,
/// deadlines in milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Timeouts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u64>,
    /// End of the current attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_deadline_ms: Option<u64>,
    /// End of all attempts; set when the first one starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_deadline_ms: Option<u64>,
}

/// Longest `timeout_ms` or `max_duration_ms`: 30 days.
pub const MAX_TIMEOUT_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Longest `delay_ms` or sleep: 365 days.
pub const MAX_DELAY_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// Answer to a durable sleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SleepAck {
    /// When the execution wakes up and its handler runs again. `None` when it ended instead:
    /// it was cancelled, or the sleep would end after its `max_duration_ms`.
    pub wake_at_ms: Option<u64>,
}

/// Durable snapshot of a multi-block task: its plan and the progress of every block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphRecord {
    pub id: TaskId,
    pub queue: String,
    pub state: TaskState,
    pub payload: Value,
    pub plan: Step,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<Step>,
    /// Default retry settings of its blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
    pub idempotency_key: Option<String>,
    /// Overrides the queue's `idempotency_ttl_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_ttl_ms: Option<u64>,
    #[serde(default)]
    pub concurrency_key: Option<String>,
    /// Submit order, shared with tasks; orders tasks waiting on a key.
    #[serde(default)]
    pub seq: u64,
    /// Only set while the task waits to start.
    #[serde(default)]
    pub start_deadline_ms: Option<u64>,
    pub priority: u8,
    pub max_attempts: Option<u32>,
    /// Defaults of the blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_ms: Option<u64>,
    /// While the task waits for its `delay_ms`: when it starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_at_ms: Option<u64>,
    pub trace_context: Option<String>,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub cancel_requested: bool,
    pub error: Option<String>,
    /// Per block, in plan order.
    pub block_states: Vec<BlockState>,
    pub block_runs: Vec<Option<TaskId>>,
    pub block_results: Vec<Option<Value>>,
    pub block_errors: Vec<Option<String>>,
    /// Decided outcome per plan node (see `plan::Graph`).
    pub decided: Vec<Option<NodeStatus>>,
    /// For a child task: the execution that spawned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_by: Option<SpawnedBy>,
}

/// A state change the scheduler asks the store to persist. Applied in order.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    UpsertQueue {
        name: String,
        config: QueueConfig,
    },
    UpsertTask(Box<TaskRecord>),
    DeleteTask(TaskId),
    UpsertGraph(Box<GraphRecord>),
    DeleteGraph(TaskId),
    /// Keeps an idempotency key after its task is removed. Comes in the same batch as the
    /// task's deletion, so the store always has one or the other.
    ArchiveKey(Box<KeyRecord>),
    /// A new task that is not held in memory: the store keeps it until it is paged in.
    PageOutTask(Box<TaskRecord>),
    /// A new multi-block task that is not held in memory.
    PageOutGraph(Box<GraphRecord>),
    /// A task (or multi-block task) failed for good: kept to be looked at and replayed.
    DeadLetter(Box<DeadLetter>),
    /// An operator acted on a queue.
    Audit(Box<AuditEntry>),
}

/// A task or multi-block task as the store holds it.
#[derive(Debug, Clone, PartialEq)]
pub enum Stored {
    Task(Box<TaskRecord>),
    Graph(Box<GraphRecord>),
}

/// What to page in for one queue: up to `limit` waiting tasks (and as many multi-block tasks)
/// that are not in memory, highest priority first, then in submit order. A task with a
/// concurrency key comes only once fewer than `max_per_key` earlier tasks of its key are
/// still waiting to start, so per-key order holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageRequest {
    pub queue: String,
    pub limit: usize,
    pub max_per_key: u32,
}

/// A top-level task, or multi-block task, that failed for good: what it was submitted with,
/// to replay it, and how it ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeadLetter {
    pub id: TaskId,
    pub queue: String,
    /// True for a multi-block task.
    pub graph: bool,
    pub error: Option<String>,
    /// Attempts made (of the task; 0 for a multi-block task).
    pub attempts: u32,
    pub created_at_ms: u64,
    pub failed_at_ms: u64,
    /// The submit, as it was made.
    pub request: SubmitRequest,
}

/// Number of tasks of a queue and priority that wait in the store, not in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PagedCount {
    pub queue: String,
    pub priority: u8,
    pub count: u64,
}
