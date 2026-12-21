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
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_running: 100,
            max_per_key: 1,
            lease_ms: 30_000,
            max_attempts: 3,
            retry_backoff_ms: 500,
        }
    }
}

/// A request to run a task.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
    /// Higher runs first. Default 0.
    #[serde(default)]
    pub priority: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
    /// If the task has not started within this many milliseconds, it expires instead of running late.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_deadline_ms: Option<u64>,
    /// W3C traceparent of the submitter. Usually filled in by the server from request headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<String>,
    /// Blocks to run, in sequence or in parallel. Without a plan the task is a single
    /// block that runs `payload` on `queue`. With a plan, `queue`, `priority` and
    /// `max_attempts` are defaults for its blocks, and `payload` is the task input
    /// every block receives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<Step>,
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
}

/// Durable snapshot of a multi-block task: its plan and the progress of every block.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphRecord {
    pub id: TaskId,
    pub queue: String,
    pub state: TaskState,
    pub payload: Value,
    pub plan: Step,
    pub idempotency_key: Option<String>,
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
}

/// A state change the scheduler asks the store to persist. Applied in order.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    UpsertQueue { name: String, config: QueueConfig },
    UpsertTask(Box<TaskRecord>),
    DeleteTask(TaskId),
    UpsertGraph(Box<GraphRecord>),
    DeleteGraph(TaskId),
}
