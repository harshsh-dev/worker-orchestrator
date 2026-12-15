//! Domain types shared by the scheduler, the server API and the SDK.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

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
}

/// A task handed to a worker under a lease.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeasedTask {
    pub id: TaskId,
    pub queue: String,
    pub attempt: u32,
    pub payload: Value,
    pub lease_token: u64,
    pub lease_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<String>,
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
}

/// A state change the scheduler asks the store to persist. Applied in order.
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    UpsertQueue { name: String, config: QueueConfig },
    UpsertTask(Box<TaskRecord>),
    DeleteTask(TaskId),
}
