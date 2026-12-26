//! Rust SDK for the worker orchestrator.
//!
//! - [`Client`] submits tasks, waits for results, cancels and configures queues.
//! - [`Worker`] pulls tasks for a queue and runs a [`Handler`] on each, with
//!   heartbeats, credits-based flow control and trace propagation.
//! - A task can be a plan of blocks ([`Step`]): blocks run in sequence or in parallel,
//!   each as its own execution. Inside an execution, [`TaskContext::sub_block`] records
//!   checkpoints, so a retried execution resumes after the last completed sub-block.
//!
//! Trace context of the current `tracing` span is sent as a W3C `traceparent`, so a trace
//! runs from the submitting service through the orchestrator into the handler.

mod client;
mod propagation;
mod worker;

pub use client::{Client, ClientError};
pub use wo_core::{
    BlockSpec, BlockState, BlockView, Checkpoint, EffectiveRetry, FailedBlock, Failure, Join,
    LeasedTask, OnFailure, Outcome, ParallelSpec, QueueConfig, QueueStats, RetryPolicy, Step,
    SubmitRequest, TaskId, TaskState, TaskView,
};
pub use worker::{Handler, HandlerError, TaskContext, Worker, WorkerConfig};
