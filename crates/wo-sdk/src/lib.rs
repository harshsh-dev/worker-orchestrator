//! Rust SDK for the worker orchestrator.
//!
//! - [`Client`] submits tasks, waits for results, cancels and configures queues.
//! - [`Worker`] pulls tasks for a queue and runs a [`Handler`] on each, with
//!   heartbeats, credits-based flow control and trace propagation.
//! - A task can be a plan of blocks ([`Step`]): blocks run in sequence or in parallel,
//!   each as its own execution. Inside an execution, [`TaskContext::sub_block`] records
//!   checkpoints, so a retried execution resumes after the last completed sub-block.
//! - A handler can also spawn child tasks at run time ([`TaskContext::spawn`]) and wait for
//!   them ([`TaskContext::await_all`]), without holding a worker while they run.
//!
//! Trace context of the current `tracing` span is sent as a W3C `traceparent`, so a trace
//! runs from the submitting service through the orchestrator into the handler.

mod client;
mod propagation;
mod worker;

pub use client::{Client, ClientError};
pub use wo_core::{
    BlockSpec, BlockState, BlockView, Checkpoint, ChildGroup, ChildrenPage, EffectiveRetry,
    FailedBlock, Failure, Join, LeasedTask, NodeStatus, OnFailure, Outcome, ParallelSpec,
    ParentClose, QueueConfig, QueueStats, RetryPolicy, SpawnedBy, Step, SubmitRequest, TaskId,
    TaskState, TaskView,
};
pub use worker::{Handler, HandlerError, TaskContext, Worker, WorkerConfig};
