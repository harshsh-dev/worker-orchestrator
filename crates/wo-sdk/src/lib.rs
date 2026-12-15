//! Rust SDK for the worker orchestrator.
//!
//! - [`Client`] submits tasks, waits for results, cancels and configures queues.
//! - [`Worker`] pulls tasks for a queue and runs a [`Handler`] on each, with
//!   heartbeats, credits-based flow control and trace propagation.
//!
//! Trace context of the current `tracing` span is sent as a W3C `traceparent`, so a trace
//! runs from the submitting service through the orchestrator into the handler.

mod client;
mod propagation;
mod worker;

pub use client::{Client, ClientError};
pub use wo_core::{
    LeasedTask, Outcome, QueueConfig, QueueStats, SubmitRequest, TaskId, TaskState, TaskView,
};
pub use worker::{Handler, HandlerError, TaskContext, Worker, WorkerConfig};
