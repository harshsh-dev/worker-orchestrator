//! Core domain of the worker orchestrator: task model and scheduler state machine.
//! No I/O and no async runtime, so it can be tested deterministically.

pub mod error;
pub mod model;
pub mod scheduler;

pub use error::Error;
pub use model::*;
pub use scheduler::{Event, HeartbeatAck, Scheduler};

#[cfg(test)]
mod tests;
