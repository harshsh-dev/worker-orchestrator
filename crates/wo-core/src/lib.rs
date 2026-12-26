//! Core domain of the worker orchestrator: task model and scheduler state machine.
//! No I/O and no async runtime, so it can be tested deterministically.

pub mod error;
pub mod model;
mod packed;
pub mod plan;
pub mod scheduler;
mod validate;

pub use error::Error;
pub use model::*;
pub use plan::{BlockSpec, BlockState, Join, NodeStatus, OnFailure, ParallelSpec, Step};
pub use scheduler::{CheckpointAck, Event, HeartbeatAck, RunRef, Scheduler, child_id_of};

#[cfg(test)]
mod dead_letter_tests;
#[cfg(test)]
mod fanout_tests;
#[cfg(test)]
mod graph_tests;
#[cfg(test)]
mod paging_tests;
#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod queue_control_tests;
#[cfg(test)]
mod retry_policy_tests;
#[cfg(test)]
mod tests;
