//! Worker orchestrator server: HTTP API, shared state and metrics. The binary in
//! `main.rs` wires these to configuration, the store and telemetry; tests use them
//! directly to run a server in-process.

pub mod api;
pub mod dead;
pub mod history;
pub mod metrics;
pub mod state;
