use crate::model::TaskId;

/// Errors returned by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("task {0} not found")]
    NotFound(TaskId),
    /// The caller's lease token is stale: the lease expired and the task was re-leased or finished.
    #[error("lease for task {0} is no longer held by this worker")]
    LeaseLost(TaskId),
    #[error("invalid request: {0}")]
    Invalid(String),
    /// Too much unfinished work is held in memory; send the request again later.
    #[error("overloaded: {0}")]
    Overloaded(String),
    /// The queue refuses new tasks (it is being drained or was paused with `reject_submits`).
    #[error("queue {0} does not accept new tasks")]
    QueueClosed(String),
}
