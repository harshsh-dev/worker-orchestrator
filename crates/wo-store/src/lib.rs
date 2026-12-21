//! Durable storage for the orchestrator.
//!
//! The scheduler stays the decision maker; the store keeps a durable copy of every task
//! and queue so the scheduler can be rebuilt after a restart. Changes arrive as full
//! snapshots in order, so applying a batch is idempotent and the latest write wins.

mod postgres;

use std::future::Future;

use wo_core::{Change, GraphRecord, QueueConfig, TaskRecord};

pub use postgres::PgStore;

/// Everything needed to rebuild the scheduler.
#[derive(Debug, Default, Clone)]
pub struct Snapshot {
    pub queues: Vec<(String, QueueConfig)>,
    pub tasks: Vec<TaskRecord>,
    pub graphs: Vec<GraphRecord>,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("corrupt row for task {id}: {reason}")]
    Corrupt { id: String, reason: String },
    /// Permanent: this store will never write again.
    #[error("another orchestrator has taken over this database")]
    NotOwner,
}

/// Port for durable storage. Implementations must apply a batch atomically.
pub trait Store: Send + Sync + 'static {
    fn load(&self) -> impl Future<Output = Result<Snapshot, StoreError>> + Send;
    fn apply(&self, changes: &[Change]) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// Merges a sequence of changes into the minimal equivalent batch: the last snapshot of each
/// task (or multi-block task) wins, and a deletion cancels earlier snapshots of it.
pub fn coalesce(changes: Vec<Change>) -> Vec<Change> {
    use std::collections::HashMap;
    let mut queues: HashMap<String, QueueConfig> = HashMap::new();
    let mut tasks: HashMap<uuid::Uuid, Option<Box<TaskRecord>>> = HashMap::new();
    let mut graphs: HashMap<uuid::Uuid, Option<Box<GraphRecord>>> = HashMap::new();
    let mut order = Vec::new();
    let mut graph_order = Vec::new();
    for c in changes {
        match c {
            Change::UpsertQueue { name, config } => {
                queues.insert(name, config);
            }
            Change::UpsertTask(r) => {
                if !tasks.contains_key(&r.id) {
                    order.push(r.id);
                }
                tasks.insert(r.id, Some(r));
            }
            Change::DeleteTask(id) => {
                if !tasks.contains_key(&id) {
                    order.push(id);
                }
                tasks.insert(id, None);
            }
            Change::UpsertGraph(r) => {
                if !graphs.contains_key(&r.id) {
                    graph_order.push(r.id);
                }
                graphs.insert(r.id, Some(r));
            }
            Change::DeleteGraph(id) => {
                if !graphs.contains_key(&id) {
                    graph_order.push(id);
                }
                graphs.insert(id, None);
            }
        }
    }
    let mut out: Vec<Change> = queues
        .into_iter()
        .map(|(name, config)| Change::UpsertQueue { name, config })
        .collect();
    let mut upserts = Vec::new();
    for id in graph_order {
        match graphs.remove(&id) {
            Some(Some(r)) => upserts.push(Change::UpsertGraph(r)),
            Some(None) => out.push(Change::DeleteGraph(id)),
            None => {}
        }
    }
    for id in order {
        match tasks.remove(&id) {
            Some(Some(r)) => upserts.push(Change::UpsertTask(r)),
            Some(None) => out.push(Change::DeleteTask(id)),
            None => {}
        }
    }
    out.extend(upserts);
    out
}
