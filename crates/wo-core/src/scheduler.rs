//! The scheduler state machine.
//!
//! Pure, synchronous and deterministic: time is passed in as `now`, so the whole
//! lifecycle can be unit tested without a runtime. The server wraps it in a mutex
//! and drives `tick` periodically.
//!
//! Guarantees:
//! - At most `max_running` tasks of a queue hold a lease at once.
//! - At most `max_per_key` tasks of one concurrency key are ready or running at once,
//!   and tasks of one key start in arrival order.
//! - Every way an execution ends (complete, lease expiry, cancel) releases its permit.
//! - Delivery is at-least-once: a task whose lease expires is retried.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};
use uuid::Uuid;

use crate::error::Error;
use crate::model::{
    AuditEntry, BlockView, Change, Checkpoint, ChildGroup, DeadLetter, EffectiveRetry, FailedBlock,
    Failure, GraphRecord, KeyRecord, LeasedTask, MAX_IDEMPOTENCY_TTL_MS, Outcome, PageRequest,
    PagedCount, QueueAction, QueueConfig, QueueStats, RetryPolicy, SleepAck, SpawnedBy, Stored,
    SubmitRequest, TaskId, TaskRecord, TaskState, TaskView, Timeouts,
};
use crate::packed::Packed;
use crate::plan::{Actions, BlockState, Graph, NodeStatus, Step};
use crate::validate;

mod fanout;
use fanout::child_id;
pub use fanout::child_id_of;

/// Longest wait between attempts unless a retry policy says otherwise (or starts longer).
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Each wait between attempts is this many times the one before, unless a policy says otherwise.
const DEFAULT_MULTIPLIER: f64 = 2.0;

/// A task's own retry settings: `own` over `inherited`, without `max_attempts` (resolved
/// apart), or `None` if nothing is set.
fn own_retry(own: Option<&RetryPolicy>, inherited: Option<&RetryPolicy>) -> Option<RetryPolicy> {
    let merged = match (own, inherited) {
        (Some(o), Some(i)) => o.or(i),
        (Some(p), None) | (None, Some(p)) => p.clone(),
        (None, None) => return None,
    };
    let merged = RetryPolicy {
        max_attempts: None,
        ..merged
    };
    (merged != RetryPolicy::default()).then_some(merged)
}

/// The policy in effect: `own` settings, then the queue's backoff, then the defaults. The
/// longest wait defaults to 60 s, or to the first wait if that is longer.
fn resolve_retry(
    own: Option<&RetryPolicy>,
    queue_backoff_ms: u64,
    max_attempts: u32,
) -> EffectiveRetry {
    let own = own.cloned().unwrap_or_default();
    let initial_ms = own.initial_ms.unwrap_or(queue_backoff_ms);
    EffectiveRetry {
        initial_ms,
        multiplier: own.multiplier.unwrap_or(DEFAULT_MULTIPLIER),
        max_ms: own
            .max_ms
            .unwrap_or_else(|| initial_ms.max(duration_ms(MAX_BACKOFF))),
        max_attempts,
        non_retryable_errors: own.non_retryable_errors.unwrap_or_default(),
    }
}
/// Most sub-block checkpoints one block execution may record.
pub const MAX_CHECKPOINTS: usize = 1_000;

/// Which execution an event is about.
#[derive(Debug, Clone, PartialEq)]
pub struct RunRef {
    /// The task the client submitted: the multi-block task, or the execution itself.
    pub workflow_id: TaskId,
    pub id: TaskId,
    pub block: Option<String>,
    pub attempt: u32,
}

/// Something that happened, for metrics and for waking waiters. Drained by the caller.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Submitted {
        run: RunRef,
        queue: String,
    },
    Started {
        queue: String,
        queue_wait: Duration,
    },
    Retrying {
        run: RunRef,
        queue: String,
        backoff: Duration,
    },
    /// A task whose retry backoff elapsed is ready again.
    Requeued {
        queue: String,
    },
    LeaseExpired {
        run: RunRef,
        queue: String,
    },
    /// An execution ran out of time: one attempt (`timeout_ms`) or all of them
    /// (`max_duration_ms`, then `total` is true).
    TimedOut {
        run: RunRef,
        queue: String,
        total: bool,
    },
    Finished {
        run: RunRef,
        queue: String,
        state: TaskState,
        error: Option<String>,
        run_time: Option<Duration>,
        total_time: Duration,
    },
    /// An operator paused, drained or resumed a queue; the state after it.
    QueueControlled {
        queue: String,
        action: QueueAction,
        paused: bool,
        reject_submits: bool,
    },
    /// An execution went to sleep (its handler called `sleep`) for `duration`.
    Sleeping {
        run: RunRef,
        queue: String,
        duration: Duration,
    },
    /// A timer fired: a sleeping execution, or a delayed task, is ready to run. `lag` is
    /// how late after its due time.
    Woke {
        run: RunRef,
        queue: String,
        lag: Duration,
    },
    /// An execution waits for a group of its children (its handler called `await`).
    Awaiting {
        run: RunRef,
        queue: String,
        group: String,
    },
    /// The join of a group of children was decided.
    Joined {
        run: RunRef,
        queue: String,
        group: String,
        outcome: NodeStatus,
    },
    /// A multi-block task reached a terminal state.
    TaskFinished {
        id: TaskId,
        queue: String,
        state: TaskState,
        total_time: Duration,
    },
    /// A block execution recorded a sub-block checkpoint.
    Checkpointed {
        queue: String,
    },
    /// Waiting tasks were loaded from the store into memory.
    PagedIn {
        queue: String,
        count: usize,
    },
}

#[derive(Debug)]
struct Task {
    id: TaskId,
    queue: String,
    payload: Packed,
    concurrency_key: Option<String>,
    idempotency_key: Option<String>,
    idempotency_ttl_ms: Option<u64>,
    priority: u8,
    state: TaskState,
    attempt: u32,
    max_attempts: u32,
    seq: u64,
    /// Creation order in this process; breaks ties between blocks sharing a `seq`.
    ord: u64,
    created_at: Instant,
    created_at_ms: u64,
    /// When the task last entered the ready set (for queue-wait measurement).
    ready_since: Instant,
    started_at: Option<Instant>,
    start_deadline: Option<Instant>,
    retry_at: Option<Instant>,
    lease_token: Option<u64>,
    lease_expires: Option<Instant>,
    cancel_requested: bool,
    /// True while the task counts against its key's `max_per_key`.
    holds_key_slot: bool,
    result: Option<Packed>,
    error: Option<String>,
    trace_context: Option<String>,
    finished_at: Option<Instant>,
    /// For a block execution: owning multi-block task and block index.
    parent: Option<(TaskId, usize)>,
    block: Option<String>,
    checkpoints: Vec<Checkpoint>,
    /// Time limits; boxed because most tasks have none.
    limits: Option<Box<Limits>>,
    /// While sleeping: when it wakes up.
    wake_at: Option<Instant>,
    /// Retry settings of its own (its block's and task's), beside the queue's.
    retry: Option<Box<RetryPolicy>>,
    /// For a child task: the execution that spawned it.
    spawned_by: Option<Box<SpawnedBy>>,
    /// Groups of child tasks this execution spawned.
    children: Vec<ChildGroup>,
    /// See `Task::compact`.
    compacted: bool,
}

/// Time limits of an execution and their deadlines.
#[derive(Debug, Clone, Copy)]
struct Limits {
    timeout_ms: Option<u64>,
    max_duration_ms: Option<u64>,
    /// End of the current attempt.
    attempt_deadline: Option<Instant>,
    /// End of all attempts; set when the first one starts.
    total_deadline: Option<Instant>,
}

impl Limits {
    fn new(timeout_ms: Option<u64>, max_duration_ms: Option<u64>) -> Option<Box<Self>> {
        (timeout_ms.is_some() || max_duration_ms.is_some()).then(|| {
            Box::new(Self {
                timeout_ms,
                max_duration_ms,
                attempt_deadline: None,
                total_deadline: None,
            })
        })
    }

    fn record(&self, clock: Clock) -> Timeouts {
        Timeouts {
            timeout_ms: self.timeout_ms,
            max_duration_ms: self.max_duration_ms,
            attempt_deadline_ms: self.attempt_deadline.map(|t| clock.ms_of(t)),
            total_deadline_ms: self.total_deadline.map(|t| clock.ms_of(t)),
        }
    }

    fn from_record(t: Timeouts, clock: Clock) -> Box<Self> {
        Box::new(Self {
            timeout_ms: t.timeout_ms,
            max_duration_ms: t.max_duration_ms,
            attempt_deadline: t.attempt_deadline_ms.map(|ms| clock.instant_of(ms)),
            total_deadline: t.total_deadline_ms.map(|ms| clock.instant_of(ms)),
        })
    }

    /// The earliest deadline, which a lease may not outlast.
    fn earliest(&self) -> Option<Instant> {
        match (self.attempt_deadline, self.total_deadline) {
            (Some(a), Some(t)) => Some(a.min(t)),
            (a, t) => a.or(t),
        }
    }

    fn total_passed(&self, now: Instant) -> bool {
        self.total_deadline.is_some_and(|d| d <= now)
    }

    fn total_error(&self) -> String {
        format!(
            "timed out: all attempts together took longer than max_duration_ms ({} ms)",
            self.max_duration_ms.unwrap_or(0)
        )
    }
}

impl Task {
    /// End of a lease taken or renewed at `now`: never past a time limit.
    fn lease_end(&self, now: Instant, lease_ms: u64) -> Instant {
        let end = now + Duration::from_millis(lease_ms);
        self.limits
            .as_ref()
            .and_then(|l| l.earliest())
            .map_or(end, |d| end.min(d))
    }

    fn run_ref(&self) -> RunRef {
        RunRef {
            workflow_id: self.parent.map_or(self.id, |(p, _)| p),
            id: self.id,
            block: self.block.clone(),
            attempt: self.attempt,
        }
    }

    fn view(&self) -> TaskView {
        TaskView {
            id: self.id,
            queue: self.queue.clone(),
            state: self.state,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
            priority: self.priority,
            concurrency_key: self.concurrency_key.clone(),
            result: self.result.as_ref().map(Packed::get),
            error: self.error.clone(),
            created_at_ms: self.created_at_ms,
            parent_id: self.parent.map(|(p, _)| p),
            block: self.block.clone(),
            checkpoints: self.checkpoints.clone(),
            blocks: None,
            archived: false,
            retry: None,
            next_retry_at_ms: None,
            finished_at_ms: None,
            spawned_by: self.spawned_by.as_deref().cloned(),
            children: self.children.clone(),
        }
    }

    fn record(&self, clock: Clock) -> TaskRecord {
        TaskRecord {
            id: self.id,
            queue: self.queue.clone(),
            state: self.state,
            payload: self.payload.get(),
            concurrency_key: self.concurrency_key.clone(),
            idempotency_key: self.idempotency_key.clone(),
            idempotency_ttl_ms: self.idempotency_ttl_ms,
            priority: self.priority,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
            seq: self.seq,
            created_at_ms: self.created_at_ms,
            start_deadline_ms: self.start_deadline.map(|t| clock.ms_of(t)),
            retry_at_ms: self.retry_at.map(|t| clock.ms_of(t)),
            lease_token: self.lease_token,
            lease_expires_ms: self.lease_expires.map(|t| clock.ms_of(t)),
            cancel_requested: self.cancel_requested,
            result: self.result.as_ref().map(Packed::get),
            error: self.error.clone(),
            trace_context: self.trace_context.clone(),
            finished_at_ms: self.finished_at.map(|t| clock.ms_of(t)),
            parent_id: self.parent.map(|(p, _)| p),
            block: self.block.clone(),
            checkpoints: self.checkpoints.clone(),
            timeouts: self.limits.as_ref().map(|l| l.record(clock)),
            wake_at_ms: self.wake_at.map(|t| clock.ms_of(t)),
            retry: self.retry.as_deref().cloned(),
            spawned_by: self.spawned_by.as_deref().cloned(),
            children: self.children.clone(),
        }
    }

    fn from_record(r: TaskRecord, clock: Clock, now: Instant) -> Self {
        Self {
            id: r.id,
            queue: r.queue,
            payload: r.payload.into(),
            concurrency_key: r.concurrency_key,
            idempotency_key: r.idempotency_key,
            idempotency_ttl_ms: r.idempotency_ttl_ms,
            priority: r.priority,
            state: r.state,
            attempt: r.attempt,
            max_attempts: r.max_attempts,
            seq: r.seq,
            ord: 0, // assigned by `restore`
            created_at: clock.instant_of(r.created_at_ms),
            created_at_ms: r.created_at_ms,
            ready_since: now,
            started_at: None,
            start_deadline: r.start_deadline_ms.map(|ms| clock.instant_of(ms)),
            retry_at: r.retry_at_ms.map(|ms| clock.instant_of(ms)),
            lease_token: r.lease_token,
            lease_expires: r.lease_expires_ms.map(|ms| clock.instant_of(ms)),
            cancel_requested: r.cancel_requested,
            holds_key_slot: false,
            result: r.result.map(Packed::from),
            error: r.error,
            trace_context: r.trace_context,
            finished_at: r.finished_at_ms.map(|ms| clock.instant_of(ms)),
            // Linked to its graph by `restore`, which knows the block indexes.
            parent: None,
            block: r.block,
            checkpoints: r.checkpoints,
            limits: r.timeouts.map(|t| Limits::from_record(t, clock)),
            wake_at: r.wake_at_ms.map(|ms| clock.instant_of(ms)),
            retry: r.retry.map(Box::new),
            spawned_by: r.spawned_by.map(Box::new),
            children: r.children,
            compacted: false,
        }
    }

    /// Drops what a finished task no longer needs in memory: everything `view` does not
    /// show. The store has the full record, so a compacted task is never written again.
    fn compact(&mut self) {
        self.compacted = true;
        self.payload = Packed::Null;
        self.trace_context = None;
    }

    fn ready_key(&self) -> ReadyKey {
        (Reverse(self.priority), self.seq, self.ord, self.id)
    }

    fn has_unfinished_children(&self) -> bool {
        self.children.iter().any(ChildGroup::has_unfinished)
    }

    /// True once a worker took the execution: it then holds its key slot until it ends.
    fn has_run(&self) -> bool {
        self.attempt > 0 || !self.checkpoints.is_empty() || !self.children.is_empty()
    }
}

/// Ordering of the ready set: highest priority first, then arrival order.
/// `seq` is shared by the blocks of one multi-block task; `ord` (creation order) breaks the tie.
type ReadyKey = (Reverse<u8>, u64, u64, TaskId);

#[derive(Debug)]
struct QueueState {
    config: QueueConfig,
    ready: BTreeSet<ReadyKey>,
    key_blocked: HashMap<String, VecDeque<TaskId>>,
    key_blocked_count: usize,
    /// Tasks per key that are ready, running or in retry wait.
    key_active: HashMap<String, u32>,
    running: u32,
    retry_wait: usize,
    /// Executions and multi-block tasks waiting for a timer.
    sleeping: usize,
    /// Tasks and multi-block tasks submitted to this queue that are in memory and have not
    /// started: the hot window that paging keeps bounded.
    resident: HashSet<TaskId>,
    /// Waiting tasks and multi-block tasks kept only in the store, by priority.
    paged: BTreeMap<u8, u64>,
    /// A page-in for this queue is under way.
    paging_in: bool,
    /// The last page-in found fewer tasks than asked for; no new one before this, unless
    /// something changes which tasks may be paged in.
    page_after: Option<Instant>,
}

impl QueueState {
    fn new(config: QueueConfig) -> Self {
        Self {
            config,
            ready: BTreeSet::new(),
            key_blocked: HashMap::new(),
            key_blocked_count: 0,
            key_active: HashMap::new(),
            running: 0,
            retry_wait: 0,
            sleeping: 0,
            resident: HashSet::new(),
            paged: BTreeMap::new(),
            paging_in: false,
            page_after: None,
        }
    }

    fn paged_total(&self) -> u64 {
        self.paged.values().sum()
    }

    fn unpage(&mut self, priority: u8) {
        if let Some(n) = self.paged.get_mut(&priority) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                self.paged.remove(&priority);
            }
        }
    }

    /// First ready task among those submitted up to `up_to`. Within a priority the ready
    /// set is in submit order, so one later task means the rest of its priority is later too.
    fn next_ready(&self, up_to: u64) -> Option<ReadyKey> {
        let mut key = *self.ready.first()?;
        while key.1 > up_to {
            let end_of_priority = (key.0, u64::MAX, u64::MAX, Uuid::max());
            key = *self
                .ready
                .range((Bound::Excluded(end_of_priority), Bound::Unbounded))
                .next()?;
        }
        Some(key)
    }
}

/// Response to a heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatAck {
    pub cancel_requested: bool,
    /// The task's queue is paused: it may finish, but no new tasks start.
    pub queue_paused: bool,
}

/// The scheduler.
#[derive(Debug)]
pub struct Scheduler {
    /// Boxed so that growing or shrinking the table moves pointers, not whole tasks.
    tasks: HashMap<TaskId, Box<Task>>,
    queues: HashMap<String, QueueState>,
    idempotency: HashMap<(String, String), TaskId>,
    /// Lazily cleaned indexes: entries are checked against the task when they come due.
    deadlines: BTreeSet<(Instant, TaskId)>,
    leases: BTreeSet<(Instant, u64, TaskId)>,
    retries: BTreeSet<(Instant, TaskId)>,
    /// Wake-up times of sleeping executions and delayed multi-block tasks.
    timers: BTreeSet<(Instant, TaskId)>,
    finished: VecDeque<(Instant, TaskId)>,
    default_config: QueueConfig,
    retention: Duration,
    next_seq: u64,
    next_ord: u64,
    next_token: u64,
    events: Vec<Event>,
    /// Maps `Instant` to wall-clock time for persistence.
    clock: Clock,
    /// Tasks and queues changed since the last `drain_changes`.
    dirty: HashSet<TaskId>,
    deleted: Vec<TaskId>,
    dirty_queues: HashSet<String>,
    /// Multi-block tasks, by task id.
    graphs: HashMap<TaskId, Box<GraphTask>>,
    graph_idempotency: HashMap<(String, String), TaskId>,
    finished_graphs: VecDeque<(Instant, TaskId)>,
    /// Block executions that finished and whose task has not been advanced yet.
    graph_inbox: Vec<TaskId>,
    /// Child tasks that ended and whose parent has not counted them yet.
    child_inbox: Vec<TaskId>,
    /// Executions with children that ended; their children's `on_parent_close` is due.
    closed_parents: Vec<TaskId>,
    /// Children waiting in the store that must be cancelled (see `take_store_cancels`).
    store_cancels: Vec<TaskId>,
    dirty_graphs: HashSet<TaskId>,
    deleted_graphs: Vec<TaskId>,
    /// Task-level concurrency keys of multi-block tasks, by (queue, key).
    graph_keys: HashMap<(String, String), KeyGate>,
    /// Idempotency keys of removed tasks, by (queue, key, has a plan). With a store, only
    /// recent ones: older ones are looked up in the store (see `knows_key`).
    archived: HashMap<ArchivedKey, (Instant, Box<KeyRecord>)>,
    /// When each archived key is dropped from memory. Lazily cleaned: an entry counts only
    /// if its time matches the key's in `archived`.
    archived_drops: BTreeSet<(Instant, ArchivedKey)>,
    /// How long archived keys stay in memory; `None`: until they expire.
    archive_hold: Option<Duration>,
    /// Archived keys not yet handed to the store.
    new_archived: Vec<KeyRecord>,
    /// With paging: most tasks and multi-block tasks per queue held in memory before they
    /// start. `None`: everything is held in memory.
    hot_per_queue: Option<usize>,
    /// Most unfinished executions and multi-block tasks held in memory.
    max_unfinished: Option<usize>,
    /// Finished tasks (and, separately, multi-block tasks) kept at most, newest first.
    max_finished: Option<usize>,
    /// New tasks written only to the store, to hand over with the next changes.
    paged_out: Vec<Change>,
    /// Tasks that failed for good, and audit entries, since the last `drain_changes`.
    dead_letters: Vec<Change>,
    /// Idempotency keys of tasks written only to the store, until the store has them:
    /// (queue, key, has a plan) to (submit number, the task as submitted).
    pending_paged: HashMap<ArchivedKey, (u64, Box<TaskView>)>,
}

type ArchivedKey = (String, String, bool);

/// Admission of multi-block tasks that share a concurrency key.
#[derive(Debug, Default)]
struct KeyGate {
    active: u32,
    waiting: VecDeque<TaskId>,
}

/// A multi-block task: the plan's state machine plus per-block bookkeeping.
#[derive(Debug)]
struct GraphTask {
    id: TaskId,
    queue: String,
    payload: Packed,
    plan: Step,
    on_failure: Option<Step>,
    graph: Graph,
    idempotency_key: Option<String>,
    idempotency_ttl_ms: Option<u64>,
    /// Defaults of the blocks.
    timeout_ms: Option<u64>,
    max_duration_ms: Option<u64>,
    /// Tasks sharing a key run one at a time per the queue's `max_per_key`: the key is
    /// held from the first block to the end of the last, not per block.
    concurrency_key: Option<String>,
    /// True while the task counts against its key's limit.
    holds_key: bool,
    seq: u64,
    priority: u8,
    max_attempts: Option<u32>,
    trace_context: Option<String>,
    start_deadline: Option<Instant>,
    /// While the task waits for its `delay_ms`: when it starts.
    wake_at: Option<Instant>,
    state: TaskState,
    created_at: Instant,
    created_at_ms: u64,
    finished_at: Option<Instant>,
    cancel_requested: bool,
    error: Option<String>,
    runs: Vec<Option<TaskId>>,
    results: Vec<Option<Packed>>,
    errors: Vec<Option<String>>,
    /// Default retry settings of its blocks.
    retry: Option<RetryPolicy>,
    /// For a child task: the execution that spawned it.
    spawned_by: Option<Box<SpawnedBy>>,
    /// See `GraphTask::compact`.
    compacted: bool,
}

impl GraphTask {
    fn view(&self) -> TaskView {
        // One entry per block in each list; `from_record` checks the lengths agree.
        let blocks = self
            .graph
            .blocks()
            .iter()
            .zip(self.graph.states())
            .zip(&self.runs)
            .zip(&self.results)
            .zip(&self.errors)
            .map(|((((spec, state), run_id), result), error)| BlockView {
                name: spec.name.clone(),
                state: *state,
                run_id: *run_id,
                result: result.as_ref().map(Packed::get),
                error: error.clone(),
            })
            .collect();
        TaskView {
            id: self.id,
            queue: self.queue.clone(),
            state: self.state,
            attempt: 0,
            max_attempts: self.max_attempts.unwrap_or(0),
            priority: self.priority,
            concurrency_key: self.concurrency_key.clone(),
            result: self
                .state
                .is_terminal()
                .then(|| Value::Object(self.result_map())),
            error: self.error.clone(),
            created_at_ms: self.created_at_ms,
            parent_id: None,
            block: None,
            checkpoints: Vec::new(),
            blocks: Some(blocks),
            archived: false,
            retry: None,
            next_retry_at_ms: None,
            finished_at_ms: None,
            spawned_by: self.spawned_by.as_deref().cloned(),
            children: Vec::new(),
        }
    }

    /// True once nothing about this task can change any more. A decided task may still have
    /// cancelled blocks running on their workers.
    fn is_settled(&self) -> bool {
        self.state.is_terminal() && !self.graph.has_active_blocks()
    }

    /// Like `Task::compact`; only for a settled task.
    fn compact(&mut self) {
        self.compacted = true;
        self.payload = Packed::Null;
        self.plan = Step::Sequence(Vec::new());
        self.on_failure = None;
        self.trace_context = None;
        self.graph.compact();
    }

    /// The first failed block among `blocks`, as an error message.
    fn first_error(&self, blocks: std::ops::Range<usize>) -> Option<String> {
        blocks.into_iter().find_map(|b| {
            if self.graph.states().get(b) != Some(&BlockState::Failed) {
                return None;
            }
            let name = self.graph.blocks().get(b)?.name.as_str();
            let error = self.errors.get(b).cloned().flatten();
            Some(format!(
                "block {name} failed: {}",
                error.as_deref().unwrap_or("unknown error")
            ))
        })
    }

    /// What went wrong, for a block of the failure steps; `None` for a block of the plan.
    fn failure(&self, block: usize, tasks: &HashMap<TaskId, Box<Task>>) -> Option<Failure> {
        let plan_blocks = self.graph.plan_blocks();
        if block < plan_blocks {
            return None;
        }
        let blocks = (0..plan_blocks).filter_map(|b| {
            let state = *self.graph.states().get(b)?;
            if !matches!(state, BlockState::Failed | BlockState::Cancelled) {
                return None;
            }
            let run_id = (*self.runs.get(b)?)?;
            let run = tasks.get(&run_id);
            Some(FailedBlock {
                name: self.graph.blocks().get(b)?.name.clone(),
                state,
                run_id,
                attempts: run.map_or(0, |t| t.attempt),
                error: self.errors.get(b).cloned().flatten(),
                checkpoints: run.map(|t| t.checkpoints.clone()).unwrap_or_default(),
            })
        });
        Some(Failure {
            cancelled: self.cancel_requested,
            error: self.error.clone(),
            blocks: blocks.collect(),
        })
    }

    /// Results of the blocks that succeeded, by name.
    fn result_map(&self) -> Map<String, Value> {
        self.graph
            .blocks()
            .iter()
            .zip(&self.results)
            .filter_map(|(spec, r)| r.as_ref().map(|r| (spec.name.clone(), r.get())))
            .collect()
    }

    fn record(&self, clock: Clock) -> GraphRecord {
        GraphRecord {
            id: self.id,
            queue: self.queue.clone(),
            state: self.state,
            payload: self.payload.get(),
            plan: self.plan.clone(),
            on_failure: self.on_failure.clone(),
            retry: self.retry.clone(),
            idempotency_key: self.idempotency_key.clone(),
            idempotency_ttl_ms: self.idempotency_ttl_ms,
            concurrency_key: self.concurrency_key.clone(),
            seq: self.seq,
            start_deadline_ms: self.start_deadline.map(|t| clock.ms_of(t)),
            priority: self.priority,
            max_attempts: self.max_attempts,
            timeout_ms: self.timeout_ms,
            max_duration_ms: self.max_duration_ms,
            wake_at_ms: self.wake_at.map(|t| clock.ms_of(t)),
            trace_context: self.trace_context.clone(),
            created_at_ms: self.created_at_ms,
            finished_at_ms: self.finished_at.map(|t| clock.ms_of(t)),
            cancel_requested: self.cancel_requested,
            error: self.error.clone(),
            block_states: self.graph.states().to_vec(),
            block_runs: self.runs.clone(),
            block_results: self
                .results
                .iter()
                .map(|r| r.as_ref().map(Packed::get))
                .collect(),
            block_errors: self.errors.clone(),
            decided: self.graph.decided().to_vec(),
            spawned_by: self.spawned_by.as_deref().cloned(),
        }
    }

    fn from_record(r: GraphRecord, clock: Clock) -> Result<Self, Error> {
        let graph = Graph::restore(&r.plan, r.on_failure.as_ref(), r.block_states, r.decided)?;
        let n = graph.blocks().len();
        if r.block_runs.len() != n || r.block_results.len() != n || r.block_errors.len() != n {
            return Err(Error::Invalid(format!(
                "task {} has corrupt block progress",
                r.id
            )));
        }
        Ok(Self {
            id: r.id,
            queue: r.queue,
            payload: r.payload.into(),
            plan: r.plan,
            on_failure: r.on_failure,
            graph,
            idempotency_key: r.idempotency_key,
            idempotency_ttl_ms: r.idempotency_ttl_ms,
            concurrency_key: r.concurrency_key,
            holds_key: false,
            seq: r.seq,
            priority: r.priority,
            max_attempts: r.max_attempts,
            timeout_ms: r.timeout_ms,
            max_duration_ms: r.max_duration_ms,
            trace_context: r.trace_context,
            start_deadline: r.start_deadline_ms.map(|ms| clock.instant_of(ms)),
            wake_at: r.wake_at_ms.map(|ms| clock.instant_of(ms)),
            state: r.state,
            created_at: clock.instant_of(r.created_at_ms),
            created_at_ms: r.created_at_ms,
            finished_at: r.finished_at_ms.map(|ms| clock.instant_of(ms)),
            cancel_requested: r.cancel_requested,
            error: r.error,
            runs: r.block_runs,
            results: r
                .block_results
                .into_iter()
                .map(|r| r.map(Packed::from))
                .collect(),
            errors: r.block_errors,
            retry: r.retry,
            spawned_by: r.spawned_by.map(Box::new),
            compacted: false,
        })
    }
}

/// Response to a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointAck {
    /// False when a checkpoint of that name already existed; the stored one is kept.
    pub recorded: bool,
    pub cancel_requested: bool,
}

/// Converts between monotonic `Instant`s and Unix milliseconds.
#[derive(Debug, Clone, Copy)]
struct Clock {
    base: Instant,
    base_ms: u64,
}

impl Clock {
    fn new(now: Instant) -> Self {
        Self {
            base: now,
            base_ms: unix_ms(),
        }
    }

    fn ms_of(self, t: Instant) -> u64 {
        match t.checked_duration_since(self.base) {
            Some(d) => self.base_ms.saturating_add(duration_ms(d)),
            None => self
                .base_ms
                .saturating_sub(duration_ms(self.base.saturating_duration_since(t))),
        }
    }

    fn instant_of(self, ms: u64) -> Instant {
        if ms >= self.base_ms {
            self.base + Duration::from_millis(ms - self.base_ms)
        } else {
            self.base
                .checked_sub(Duration::from_millis(self.base_ms - ms))
                .unwrap_or(self.base)
        }
    }
}

fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Lease tokens must never repeat across restarts, so they start from the wall clock.
fn initial_token() -> u64 {
    unix_ms() << 16
}

impl Scheduler {
    /// `retention`: how long finished tasks stay queryable.
    pub fn new(default_config: QueueConfig, retention: Duration) -> Self {
        Self {
            tasks: HashMap::new(),
            queues: HashMap::new(),
            idempotency: HashMap::new(),
            deadlines: BTreeSet::new(),
            leases: BTreeSet::new(),
            retries: BTreeSet::new(),
            timers: BTreeSet::new(),
            finished: VecDeque::new(),
            default_config,
            retention,
            next_seq: 0,
            next_ord: 0,
            next_token: initial_token(),
            events: Vec::new(),
            clock: Clock::new(Instant::now()),
            dirty: HashSet::new(),
            deleted: Vec::new(),
            dirty_queues: HashSet::new(),
            graphs: HashMap::new(),
            graph_idempotency: HashMap::new(),
            finished_graphs: VecDeque::new(),
            graph_inbox: Vec::new(),
            child_inbox: Vec::new(),
            closed_parents: Vec::new(),
            store_cancels: Vec::new(),
            dirty_graphs: HashSet::new(),
            deleted_graphs: Vec::new(),
            graph_keys: HashMap::new(),
            archived: HashMap::new(),
            archived_drops: BTreeSet::new(),
            archive_hold: None,
            new_archived: Vec::new(),
            hot_per_queue: None,
            max_unfinished: None,
            max_finished: None,
            paged_out: Vec::new(),
            dead_letters: Vec::new(),
            pending_paged: HashMap::new(),
        }
    }

    /// How long finished tasks stay queryable.
    pub fn retention(&self) -> Duration {
        self.retention
    }

    /// Keeps idempotency keys of removed tasks in memory only for `hold`, instead of until
    /// they expire. For use with a store that answers `knows_key` misses: `hold` must cover
    /// the time between handing a change to the store and its commit.
    pub fn hold_archived_keys_for(&mut self, hold: Duration) {
        self.archive_hold = Some(hold);
    }

    /// True if a submit with this key would be answered from memory: by a task still kept, or
    /// by a recently archived key. When false, a store may still hold an archived record.
    pub fn knows_key(&self, queue: &str, key: &str, graph: bool, now: Instant) -> bool {
        let k = (queue.to_owned(), key.to_owned());
        let live = if graph {
            self.graph_idempotency
                .get(&k)
                .is_some_and(|id| self.graphs.contains_key(id))
        } else {
            self.idempotency
                .get(&k)
                .is_some_and(|id| self.tasks.contains_key(id))
        };
        live || self.archived_key(queue, key, graph, now).is_some()
            || self.pending_paged_view(queue, Some(key), graph).is_some()
    }

    /// The archived record of a key still in memory and not expired.
    fn archived_key(
        &self,
        queue: &str,
        key: &str,
        graph: bool,
        now: Instant,
    ) -> Option<&KeyRecord> {
        let now_ms = self.clock.ms_of(now);
        self.archived
            .get(&(queue.to_owned(), key.to_owned(), graph))
            .map(|(_, r)| &**r)
            .filter(|r| r.expires_at_ms > now_ms)
    }

    /// Keeps a removed task's idempotency key for `ttl`, or else its queue's `idempotency_ttl_ms`.
    fn archive_key(&mut self, mut rec: KeyRecord, ttl: Option<u64>, now: Instant) {
        let ttl = ttl.unwrap_or_else(|| {
            self.queues
                .get(&rec.queue)
                .map_or(self.default_config.idempotency_ttl_ms, |q| {
                    q.config.idempotency_ttl_ms
                })
        });
        let now_ms = self.clock.ms_of(now);
        rec.expires_at_ms = rec.finished_at_ms.saturating_add(ttl);
        if rec.expires_at_ms <= now_ms {
            return; // already expired: the key may start a new task
        }
        let until_expiry = Duration::from_millis(rec.expires_at_ms - now_ms);
        let drop_at = now
            + self
                .archive_hold
                .map_or(until_expiry, |h| h.min(until_expiry));
        let k = (rec.queue.clone(), rec.key.clone(), rec.graph);
        self.archived_drops.insert((drop_at, k.clone()));
        self.new_archived.push(rec.clone());
        self.archived.insert(k, (drop_at, Box::new(rec)));
    }

    /// Pages waiting work out to the store: each queue keeps at most `hot_per_queue` tasks
    /// and multi-block tasks in memory that have not started; the store holds the rest until
    /// the ones ahead of them start. Needs a store that pages in ([`Self::page_requests`]).
    pub fn enable_paging(&mut self, hot_per_queue: usize) {
        self.hot_per_queue = Some(hot_per_queue.max(1));
    }

    /// Keeps at most `max` finished tasks (and as many multi-block tasks): older ones are
    /// forgotten before their retention ends, as they would be at its end.
    pub fn limit_finished(&mut self, max: usize) {
        self.max_finished = Some(max);
    }

    /// True if waiting work is paged out to the store.
    pub fn is_paging(&self) -> bool {
        self.hot_per_queue.is_some()
    }

    /// Holds at most `max` unfinished executions and multi-block tasks in memory. Beyond that,
    /// new work is paged out; work that cannot be (without paging, or delayed) is refused
    /// with [`Error::Overloaded`].
    pub fn limit_unfinished(&mut self, max: usize) {
        self.max_unfinished = Some(max);
    }

    /// After a restore: tasks the store holds that were not loaded.
    pub fn add_paged(&mut self, paged: PagedCount) {
        let config = self.default_config.clone();
        let q = self
            .queues
            .entry(paged.queue)
            .or_insert_with(|| QueueState::new(config));
        *q.paged.entry(paged.priority).or_insert(0) += paged.count;
    }

    /// After a restore: the latest submit number of tasks that were not loaded.
    pub fn raise_seq(&mut self, seq: u64) {
        self.next_seq = self.next_seq.max(seq);
    }

    /// The store has every submit up to `seq`: it can answer for their keys itself.
    pub fn forget_paged_keys(&mut self, seq: u64) {
        if !self.pending_paged.is_empty() {
            self.pending_paged.retain(|_, (s, _)| *s > seq);
        }
    }

    /// True if `queue` has waiting tasks that only the store holds.
    pub fn has_paged(&self, queue: &str) -> bool {
        self.queues
            .get(queue)
            .is_some_and(|q| q.paged_total() > 0 || q.paging_in)
    }

    /// Queues that should load waiting tasks from the store now, and how many. Each is
    /// marked busy until [`Self::page_in`] or [`Self::page_failed`].
    pub fn page_requests(&mut self, now: Instant) -> Vec<PageRequest> {
        let Some(hot) = self.hot_per_queue else {
            return Vec::new();
        };
        if self.is_full() {
            return Vec::new(); // until running work finishes
        }
        let mut out = Vec::new();
        for (name, q) in &mut self.queues {
            let paged = q.paged_total();
            if paged == 0 || q.paging_in || q.page_after.is_some_and(|t| t > now) {
                continue;
            }
            let resident = q.resident.len();
            let mut limit = 0;
            if resident < hot - hot / 4 {
                limit = hot - resident;
            } else if let Some((Reverse(lowest), ..)) = q.ready.last()
                && resident < 2 * hot
            {
                // Higher priority than work in memory: load it now, past the window.
                let above: u64 = q
                    .paged
                    .range(lowest.saturating_add(1)..)
                    .map(|(_, n)| n)
                    .sum();
                if *lowest < u8::MAX {
                    limit = usize::try_from(above)
                        .unwrap_or(usize::MAX)
                        .min(2 * hot - resident);
                }
            }
            let limit = limit.min(usize::try_from(paged).unwrap_or(usize::MAX));
            if limit == 0 {
                continue;
            }
            q.paging_in = true;
            out.push(PageRequest {
                queue: name.clone(),
                limit,
                max_per_key: q.config.max_per_key,
            });
        }
        out
    }

    /// Loads what the store returned for `request`, in line. Returns how many were loaded.
    pub fn page_in(&mut self, request: &PageRequest, items: Vec<Stored>, now: Instant) -> usize {
        let mut items = items;
        items.sort_by_key(|item| match item {
            Stored::Task(r) => (Reverse(r.priority), r.seq),
            Stored::Graph(r) => (Reverse(r.priority), r.seq),
        });
        let mut loaded = 0;
        for item in items {
            loaded += usize::from(self.load_stored(item, now));
        }
        if let Some(q) = self.queues.get_mut(&request.queue) {
            q.paging_in = false;
            if loaded < request.limit {
                // The rest wait behind their keys, or are not written yet.
                q.page_after = Some(now + PAGE_IDLE);
            }
        }
        if loaded > 0 {
            self.events.push(Event::PagedIn {
                queue: request.queue.clone(),
                count: loaded,
            });
        }
        self.pump(now);
        loaded
    }

    /// Loads one task the store holds, out of line: to cancel it.
    pub fn page_in_one(&mut self, item: Stored, now: Instant) {
        if self.load_stored(item, now) {
            self.pump(now);
        }
    }

    /// A page-in for `queue` failed; it is tried again a little later.
    pub fn page_failed(&mut self, queue: &str, now: Instant) {
        if let Some(q) = self.queues.get_mut(queue) {
            q.paging_in = false;
            q.page_after = Some(now + PAGE_RETRY);
        }
    }

    /// Ids of the waiting tasks of `queue` held in memory: the store must not hand them
    /// out again.
    pub fn resident(&self, queue: &str) -> Vec<TaskId> {
        self.queues
            .get(queue)
            .map(|q| q.resident.iter().copied().collect())
            .unwrap_or_default()
    }

    /// How a task the store holds looks to a client.
    pub fn view_of(&self, item: &Stored, now: Instant) -> Result<TaskView, Error> {
        Ok(match item {
            Stored::Task(r) => {
                self.task_details(&Task::from_record((**r).clone(), self.clock, now))
            }
            Stored::Graph(r) => {
                self.graph_details(&GraphTask::from_record((**r).clone(), self.clock)?)
            }
        })
    }

    /// Puts a task the store held into memory and queues it. False if it is already in
    /// memory, or cannot be rebuilt.
    fn load_stored(&mut self, item: Stored, now: Instant) -> bool {
        let clock = self.clock;
        match item {
            Stored::Task(r) => {
                if self.tasks.contains_key(&r.id) || r.state != TaskState::Queued {
                    return false;
                }
                let (id, priority) = (r.id, r.priority);
                let mut task = Task::from_record(*r, clock, now);
                self.next_ord += 1;
                task.ord = self.next_ord;
                self.next_seq = self.next_seq.max(task.seq);
                if let Some(deadline) = task.start_deadline {
                    self.deadlines.insert((deadline, id));
                }
                if let Some(key) = &task.idempotency_key {
                    self.idempotency
                        .insert((task.queue.clone(), key.clone()), id);
                }
                let config = self.default_config.clone();
                self.queues
                    .entry(task.queue.clone())
                    .or_insert_with(|| QueueState::new(config))
                    .unpage(priority);
                let unwanted = task
                    .spawned_by
                    .as_deref()
                    .is_some_and(|link| self.unwanted_child(link));
                self.tasks.insert(id, Box::new(task));
                if unwanted {
                    // Its parent ended, or its group was decided, while it waited in the store.
                    self.finish(id, TaskState::Cancelled, None, now);
                } else {
                    self.admit(id, now);
                }
                true
            }
            Stored::Graph(r) => {
                if self.graphs.contains_key(&r.id) || r.state != TaskState::Queued {
                    return false;
                }
                let (queue, priority) = (r.queue.clone(), r.priority);
                let config = self.default_config.clone();
                self.queues
                    .entry(queue)
                    .or_insert_with(|| QueueState::new(config))
                    .unpage(priority);
                let Ok(g) = GraphTask::from_record(*r, clock) else {
                    return false; // the store kept a plan this version cannot run
                };
                let id = g.id;
                if let Some(key) = &g.idempotency_key {
                    self.graph_idempotency
                        .insert((g.queue.clone(), key.clone()), id);
                }
                self.next_seq = self.next_seq.max(g.seq);
                let late = g.start_deadline.is_some_and(|d| d <= now);
                let unwanted = g
                    .spawned_by
                    .as_deref()
                    .is_some_and(|link| self.unwanted_child(link));
                self.graphs.insert(id, Box::new(g));
                if unwanted {
                    if let Some(g) = self.graphs.get_mut(&id) {
                        g.cancel_requested = true;
                        g.graph.cancel(false); // nothing started: this marks the blocks skipped
                    }
                    self.close_graph(id, TaskState::Cancelled, now);
                } else if late {
                    self.expire_graph(id, now);
                } else {
                    self.admit_graph(id, now);
                }
                true
            }
        }
    }

    /// Creates or updates a queue's configuration. Running tasks are not affected;
    /// a lower `max_running` takes effect as running tasks finish.
    pub fn configure_queue(&mut self, name: &str, config: QueueConfig) -> Result<(), Error> {
        validate_config(&config)?;
        validate_name(name)?;
        // Pausing and draining are operator actions with an audit entry; a config does not
        // undo them.
        let mut config = config;
        let current = self.queues.get(name).map(|q| &q.config);
        config.paused = current.is_some_and(|c| c.paused);
        config.reject_submits = current.is_some_and(|c| c.reject_submits);
        self.queues
            .entry(name.to_owned())
            .and_modify(|q| q.config = config.clone())
            .or_insert_with(|| QueueState::new(config));
        self.dirty_queues.insert(name.to_owned());
        Ok(())
    }

    /// Pauses, drains or resumes a queue (creating it with the default config if needed), and
    /// records who did it. `Pause` with `reject_submits` also refuses new tasks; `Resume`
    /// clears both. Returns the queue's config after the action.
    pub fn control_queue(
        &mut self,
        name: &str,
        action: QueueAction,
        reject_submits: bool,
        actor: &str,
        reason: Option<String>,
        now: Instant,
    ) -> Result<QueueConfig, Error> {
        validate_name(name)?;
        let default_config = self.default_config.clone();
        let queue = self
            .queues
            .entry(name.to_owned())
            .or_insert_with(|| QueueState::new(default_config));
        let c = &mut queue.config;
        match action {
            QueueAction::Pause => {
                c.paused = true;
                c.reject_submits |= reject_submits;
            }
            QueueAction::Drain => c.reject_submits = true,
            QueueAction::Resume => {
                c.paused = false;
                c.reject_submits = false;
            }
        }
        let config = c.clone();
        self.dirty_queues.insert(name.to_owned());
        self.dead_letters.push(Change::Audit(Box::new(AuditEntry {
            entry_id: Uuid::new_v4(),
            at_ms: self.clock.ms_of(now),
            actor: actor.to_owned(),
            action,
            queue: name.to_owned(),
            reason,
            paused: config.paused,
            reject_submits: config.reject_submits,
        })));
        self.events.push(Event::QueueControlled {
            queue: name.to_owned(),
            action,
            paused: config.paused,
            reject_submits: config.reject_submits,
        });
        Ok(config)
    }

    /// True if workers get no new tasks from this queue.
    pub fn is_paused(&self, queue: &str) -> bool {
        self.queues.get(queue).is_some_and(|q| q.config.paused)
    }

    pub fn queue_config(&self, name: &str) -> Option<&QueueConfig> {
        self.queues.get(name).map(|q| &q.config)
    }

    /// Submits a task. Returns the task and whether it was newly created
    /// (false when an idempotency key matched an existing task).
    pub fn submit(&mut self, req: SubmitRequest, now: Instant) -> Result<(TaskView, bool), Error> {
        self.submit_from(req, None, now)
    }

    /// Submits a task, or a child task of the execution `spawned_by` names.
    fn submit_from(
        &mut self,
        req: SubmitRequest,
        spawned_by: Option<SpawnedBy>,
        now: Instant,
    ) -> Result<(TaskView, bool), Error> {
        validate_name(&req.queue)?;
        validate::submit(&req)?;
        if req.plan.is_some() {
            return self.submit_graph(req, spawned_by, now);
        }
        if req.on_failure.is_some() {
            return Err(Error::Invalid("on_failure needs a plan".into()));
        }
        if let Some(key) = &req.idempotency_key
            && let Some(existing) = self.idempotency.get(&(req.queue.clone(), key.clone()))
            && let Some(task) = self.tasks.get(existing)
        {
            return Ok((task.view(), false));
        }
        if let Some(key) = &req.idempotency_key
            && let Some(rec) = self.archived_key(&req.queue, key, false, now)
        {
            return Ok((rec.view(), false));
        }
        if let Some(view) =
            self.pending_paged_view(&req.queue, req.idempotency_key.as_deref(), false)
        {
            return Ok((view, false));
        }
        let place = self.placement(&req.queue, req.delay_ms.is_some())?;
        let new = NewTask {
            queue: req.queue,
            payload: req.payload,
            concurrency_key: req.concurrency_key,
            idempotency_key: req.idempotency_key,
            idempotency_ttl_ms: req.idempotency_ttl_ms,
            priority: req.priority,
            max_attempts: req
                .retry
                .as_ref()
                .and_then(|r| r.max_attempts)
                .or(req.max_attempts),
            start_deadline: req
                .start_deadline_ms
                .map(|ms| now + Duration::from_millis(ms)),
            delay_ms: req.delay_ms,
            timeout_ms: req.timeout_ms,
            max_duration_ms: req.max_duration_ms,
            retry: own_retry(req.retry.as_ref(), None),
            trace_context: req.trace_context,
            parent: None,
            block: None,
            seq: None,
            spawned_by,
        };
        if place == Place::Store {
            let task = self.new_task(new, now);
            let view = task.view();
            let record = task.record(self.clock);
            self.events.push(Event::Submitted {
                run: task.run_ref(),
                queue: task.queue.clone(),
            });
            self.page_out(
                &task.queue,
                task.priority,
                task.idempotency_key.as_ref(),
                false,
                &view,
            );
            self.paged_out.push(Change::PageOutTask(Box::new(record)));
            return Ok((view, true));
        }
        let id = self.create_task(new, now);
        self.pump(now);
        let view = self
            .tasks
            .get(&id)
            .map(|t| t.view())
            .ok_or(Error::NotFound(id))?;
        Ok((view, true))
    }

    /// Where a new task (or multi-block task) of `queue` goes.
    fn placement(&self, queue: &str, delayed: bool) -> Result<Place, Error> {
        if self
            .queues
            .get(queue)
            .is_some_and(|q| q.config.reject_submits)
        {
            return Err(Error::QueueClosed(queue.to_owned()));
        }
        let full = self.is_full();
        if let Some(hot) = self.hot_per_queue
            && !delayed
        {
            let q = self.queues.get(queue);
            let behind = q.is_some_and(|q| q.paged_total() > 0);
            let window_full = q.is_some_and(|q| q.resident.len() >= hot);
            // Behind tasks already in the store, so that it keeps its place in line.
            return Ok(if behind || window_full || full {
                Place::Store
            } else {
                Place::Memory
            });
        }
        if full {
            return Err(Error::Overloaded(format!(
                "{} unfinished tasks are held in memory, the most allowed",
                self.unfinished()
            )));
        }
        Ok(Place::Memory)
    }

    /// Records a task written only to the store.
    fn page_out(
        &mut self,
        queue: &str,
        priority: u8,
        key: Option<&String>,
        graph: bool,
        view: &TaskView,
    ) {
        if let Some(q) = self.queues.get_mut(queue) {
            *q.paged.entry(priority).or_insert(0) += 1;
            q.page_after = None;
        }
        if let Some(key) = key {
            self.pending_paged.insert(
                (queue.to_owned(), key.clone(), graph),
                (self.next_seq, Box::new(view.clone())),
            );
        }
    }

    /// A task written only to the store whose key the store may not have yet.
    fn pending_paged_view(&self, queue: &str, key: Option<&str>, graph: bool) -> Option<TaskView> {
        let key = key?;
        self.pending_paged
            .get(&(queue.to_owned(), key.to_owned(), graph))
            .map(|(_, v)| (**v).clone())
    }

    /// Number of executions and multi-block tasks held in memory that have not finished.
    fn unfinished(&self) -> usize {
        (self.tasks.len() - self.finished.len().min(self.tasks.len()))
            + (self.graphs.len() - self.finished_graphs.len().min(self.graphs.len()))
    }

    fn is_full(&self) -> bool {
        self.max_unfinished
            .is_some_and(|max| self.unfinished() >= max)
    }

    /// Creates a task (or a block execution) and queues it.
    fn create_task(&mut self, new: NewTask, now: Instant) -> TaskId {
        let task = self.new_task(new, now);
        let id = task.id;
        if let Some(deadline) = task.start_deadline {
            self.deadlines.insert((deadline, id));
        }
        if let Some(key) = &task.idempotency_key {
            self.idempotency
                .insert((task.queue.clone(), key.clone()), id);
        }
        let submitted = Event::Submitted {
            run: task.run_ref(),
            queue: task.queue.clone(),
        };
        let wake_at = task.wake_at;
        let queue_name = task.queue.clone();
        self.tasks.insert(id, Box::new(task));
        self.dirty.insert(id);
        self.events.push(submitted);
        match wake_at {
            // Delayed: admitted when its timer fires, so it holds no key slot meanwhile.
            Some(at) => self.put_to_sleep(id, &queue_name, at),
            None => self.admit(id, now),
        }
        id
    }

    /// A new task, not yet held anywhere. Creates its queue if needed and takes the next
    /// position in line.
    fn new_task(&mut self, new: NewTask, now: Instant) -> Task {
        if !self.queues.contains_key(&new.queue) {
            self.dirty_queues.insert(new.queue.clone());
        }
        let default_config = self.default_config.clone();
        let queue = self
            .queues
            .entry(new.queue.clone())
            .or_insert_with(|| QueueState::new(default_config));
        let max_attempts = new.max_attempts.unwrap_or(queue.config.max_attempts).max(1);

        let id = match (new.parent, &new.spawned_by) {
            (Some((task, block)), _) => block_run_id(task, block),
            (None, Some(link)) => child_id(link),
            (None, None) => Uuid::new_v4(),
        };
        // Blocks of a multi-block task take the task's place in line, so work already
        // started finishes ahead of tasks submitted after it.
        let seq = match new.seq {
            Some(seq) => seq,
            None => {
                self.next_seq += 1;
                self.next_seq
            }
        };
        Task {
            id,
            queue: new.queue,
            payload: new.payload.into(),
            concurrency_key: new.concurrency_key,
            idempotency_key: new.idempotency_key,
            idempotency_ttl_ms: new.idempotency_ttl_ms,
            priority: new.priority,
            state: TaskState::Queued,
            attempt: 0,
            max_attempts,
            seq,
            ord: {
                self.next_ord += 1;
                self.next_ord
            },
            created_at: now,
            created_at_ms: unix_ms(),
            ready_since: now,
            started_at: None,
            start_deadline: new.start_deadline,
            retry_at: None,
            lease_token: None,
            lease_expires: None,
            cancel_requested: false,
            holds_key_slot: false,
            result: None,
            error: None,
            trace_context: new.trace_context,
            finished_at: None,
            parent: new.parent,
            block: new.block,
            checkpoints: Vec::new(),
            limits: Limits::new(new.timeout_ms, new.max_duration_ms),
            wake_at: new.delay_ms.map(|ms| now + Duration::from_millis(ms)),
            retry: new.retry.map(Box::new),
            spawned_by: new.spawned_by.map(Box::new),
            children: Vec::new(),
            compacted: false,
        }
    }

    /// Starts the timer of an execution or multi-block task that is now `Sleeping`.
    fn put_to_sleep(&mut self, id: TaskId, queue: &str, at: Instant) {
        if let Some(t) = self.tasks.get_mut(&id) {
            t.state = TaskState::Sleeping;
        }
        self.timers.insert((at, id));
        if let Some(q) = self.queues.get_mut(queue) {
            q.sleeping += 1;
        }
    }

    /// Submits a multi-block task: compiles its plan and starts the first blocks.
    fn submit_graph(
        &mut self,
        mut req: SubmitRequest,
        spawned_by: Option<SpawnedBy>,
        now: Instant,
    ) -> Result<(TaskView, bool), Error> {
        if let Some(key) = &req.idempotency_key
            && let Some(existing) = self
                .graph_idempotency
                .get(&(req.queue.clone(), key.clone()))
            && let Some(g) = self.graphs.get(existing)
        {
            return Ok((g.view(), false));
        }
        if let Some(key) = &req.idempotency_key
            && let Some(rec) = self.archived_key(&req.queue, key, true, now)
        {
            return Ok((rec.view(), false));
        }
        if let Some(view) =
            self.pending_paged_view(&req.queue, req.idempotency_key.as_deref(), true)
        {
            return Ok((view, false));
        }

        let plan = req
            .plan
            .take()
            .ok_or_else(|| Error::Invalid("missing plan".into()))?;
        let on_failure = req.on_failure.take();
        let graph = Graph::compile(&plan, on_failure.as_ref())?;
        validate::plan(&plan)?;
        on_failure.as_ref().map_or(Ok(()), validate::plan)?;
        for spec in graph.blocks() {
            if let Some(q) = &spec.queue {
                validate_name(q)?;
            }
        }
        let place = self.placement(&req.queue, req.delay_ms.is_some())?;
        let n = graph.blocks().len();
        let id = spawned_by.as_ref().map_or_else(Uuid::new_v4, child_id);
        if !self.queues.contains_key(&req.queue) {
            self.dirty_queues.insert(req.queue.clone());
            self.queues.insert(
                req.queue.clone(),
                QueueState::new(self.default_config.clone()),
            );
        }
        self.next_seq += 1;
        let g = GraphTask {
            id,
            queue: req.queue,
            payload: req.payload.into(),
            plan,
            on_failure,
            graph,
            idempotency_key: req.idempotency_key,
            idempotency_ttl_ms: req.idempotency_ttl_ms,
            concurrency_key: req.concurrency_key,
            holds_key: false,
            seq: self.next_seq,
            priority: req.priority,
            max_attempts: req
                .retry
                .as_ref()
                .and_then(|r| r.max_attempts)
                .or(req.max_attempts),
            timeout_ms: req.timeout_ms,
            max_duration_ms: req.max_duration_ms,
            trace_context: req.trace_context,
            start_deadline: req
                .start_deadline_ms
                .map(|ms| now + Duration::from_millis(ms)),
            wake_at: req.delay_ms.map(|ms| now + Duration::from_millis(ms)),
            state: TaskState::Queued,
            created_at: now,
            created_at_ms: unix_ms(),
            finished_at: None,
            cancel_requested: false,
            error: None,
            runs: vec![None; n],
            results: vec![None; n],
            errors: vec![None; n],
            retry: req.retry,
            spawned_by: spawned_by.map(Box::new),
            compacted: false,
        };
        if place == Place::Store {
            let view = g.view();
            let record = g.record(self.clock);
            self.page_out(
                &g.queue,
                g.priority,
                g.idempotency_key.as_ref(),
                true,
                &view,
            );
            self.paged_out.push(Change::PageOutGraph(Box::new(record)));
            return Ok((view, true));
        }
        if let Some(key) = &g.idempotency_key {
            self.graph_idempotency
                .insert((g.queue.clone(), key.clone()), id);
        }
        let (wake_at, queue) = (g.wake_at, g.queue.clone());
        self.graphs.insert(id, Box::new(g));
        self.dirty_graphs.insert(id);
        match wake_at {
            Some(at) => {
                if let Some(g) = self.graphs.get_mut(&id) {
                    g.state = TaskState::Sleeping;
                }
                self.put_to_sleep(id, &queue, at);
            }
            None => self.admit_graph(id, now),
        }
        self.pump(now);
        let view = self
            .graphs
            .get(&id)
            .map(|g| g.view())
            .ok_or(Error::NotFound(id))?;
        Ok((view, true))
    }

    /// Starts a multi-block task, or queues it behind its concurrency key.
    fn admit_graph(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        // Counts as waiting until a worker takes one of its blocks.
        if let Some(q) = self.queues.get_mut(&g.queue) {
            q.resident.insert(id);
        }
        if let Some(key) = &g.concurrency_key {
            let limit = self
                .queues
                .get(&g.queue)
                .map_or(self.default_config.max_per_key, |q| q.config.max_per_key);
            let gate = self
                .graph_keys
                .entry((g.queue.clone(), key.clone()))
                .or_default();
            if gate.active >= limit {
                gate.waiting.push_back(id);
                if let Some(deadline) = g.start_deadline {
                    self.deadlines.insert((deadline, id));
                }
                return;
            }
            gate.active += 1;
            g.holds_key = true;
        }
        self.start_graph(id, now);
    }

    fn start_graph(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        g.state = TaskState::Running;
        self.dirty_graphs.insert(id);
        self.advance_graph(id, now);
        // The task's start deadline applies only to the blocks it starts with.
        if let Some(g) = self.graphs.get_mut(&id) {
            g.start_deadline = None;
        }
    }

    /// Frees a task-level key slot and starts the next waiting task of that key.
    fn release_graph_key(&mut self, queue: &str, key: &str, now: Instant) {
        let gate_key = (queue.to_owned(), key.to_owned());
        if let Some(q) = self.queues.get_mut(queue) {
            q.page_after = None; // the key's next task may be paged in now
        }
        let Some(gate) = self.graph_keys.get_mut(&gate_key) else {
            return;
        };
        gate.active = gate.active.saturating_sub(1);
        // Skip tasks cancelled or expired while they waited, including those whose
        // deadline passed since the last tick.
        let mut late = Vec::new();
        let next = loop {
            let Some(next) = gate.waiting.pop_front() else {
                break None;
            };
            match self.graphs.get(&next) {
                Some(g) if g.state != TaskState::Queued => {}
                Some(g) if g.start_deadline.is_some_and(|d| d <= now) => late.push(next),
                Some(_) => break Some(next),
                None => {}
            }
        };
        match next {
            Some(next) => {
                gate.active += 1;
                if let Some(g) = self.graphs.get_mut(&next) {
                    g.holds_key = true;
                }
                self.start_graph(next, now);
            }
            None if gate.active == 0 => {
                self.graph_keys.remove(&gate_key);
            }
            None => {}
        }
        for id in late {
            self.expire_graph(id, now);
        }
    }

    /// Ends a task whose start deadline passed while it waited for its key.
    fn expire_graph(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if g.state != TaskState::Queued {
            return;
        }
        g.graph.cancel(false); // nothing started, so this only marks the blocks skipped
        g.error = Some("start deadline passed".into());
        self.close_graph(id, TaskState::Expired, now);
    }

    /// Re-evaluates a task's plan and carries out what it decides.
    fn advance_graph(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if g.state != TaskState::Running {
            return;
        }
        let actions = g.graph.advance();
        self.apply_actions(id, actions, now);
    }

    fn apply_actions(&mut self, id: TaskId, actions: Actions, now: Instant) {
        self.dirty_graphs.insert(id);
        if let Some(g) = self.graphs.get_mut(&id)
            && g.graph.status() == NodeStatus::Failed
            && g.error.is_none()
            && !g.cancel_requested
        {
            // Before the failure steps run, so that they and the task's view show it.
            g.error = g.first_error(0..g.graph.plan_blocks());
        }
        for b in actions.start {
            let Some(g) = self.graphs.get(&id) else {
                return;
            };
            let Some(spec) = g.graph.blocks().get(b) else {
                continue;
            };
            let new = NewTask {
                queue: spec.queue.clone().unwrap_or_else(|| g.queue.clone()),
                payload: spec.payload.clone(),
                concurrency_key: spec.concurrency_key.clone(),
                idempotency_key: None,
                idempotency_ttl_ms: None,
                priority: spec.priority.unwrap_or(g.priority),
                max_attempts: spec
                    .retry
                    .as_ref()
                    .and_then(|r| r.max_attempts)
                    .or(spec.max_attempts)
                    .or(g.max_attempts),
                retry: own_retry(spec.retry.as_deref(), g.retry.as_ref()),
                // The task's start deadline applies to the blocks it starts with.
                start_deadline: g.start_deadline,
                delay_ms: spec.delay_ms,
                timeout_ms: spec.timeout_ms.or(g.timeout_ms),
                max_duration_ms: spec.max_duration_ms.or(g.max_duration_ms),
                trace_context: g.trace_context.clone(),
                parent: Some((id, b)),
                block: Some(spec.name.clone()),
                seq: Some(g.seq),
                spawned_by: None,
            };
            let run = self.create_task(new, now);
            if let Some(slot) = self.graphs.get_mut(&id).and_then(|g| g.runs.get_mut(b)) {
                *slot = Some(run);
            }
        }
        for b in actions.cancel {
            let run = self
                .graphs
                .get(&id)
                .and_then(|g| g.runs.get(b).copied().flatten());
            if let Some(run) = run {
                // Finishing a queued run reports back through the inbox.
                let _ = self.cancel_run(run, now);
            }
        }
        if let Some(status) = actions.finished {
            self.finish_graph(id, status, now);
        }
    }

    fn finish_graph(&mut self, id: TaskId, status: NodeStatus, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if g.state.is_terminal() {
            return;
        }
        let state = match status {
            _ if g.cancel_requested => TaskState::Cancelled,
            NodeStatus::Succeeded => TaskState::Succeeded,
            NodeStatus::Failed | NodeStatus::Running => TaskState::Failed,
        };
        if let Some(e) = g.first_error(g.graph.plan_blocks()..g.errors.len()) {
            g.error = Some(match g.error.take() {
                Some(first) => format!("{first}; on_failure: {e}"),
                None => format!("on_failure: {e}"),
            });
        }
        self.close_graph(id, state, now);
    }

    /// Moves a multi-block task to a terminal state and frees its key if it is idle.
    fn close_graph(&mut self, id: TaskId, state: TaskState, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if g.state == TaskState::Sleeping
            && let Some(q) = self.queues.get_mut(&g.queue)
        {
            q.sleeping = q.sleeping.saturating_sub(1);
        }
        g.wake_at = None;
        g.state = state;
        g.finished_at = Some(now);
        if state == TaskState::Failed {
            let r = g.record(self.clock);
            let letter = DeadLetter {
                id,
                queue: r.queue.clone(),
                graph: true,
                error: r.error.clone(),
                attempts: 0,
                created_at_ms: r.created_at_ms,
                failed_at_ms: self.clock.ms_of(now),
                request: SubmitRequest {
                    queue: r.queue,
                    payload: r.payload,
                    concurrency_key: r.concurrency_key,
                    idempotency_key: r.idempotency_key,
                    idempotency_ttl_ms: r.idempotency_ttl_ms,
                    priority: r.priority,
                    max_attempts: r.max_attempts,
                    timeout_ms: r.timeout_ms,
                    max_duration_ms: r.max_duration_ms,
                    trace_context: r.trace_context,
                    plan: Some(r.plan),
                    on_failure: r.on_failure,
                    retry: r.retry,
                    ..SubmitRequest::default()
                },
            };
            self.dead_letters.push(Change::DeadLetter(Box::new(letter)));
        }
        if let Some(q) = self.queues.get_mut(&g.queue)
            && q.resident.remove(&id)
            && g.concurrency_key.is_some()
        {
            q.page_after = None;
        }
        self.dirty_graphs.insert(id);
        if g.spawned_by.is_some() {
            self.child_inbox.push(id);
        }
        self.finished_graphs.push_back((now, id));
        self.events.push(Event::TaskFinished {
            id,
            queue: g.queue.clone(),
            state: g.state,
            total_time: now.saturating_duration_since(g.created_at),
        });
        self.release_key_if_idle(id, now);
    }

    /// Releases a finished task's key once none of its blocks is active. A task can be
    /// decided while cancelled blocks still run on their workers; until those stop, the
    /// next task of the key must wait.
    fn release_key_if_idle(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if !g.state.is_terminal() || g.graph.has_active_blocks() {
            return;
        }
        if std::mem::replace(&mut g.holds_key, false)
            && let Some(key) = g.concurrency_key.clone()
        {
            let queue = g.queue.clone();
            self.release_graph_key(&queue, &key, now);
        }
    }

    /// Advances the tasks whose block executions finished, until nothing changes.
    /// Cancelling a block can finish it at once, so this loops.
    fn pump(&mut self, now: Instant) {
        loop {
            if let Some(child) = self.child_inbox.pop() {
                self.child_finished(child, now);
            } else if let Some(parent) = self.closed_parents.pop() {
                self.parent_closed(parent, now);
            } else if !self.graph_inbox.is_empty() {
                self.pump_graphs(now);
            } else {
                break;
            }
        }
    }

    /// Advances the tasks whose block executions finished.
    fn pump_graphs(&mut self, now: Instant) {
        while let Some(run) = self.graph_inbox.pop() {
            let Some(task) = self.tasks.get(&run) else {
                continue;
            };
            let Some((gid, b)) = task.parent else {
                continue;
            };
            let outcome = match task.state {
                TaskState::Succeeded => BlockState::Succeeded,
                TaskState::Cancelled => BlockState::Cancelled,
                _ => BlockState::Failed,
            };
            let (result, error) = (task.result.clone(), task.error.clone());
            let Some(g) = self.graphs.get_mut(&gid) else {
                continue;
            };
            if g.runs.get(b) != Some(&Some(run)) {
                continue;
            }
            g.graph.block_finished(b, outcome);
            if outcome == BlockState::Succeeded {
                if let Some(slot) = g.results.get_mut(b) {
                    *slot = Some(result.unwrap_or(Packed::Null));
                }
            } else if let Some(slot) = g.errors.get_mut(b) {
                *slot = error;
            }
            self.dirty_graphs.insert(gid);
            self.advance_graph(gid, now);
            // The last block of an already decided task may have just stopped.
            self.release_key_if_idle(gid, now);
        }
    }

    /// Puts a queued task into the ready set, or behind its concurrency key.
    fn admit(&mut self, id: TaskId, now: Instant) {
        let Some(task) = self.tasks.get_mut(&id) else {
            return;
        };
        let Some(queue) = self.queues.get_mut(&task.queue) else {
            return;
        };
        if task.parent.is_none() && !task.has_run() {
            queue.resident.insert(id);
        }
        match &task.concurrency_key {
            Some(key) => {
                let active = queue.key_active.entry(key.clone()).or_insert(0);
                if *active < queue.config.max_per_key {
                    *active += 1;
                    task.holds_key_slot = true;
                    task.ready_since = now;
                    queue.ready.insert(task.ready_key());
                } else {
                    queue
                        .key_blocked
                        .entry(key.clone())
                        .or_default()
                        .push_back(id);
                    queue.key_blocked_count += 1;
                }
            }
            None => {
                task.ready_since = now;
                queue.ready.insert(task.ready_key());
            }
        }
    }

    /// Leases up to `max_tasks` ready tasks of `queue` to a worker, within the queue's
    /// running limit. Expired tasks found on the way are finished as `Expired`.
    pub fn poll(&mut self, queue_name: &str, max_tasks: usize, now: Instant) -> Vec<LeasedTask> {
        self.poll_submitted(queue_name, max_tasks, u64::MAX, now)
    }

    /// Like `poll`, but passes over tasks submitted after submit number `up_to`
    /// (see `last_submit_seq`). The blocks of a task count as submitted with it.
    pub fn poll_submitted(
        &mut self,
        queue_name: &str,
        max_tasks: usize,
        up_to: u64,
        now: Instant,
    ) -> Vec<LeasedTask> {
        let mut out = Vec::new();
        // Multi-block tasks one of whose blocks a worker took: they no longer wait.
        let mut begun = Vec::new();
        loop {
            if out.len() >= max_tasks {
                break;
            }
            let Some(queue) = self.queues.get_mut(queue_name) else {
                break;
            };
            if queue.running >= queue.config.max_running || queue.config.paused {
                break;
            }
            let Some(ready_key) = queue.next_ready(up_to) else {
                break;
            };
            queue.ready.remove(&ready_key);
            let lease_ms = queue.config.lease_ms;
            let id = ready_key.3;
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.start_deadline.is_some_and(|d| d <= now) && task.attempt == 0 {
                self.finish(
                    id,
                    TaskState::Expired,
                    Some("start deadline passed".into()),
                    now,
                );
                continue;
            }
            if task.limits.as_ref().is_some_and(|l| l.total_passed(now)) {
                // Out of time while it waited, after a lost lease.
                let error = task.limits.as_ref().map(|l| l.total_error());
                self.events.push(Event::TimedOut {
                    run: task.run_ref(),
                    queue: task.queue.clone(),
                    total: true,
                });
                self.finish(id, TaskState::Failed, error, now);
                continue;
            }
            if let Some(l) = task.limits.as_mut() {
                l.attempt_deadline = l.timeout_ms.map(|ms| now + Duration::from_millis(ms));
                if l.total_deadline.is_none() {
                    l.total_deadline = l.max_duration_ms.map(|ms| now + Duration::from_millis(ms));
                }
            }
            // Started: a later wait (sleep, retry) is no late start.
            task.start_deadline = None;
            match task.parent {
                None => {
                    if queue.resident.remove(&id) && task.concurrency_key.is_some() {
                        queue.page_after = None;
                    }
                }
                Some((g, _)) => begun.push(g),
            }
            self.next_token += 1;
            let token = self.next_token;
            let expires = task.lease_end(now, lease_ms);
            task.state = TaskState::Running;
            task.attempt += 1;
            task.started_at = Some(now);
            task.lease_token = Some(token);
            task.lease_expires = Some(expires);
            let queue_wait = now.saturating_duration_since(task.ready_since);
            let graph = task
                .parent
                .and_then(|(g, b)| Some((self.graphs.get(&g)?, b)));
            let (task_payload, results) = match graph {
                Some((g, _)) => (g.payload.get(), g.result_map()),
                None => (Value::Null, Map::new()),
            };
            out.push(LeasedTask {
                id,
                queue: task.queue.clone(),
                attempt: task.attempt,
                payload: task.payload.get(),
                lease_token: token,
                lease_ms,
                queue_wait_ms: duration_ms(queue_wait),
                trace_context: task.trace_context.clone(),
                parent_id: task.parent.map(|(g, _)| g),
                block: task.block.clone(),
                task_payload,
                results,
                failure: None,
                checkpoints: task.checkpoints.clone(),
            });
            if let (Some((g, b)), Some(leased)) = (graph, out.last_mut()) {
                leased.failure = g.failure(b, &self.tasks);
            }
            queue.running += 1;
            self.leases.insert((expires, token, id));
            self.dirty.insert(id);
            self.events.push(Event::Started {
                queue: queue_name.to_owned(),
                queue_wait,
            });
        }
        for g in begun {
            if let Some(graph) = self.graphs.get(&g)
                && let Some(q) = self.queues.get_mut(&graph.queue)
                && q.resident.remove(&g)
                && graph.concurrency_key.is_some()
            {
                q.page_after = None;
            }
        }
        self.pump(now);
        out
    }

    fn running_task_mut(&mut self, id: TaskId, token: u64) -> Result<&mut Task, Error> {
        let task = self.tasks.get_mut(&id).ok_or(Error::NotFound(id))?;
        if task.state != TaskState::Running || task.lease_token != Some(token) {
            return Err(Error::LeaseLost(id));
        }
        Ok(task)
    }

    /// Extends a lease.
    pub fn heartbeat(
        &mut self,
        id: TaskId,
        token: u64,
        now: Instant,
    ) -> Result<HeartbeatAck, Error> {
        let (lease_ms, queue_paused) = {
            let task = self.tasks.get(&id).ok_or(Error::NotFound(id))?;
            self.queues
                .get(&task.queue)
                .map_or((self.default_config.lease_ms, false), |q| {
                    (q.config.lease_ms, q.config.paused)
                })
        };
        let task = self.running_task_mut(id, token)?;
        let expires = task.lease_end(now, lease_ms);
        task.lease_expires = Some(expires);
        let ack = HeartbeatAck {
            cancel_requested: task.cancel_requested,
            queue_paused,
        };
        self.leases.insert((expires, token, id));
        self.dirty.insert(id);
        Ok(ack)
    }

    /// Records the outcome of an execution and releases its permit.
    pub fn complete(
        &mut self,
        id: TaskId,
        token: u64,
        outcome: Outcome,
        now: Instant,
    ) -> Result<TaskView, Error> {
        let task = self.running_task_mut(id, token)?;
        validate::outcome(&outcome)?;
        task.lease_token = None;
        task.lease_expires = None;
        let queue_name = task.queue.clone();
        self.dirty.insert(id);
        if let Some(queue) = self.queues.get_mut(&queue_name) {
            queue.running = queue.running.saturating_sub(1);
        }
        match outcome {
            Outcome::Success { result } => {
                if let Some(task) = self.tasks.get_mut(&id) {
                    task.result = Some(result.into());
                }
                self.finish(id, TaskState::Succeeded, None, now);
            }
            Outcome::Failure { error, retryable } => {
                let (cancel_requested, can_retry) = self
                    .tasks
                    .get(&id)
                    .map(|t| {
                        let refused = t.retry.as_ref().is_some_and(|r| r.refuses(&error));
                        (t.cancel_requested, t.attempt < t.max_attempts && !refused)
                    })
                    .unwrap_or((false, false));
                if cancel_requested {
                    self.finish(id, TaskState::Cancelled, Some(error), now);
                } else if retryable && can_retry {
                    self.schedule_retry(id, error, now);
                } else {
                    self.finish(id, TaskState::Failed, Some(error), now);
                }
            }
        }
        self.pump(now);
        self.tasks
            .get(&id)
            .map(|t| t.view())
            .ok_or(Error::NotFound(id))
    }

    /// Records a completed sub-block of a running execution and extends its lease.
    ///
    /// Fenced by the lease token: a worker whose lease was lost (and whose task may be
    /// running elsewhere) gets `LeaseLost` and must stop. Recording the same name twice
    /// keeps the first output, so a retried request is harmless.
    pub fn checkpoint(
        &mut self,
        id: TaskId,
        token: u64,
        name: &str,
        output: Value,
        now: Instant,
    ) -> Result<CheckpointAck, Error> {
        check_sub_block_name(name)?;
        validate::json("sub-block output", &output)?;
        let lease_ms = {
            let task = self.tasks.get(&id).ok_or(Error::NotFound(id))?;
            self.queues
                .get(&task.queue)
                .map_or(self.default_config.lease_ms, |q| q.config.lease_ms)
        };
        let task = self.running_task_mut(id, token)?;
        let recorded = !task.checkpoints.iter().any(|c| c.name == name);
        if recorded {
            if task.checkpoints.len() >= MAX_CHECKPOINTS {
                return Err(Error::Invalid(format!(
                    "an execution records at most {MAX_CHECKPOINTS} sub-blocks"
                )));
            }
            task.checkpoints.push(Checkpoint {
                name: name.to_owned(),
                output,
                attempt: task.attempt,
                at_ms: unix_ms(),
            });
        }
        let expires = task.lease_end(now, lease_ms);
        task.lease_expires = Some(expires);
        let ack = CheckpointAck {
            recorded,
            cancel_requested: task.cancel_requested,
        };
        let queue = task.queue.clone();
        self.leases.insert((expires, token, id));
        self.dirty.insert(id);
        if recorded {
            self.events.push(Event::Checkpointed { queue });
        }
        Ok(ack)
    }

    /// Puts a running execution to sleep for `duration_ms`: records sub-block `name` (so the
    /// handler, run again, skips the sleep), ends the lease and frees the worker and permit.
    /// When the timer fires the execution is queued again and its handler runs from the
    /// start, without using up an attempt. It keeps its concurrency key while it sleeps.
    ///
    /// Fenced like `checkpoint`. A cancelled execution ends as cancelled instead, and one
    /// that would wake after its `max_duration_ms` fails.
    pub fn sleep(
        &mut self,
        id: TaskId,
        token: u64,
        name: &str,
        duration_ms: u64,
        now: Instant,
    ) -> Result<SleepAck, Error> {
        check_sub_block_name(name)?;
        validate::delay("sleep duration_ms", Some(duration_ms))?;
        let at = now + Duration::from_millis(duration_ms);
        let wake_at_ms = self.clock.ms_of(at);
        let task = self.running_task_mut(id, token)?;
        if task.checkpoints.iter().any(|c| c.name == name) {
            return Err(Error::Invalid(format!(
                "this execution already has a sub-block or sleep named {name:?}"
            )));
        }
        if task.checkpoints.len() >= MAX_CHECKPOINTS {
            return Err(Error::Invalid(format!(
                "an execution records at most {MAX_CHECKPOINTS} sub-blocks"
            )));
        }
        task.lease_token = None;
        task.lease_expires = None;
        let queue_name = task.queue.clone();
        let run = task.run_ref();
        self.dirty.insert(id);
        if let Some(queue) = self.queues.get_mut(&queue_name) {
            queue.running = queue.running.saturating_sub(1);
        }
        let Some(task) = self.tasks.get_mut(&id) else {
            return Err(Error::NotFound(id));
        };
        if task.cancel_requested {
            self.finish(id, TaskState::Cancelled, Some("cancelled".into()), now);
            self.pump(now);
            return Ok(SleepAck { wake_at_ms: None });
        }
        if let Some(l) = task.limits.as_ref().filter(|l| l.total_passed(at)) {
            let error = format!("sleep {name:?} would end too late; {}", l.total_error());
            self.events.push(Event::TimedOut {
                run,
                queue: queue_name,
                total: true,
            });
            self.finish(id, TaskState::Failed, Some(error), now);
            self.pump(now);
            return Ok(SleepAck { wake_at_ms: None });
        }
        task.checkpoints.push(Checkpoint {
            name: name.to_owned(),
            output: serde_json::json!({ "wake_at_ms": wake_at_ms }),
            attempt: task.attempt,
            at_ms: unix_ms(),
        });
        task.wake_at = Some(at);
        self.put_to_sleep(id, &queue_name, at);
        self.events.push(Event::Sleeping {
            run,
            queue: queue_name,
            duration: Duration::from_millis(duration_ms),
        });
        Ok(SleepAck {
            wake_at_ms: Some(wake_at_ms),
        })
    }

    /// Wakes the sleeping executions and delayed multi-block tasks that are due.
    fn fire_timers(&mut self, now: Instant) {
        while let Some(&(at, id)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.pop_first();
            let lag = now.saturating_duration_since(at);
            if let Some(task) = self.tasks.get_mut(&id) {
                if task.state == TaskState::Waiting {
                    // The end of its `max_duration_ms`, while it waits for its children.
                    if let Some(l) = task.limits.as_ref().filter(|l| l.total_passed(now)) {
                        let error = l.total_error();
                        self.events.push(Event::TimedOut {
                            run: task.run_ref(),
                            queue: task.queue.clone(),
                            total: true,
                        });
                        self.finish(id, TaskState::Failed, Some(error), now);
                    }
                    continue;
                }
                if task.state != TaskState::Sleeping || task.wake_at != Some(at) {
                    continue;
                }
                task.wake_at = None;
                let (run, queue_name) = (task.run_ref(), task.queue.clone());
                if let Some(q) = self.queues.get_mut(&queue_name) {
                    q.sleeping = q.sleeping.saturating_sub(1);
                }
                self.requeue_after_wait(id, now);
                self.events.push(Event::Woke {
                    run,
                    queue: queue_name,
                    lag,
                });
            } else if let Some(g) = self.graphs.get_mut(&id) {
                if g.state != TaskState::Sleeping || g.wake_at != Some(at) {
                    continue;
                }
                g.state = TaskState::Queued;
                g.wake_at = None;
                self.dirty_graphs.insert(id);
                let queue_name = g.queue.clone();
                if let Some(q) = self.queues.get_mut(&queue_name) {
                    q.sleeping = q.sleeping.saturating_sub(1);
                }
                self.events.push(Event::Woke {
                    run: RunRef {
                        workflow_id: id,
                        id,
                        block: None,
                        attempt: 0,
                    },
                    queue: queue_name,
                    lag,
                });
                self.admit_graph(id, now);
            }
        }
    }

    /// Queues an execution again after a sleep or a wait for its children. The wait did not
    /// use up an attempt: the next start takes the same number. It kept its key slot.
    fn requeue_after_wait(&mut self, id: TaskId, now: Instant) {
        let Some(task) = self.tasks.get_mut(&id) else {
            return;
        };
        task.state = TaskState::Queued;
        task.attempt = task.attempt.saturating_sub(1);
        task.ready_since = now;
        self.dirty.insert(id);
        let (queue_name, holds, key) = (task.queue.clone(), task.holds_key_slot, task.ready_key());
        if holds {
            if let Some(q) = self.queues.get_mut(&queue_name) {
                q.ready.insert(key);
            }
        } else {
            self.admit(id, now);
        }
    }

    fn schedule_retry(&mut self, id: TaskId, error: String, now: Instant) {
        let Some(task) = self.tasks.get_mut(&id) else {
            return;
        };
        let queue_backoff = self
            .queues
            .get(&task.queue)
            .map_or(self.default_config.retry_backoff_ms, |q| {
                q.config.retry_backoff_ms
            });
        let policy = resolve_retry(task.retry.as_deref(), queue_backoff, task.max_attempts);
        let backoff = policy.backoff(task.attempt);
        let at = now + backoff;
        if let Some(l) = task.limits.as_ref().filter(|l| l.total_passed(at)) {
            // The next attempt could not start in time.
            let error = format!("{error}; {}", l.total_error());
            self.events.push(Event::TimedOut {
                run: task.run_ref(),
                queue: task.queue.clone(),
                total: true,
            });
            self.finish(id, TaskState::Failed, Some(error), now);
            return;
        }
        task.state = TaskState::RetryWait;
        task.retry_at = Some(at);
        task.error = Some(error);
        self.retries.insert((at, id));
        self.dirty.insert(id);
        if let Some(queue) = self.queues.get_mut(&task.queue) {
            queue.retry_wait += 1;
        }
        self.events.push(Event::Retrying {
            run: task.run_ref(),
            queue: task.queue.clone(),
            backoff,
        });
    }

    /// Cancels a task. A queued or retry-waiting execution is cancelled at once; a running
    /// one is flagged and its worker learns about it on its next heartbeat. Cancelling a
    /// multi-block task skips its pending blocks and cancels its active ones; its failure
    /// steps then run if a worker had taken a block, and are not cancelled themselves.
    pub fn cancel(&mut self, id: TaskId, now: Instant) -> Result<TaskView, Error> {
        if self.graphs.contains_key(&id) {
            self.cancel_graph(id, now);
            self.pump(now);
            return self
                .graphs
                .get(&id)
                .map(|g| g.view())
                .ok_or(Error::NotFound(id));
        }
        self.cancel_run(id, now)?;
        self.pump(now);
        self.tasks
            .get(&id)
            .map(|t| t.view())
            .ok_or(Error::NotFound(id))
    }

    /// Cancels a multi-block task (see `cancel`), without advancing others.
    fn cancel_graph(&mut self, id: TaskId, now: Instant) {
        let Some(g) = self.graphs.get_mut(&id) else {
            return;
        };
        if !g.state.is_terminal() && g.graph.status() == NodeStatus::Running {
            g.cancel_requested = true;
            let worked = g
                .runs
                .iter()
                .flatten()
                // An execution that is gone finished long ago.
                .any(|run| self.tasks.get(run).is_none_or(|t| t.has_run()));
            let actions = g.graph.cancel(g.on_failure.is_some() && worked);
            self.apply_actions(id, actions, now);
        }
    }

    fn cancel_run(&mut self, id: TaskId, now: Instant) -> Result<(), Error> {
        let task = self.tasks.get_mut(&id).ok_or(Error::NotFound(id))?;
        match task.state {
            TaskState::Queued => {
                self.remove_from_waiting(id);
                self.finish(id, TaskState::Cancelled, None, now);
            }
            TaskState::RetryWait => {
                if let Some(queue) = self.queues.get_mut(&task.queue) {
                    queue.retry_wait = queue.retry_wait.saturating_sub(1);
                }
                task.retry_at = None;
                self.finish(id, TaskState::Cancelled, None, now);
            }
            TaskState::Sleeping => {
                if let Some(queue) = self.queues.get_mut(&task.queue) {
                    queue.sleeping = queue.sleeping.saturating_sub(1);
                }
                task.wake_at = None;
                self.finish(id, TaskState::Cancelled, None, now);
            }
            TaskState::Waiting => self.finish(id, TaskState::Cancelled, None, now),
            TaskState::Running => {
                task.cancel_requested = true;
                self.dirty.insert(id);
            }
            _ => {}
        }
        Ok(())
    }

    /// Removes a queued task from the ready set or its key's blocked list.
    fn remove_from_waiting(&mut self, id: TaskId) {
        let Some(task) = self.tasks.get(&id) else {
            return;
        };
        let Some(queue) = self.queues.get_mut(&task.queue) else {
            return;
        };
        if !queue.ready.remove(&task.ready_key())
            && let Some(key) = &task.concurrency_key
            && let Some(blocked) = queue.key_blocked.get_mut(key)
            && let Some(pos) = blocked.iter().position(|b| *b == id)
        {
            blocked.remove(pos);
            queue.key_blocked_count -= 1;
            if blocked.is_empty() {
                queue.key_blocked.remove(key);
            }
        }
    }

    /// Moves a task to a terminal state and releases its concurrency-key slot.
    fn finish(&mut self, id: TaskId, state: TaskState, error: Option<String>, now: Instant) {
        let Some(task) = self.tasks.get_mut(&id) else {
            return;
        };
        task.state = state;
        task.finished_at = Some(now);
        self.dirty.insert(id);
        if error.is_some() {
            task.error = error;
        }
        if state == TaskState::Failed && task.parent.is_none() {
            let letter = DeadLetter {
                id,
                queue: task.queue.clone(),
                graph: false,
                error: task.error.clone(),
                attempts: task.attempt,
                created_at_ms: task.created_at_ms,
                failed_at_ms: self.clock.ms_of(now),
                request: SubmitRequest {
                    queue: task.queue.clone(),
                    payload: task.payload.get(),
                    concurrency_key: task.concurrency_key.clone(),
                    idempotency_key: task.idempotency_key.clone(),
                    idempotency_ttl_ms: task.idempotency_ttl_ms,
                    priority: task.priority,
                    max_attempts: Some(task.max_attempts),
                    timeout_ms: task.limits.as_ref().and_then(|l| l.timeout_ms),
                    max_duration_ms: task.limits.as_ref().and_then(|l| l.max_duration_ms),
                    trace_context: task.trace_context.clone(),
                    retry: task.retry.as_deref().cloned(),
                    ..SubmitRequest::default()
                },
            };
            self.dead_letters.push(Change::DeadLetter(Box::new(letter)));
        }
        let run = task.run_ref();
        let error = task.error.clone();
        let run_time = task.started_at.map(|s| now.saturating_duration_since(s));
        let total_time = now.saturating_duration_since(task.created_at);
        let queue_name = task.queue.clone();
        let key = task.concurrency_key.clone();
        let held = std::mem::replace(&mut task.holds_key_slot, false);
        if task.spawned_by.is_some() {
            self.child_inbox.push(id);
        }
        if !task.children.is_empty() {
            self.closed_parents.push(id);
        }
        if task.parent.is_some() {
            self.graph_inbox.push(id);
        } else if let Some(q) = self.queues.get_mut(&queue_name)
            && q.resident.remove(&id)
            && key.is_some()
        {
            q.page_after = None;
        }
        self.finished.push_back((now, id));
        self.events.push(Event::Finished {
            run,
            queue: queue_name.clone(),
            state,
            error,
            run_time,
            total_time,
        });
        if held && let Some(key) = key {
            self.release_key_slot(&queue_name, &key, now);
        }
    }

    /// Frees one slot of a concurrency key and promotes the next blocked task of that key.
    fn release_key_slot(&mut self, queue_name: &str, key: &str, now: Instant) {
        let Some(queue) = self.queues.get_mut(queue_name) else {
            return;
        };
        queue.page_after = None; // the key's next task may be paged in now
        if let Some(active) = queue.key_active.get_mut(key) {
            *active = active.saturating_sub(1);
        }
        let next = queue.key_blocked.get_mut(key).and_then(VecDeque::pop_front);
        if queue.key_blocked.get(key).is_some_and(VecDeque::is_empty) {
            queue.key_blocked.remove(key);
        }
        match next {
            Some(next_id) => {
                queue.key_blocked_count -= 1;
                if let Some(active) = queue.key_active.get_mut(key) {
                    *active += 1;
                }
                if let Some(task) = self.tasks.get_mut(&next_id) {
                    task.holds_key_slot = true;
                    task.ready_since = now;
                    queue.ready.insert(task.ready_key());
                }
            }
            None => {
                if queue.key_active.get(key) == Some(&0) {
                    queue.key_active.remove(key);
                }
            }
        }
    }

    /// Housekeeping: expires leases and start deadlines, starts due retries and
    /// forgets finished tasks past retention. Call every few hundred milliseconds.
    pub fn tick(&mut self, now: Instant) {
        // Expired leases: release the permit, retry or fail.
        while let Some(&(at, token, id)) = self.leases.first() {
            if at > now {
                break;
            }
            self.leases.pop_first();
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.state != TaskState::Running
                || task.lease_token != Some(token)
                || task.lease_expires.is_some_and(|e| e > now)
            {
                continue;
            }
            task.lease_token = None;
            task.lease_expires = None;
            let queue_name = task.queue.clone();
            let run = task.run_ref();
            let can_retry = task.attempt < task.max_attempts && !task.cancel_requested;
            // Which time limit, if any, ended the lease: (all attempts, error). A cancelled
            // execution ends as cancelled instead.
            let timed_out = match task.limits.as_ref() {
                _ if task.cancel_requested => None,
                Some(l) if l.total_passed(now) => Some((true, l.total_error())),
                Some(l) if l.attempt_deadline.is_some_and(|d| d <= now) => Some((
                    false,
                    format!(
                        "timed out: the attempt took longer than timeout_ms ({} ms)",
                        l.timeout_ms.unwrap_or(0)
                    ),
                )),
                _ => None,
            };
            if let Some(queue) = self.queues.get_mut(&queue_name) {
                queue.running = queue.running.saturating_sub(1);
            }
            if let Some((total, error)) = timed_out {
                self.events.push(Event::TimedOut {
                    run,
                    queue: queue_name,
                    total,
                });
                if can_retry && !total {
                    self.schedule_retry(id, error, now);
                } else {
                    self.finish(id, TaskState::Failed, Some(error), now);
                }
                continue;
            }
            self.events.push(Event::LeaseExpired {
                run: run.clone(),
                queue: queue_name.clone(),
            });
            if can_retry {
                // Keeps its key slot, so per-key order is preserved.
                self.dirty.insert(id);
                if let Some(task) = self.tasks.get_mut(&id) {
                    task.state = TaskState::Queued;
                    task.ready_since = now;
                    let key = task.ready_key();
                    if let Some(queue) = self.queues.get_mut(&task.queue) {
                        queue.ready.insert(key);
                    }
                }
                self.events.push(Event::Retrying {
                    run,
                    queue: queue_name,
                    backoff: Duration::ZERO,
                });
            } else if self.tasks.get(&id).is_some_and(|t| t.cancel_requested) {
                self.finish(
                    id,
                    TaskState::Cancelled,
                    Some("lease expired after cancel".into()),
                    now,
                );
            } else {
                self.finish(id, TaskState::Failed, Some("lease expired".into()), now);
            }
        }

        self.fire_timers(now);

        // Due retries go back to the ready set (they still hold their key slot).
        while let Some(&(at, id)) = self.retries.first() {
            if at > now {
                break;
            }
            self.retries.pop_first();
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.state != TaskState::RetryWait || task.retry_at != Some(at) {
                continue;
            }
            task.state = TaskState::Queued;
            task.retry_at = None;
            task.ready_since = now;
            self.dirty.insert(id);
            let key = task.ready_key();
            if let Some(queue) = self.queues.get_mut(&task.queue) {
                queue.retry_wait = queue.retry_wait.saturating_sub(1);
                queue.ready.insert(key);
            }
            self.events.push(Event::Requeued {
                queue: task.queue.clone(),
            });
        }

        // Start deadlines of tasks that never started.
        while let Some(&(at, id)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.deadlines.pop_first();
            let expired = self.tasks.get(&id).is_some_and(|t| {
                t.state == TaskState::Queued && t.attempt == 0 && t.start_deadline.is_some()
            });
            if expired {
                self.remove_from_waiting(id);
                self.finish(
                    id,
                    TaskState::Expired,
                    Some("start deadline passed".into()),
                    now,
                );
            } else {
                // Only does something for a multi-block task still waiting for its key.
                self.expire_graph(id, now);
            }
        }

        self.pump(now);

        // Retention of finished multi-block tasks.
        let max_finished = self.max_finished.unwrap_or(usize::MAX);
        let mut still_held = Vec::new();
        while let Some(&(at, id)) = self.finished_graphs.front() {
            if now.saturating_duration_since(at) < self.retention
                && self.finished_graphs.len() <= max_finished
            {
                break;
            }
            self.finished_graphs.pop_front();
            if self.graphs.get(&id).is_some_and(|g| g.holds_key) {
                // A cancelled block still runs; forgetting the task would leak its key.
                still_held.push((now, id));
                continue;
            }
            if let Some(g) = self.graphs.remove(&id) {
                self.dirty_graphs.remove(&id);
                self.deleted_graphs.push(id);
                if let Some(key) = g.idempotency_key {
                    let k = (g.queue, key);
                    if self.graph_idempotency.get(&k) == Some(&id) {
                        self.graph_idempotency.remove(&k);
                        let (queue, key) = k;
                        let rec = KeyRecord {
                            queue,
                            key,
                            graph: true,
                            task_id: id,
                            state: g.state,
                            attempt: 0,
                            max_attempts: g.max_attempts.unwrap_or(0),
                            priority: g.priority,
                            created_at_ms: g.created_at_ms,
                            finished_at_ms: self.clock.ms_of(g.finished_at.unwrap_or(at)),
                            expires_at_ms: 0,
                        };
                        self.archive_key(rec, g.idempotency_ttl_ms, now);
                    }
                }
            }
        }
        self.finished_graphs.extend(still_held);

        // Retention of finished tasks.
        let mut needed = Vec::new();
        while let Some(&(at, id)) = self.finished.front() {
            if now.saturating_duration_since(at) < self.retention
                && self.finished.len() <= max_finished
            {
                break;
            }
            self.finished.pop_front();
            if self.needed_on_failure(id) {
                needed.push((now, id));
                continue;
            }
            if let Some(task) = self.tasks.remove(&id) {
                self.dirty.remove(&id);
                self.deleted.push(id);
                if let Some(key) = task.idempotency_key {
                    let k = (task.queue, key);
                    if self.idempotency.get(&k) == Some(&id) {
                        self.idempotency.remove(&k);
                        let (queue, key) = k;
                        let rec = KeyRecord {
                            queue,
                            key,
                            graph: false,
                            task_id: id,
                            state: task.state,
                            attempt: task.attempt,
                            max_attempts: task.max_attempts,
                            priority: task.priority,
                            created_at_ms: task.created_at_ms,
                            finished_at_ms: self.clock.ms_of(task.finished_at.unwrap_or(at)),
                            expires_at_ms: 0,
                        };
                        self.archive_key(rec, task.idempotency_ttl_ms, now);
                    }
                }
            }
        }

        // Archived keys leave memory when they expire or, with a store, once it has them.
        while let Some((at, _)) = self.archived_drops.first() {
            if *at > now {
                break;
            }
            if let Some((at, k)) = self.archived_drops.pop_first()
                && self
                    .archived
                    .get(&k)
                    .is_some_and(|(drop_at, _)| *drop_at == at)
            {
                self.archived.remove(&k);
            }
        }

        self.finished.extend(needed);

        self.release_spare_capacity();
    }

    /// True for a block whose saved sub-blocks the failure steps of its task may still ask for.
    fn needed_on_failure(&self, run: TaskId) -> bool {
        self.tasks.get(&run).is_some_and(|t| {
            t.state != TaskState::Succeeded
                && t.parent
                    .and_then(|(g, _)| self.graphs.get(&g))
                    .is_some_and(|g| g.on_failure.is_some() && !g.state.is_terminal())
        })
    }

    /// Collections keep the capacity of their largest size; gives it back after a peak.
    fn release_spare_capacity(&mut self) {
        shrink_map(&mut self.tasks);
        shrink_map(&mut self.idempotency);
        shrink_map(&mut self.graphs);
        shrink_map(&mut self.graph_idempotency);
        shrink_map(&mut self.graph_keys);
        shrink_map(&mut self.archived);
        for q in self.queues.values_mut() {
            shrink_map(&mut q.key_blocked);
            shrink_map(&mut q.key_active);
        }
        for finished in [&mut self.finished, &mut self.finished_graphs] {
            if let Some(cap) = spare_capacity(finished.len(), finished.capacity()) {
                finished.shrink_to(cap);
            }
        }
    }

    /// Takes the durable changes made since the last call, in apply order:
    /// queue configs, then deletions, then snapshots.
    pub fn drain_changes(&mut self) -> Vec<Change> {
        let mut out = Vec::with_capacity(
            self.dirty_queues.len()
                + self.deleted.len()
                + self.dirty.len()
                + self.dirty_graphs.len()
                + self.deleted_graphs.len(),
        );
        for name in std::mem::take(&mut self.dirty_queues) {
            if let Some(q) = self.queues.get(&name) {
                out.push(Change::UpsertQueue {
                    name,
                    config: q.config.clone(),
                });
            }
        }
        out.extend(
            std::mem::take(&mut self.deleted)
                .into_iter()
                .map(Change::DeleteTask),
        );
        out.extend(
            std::mem::take(&mut self.deleted_graphs)
                .into_iter()
                .map(Change::DeleteGraph),
        );
        out.extend(
            std::mem::take(&mut self.new_archived)
                .into_iter()
                .map(|r| Change::ArchiveKey(Box::new(r))),
        );
        out.append(&mut self.paged_out);
        out.append(&mut self.dead_letters);
        let clock = self.clock;
        for id in std::mem::take(&mut self.dirty_graphs) {
            if let Some(g) = self.graphs.get_mut(&id)
                && !g.compacted
            {
                out.push(Change::UpsertGraph(Box::new(g.record(clock))));
                if g.is_settled() {
                    g.compact();
                }
            }
        }
        for id in std::mem::take(&mut self.dirty) {
            if let Some(task) = self.tasks.get_mut(&id)
                && !task.compacted
            {
                out.push(Change::UpsertTask(Box::new(task.record(clock))));
                // Children that end later still change its counts.
                if task.state.is_terminal() && !task.has_unfinished_children() {
                    task.compact();
                }
            }
        }
        out
    }

    /// Rebuilds a scheduler from persisted state.
    ///
    /// Running tasks keep their leases (with their persisted expiry), so workers that
    /// survived the restart can still complete them; leases of dead workers expire
    /// and the tasks are retried. Tasks keep their per-key order.
    ///
    /// Multi-block tasks come back with their plan progress; their active blocks are
    /// ordinary executions above, so a block interrupted mid-way resumes from its
    /// last checkpoint. A graph record that cannot be rebuilt is returned as an error.
    pub fn restore(
        default_config: QueueConfig,
        retention: Duration,
        queues: Vec<(String, QueueConfig)>,
        mut records: Vec<TaskRecord>,
        graphs: Vec<GraphRecord>,
        now: Instant,
    ) -> Result<Self, Error> {
        let mut s = Self::new(default_config, retention);
        s.clock = Clock::new(now);
        let clock = s.clock;
        for (name, config) in queues {
            s.queues.insert(name, QueueState::new(config));
        }
        let mut graphs = graphs;
        graphs.sort_by_key(|g| g.seq);
        let mut queued_graphs = Vec::new();
        // Tasks with an unfinished block: they keep their key even if already decided.
        let with_live_blocks: HashSet<TaskId> = records
            .iter()
            .filter(|r| !r.state.is_terminal())
            .filter_map(|r| r.parent_id)
            .collect();
        for r in graphs {
            let mut g = GraphTask::from_record(r, clock)?;
            if let Some(key) = &g.idempotency_key {
                s.graph_idempotency
                    .insert((g.queue.clone(), key.clone()), g.id);
            }
            match g.state {
                TaskState::Queued => queued_graphs.push(g.id),
                TaskState::Running => {}
                TaskState::Sleeping => {
                    s.timers.insert((g.wake_at.unwrap_or(now), g.id));
                    s.queues
                        .entry(g.queue.clone())
                        .or_insert_with(|| QueueState::new(s.default_config.clone()))
                        .sleeping += 1;
                }
                _ => s
                    .finished_graphs
                    .push_back((g.finished_at.unwrap_or(now), g.id)),
            }
            if (g.state == TaskState::Running
                || (g.state.is_terminal() && with_live_blocks.contains(&g.id)))
                && let Some(key) = &g.concurrency_key
            {
                s.graph_keys
                    .entry((g.queue.clone(), key.clone()))
                    .or_default()
                    .active += 1;
                g.holds_key = true;
            }
            s.next_seq = s.next_seq.max(g.seq);
            if g.is_settled() {
                g.compact();
            }
            s.graphs.insert(g.id, Box::new(g));
        }
        s.finished_graphs
            .make_contiguous()
            .sort_by_key(|(at, _)| *at);
        records.sort_by_key(|r| r.seq);
        s.next_seq = s.next_seq.max(records.last().map_or(0, |r| r.seq));
        let max_token = records
            .iter()
            .filter_map(|r| r.lease_token)
            .max()
            .unwrap_or(0);
        s.next_token = s.next_token.max(max_token);

        let mut queued = Vec::new();
        let mut waiting = Vec::new();
        for r in records {
            let id = r.id;
            if !s.queues.contains_key(&r.queue) {
                s.queues
                    .insert(r.queue.clone(), QueueState::new(s.default_config.clone()));
            }
            let parent = r.parent_id;
            let mut task = Task::from_record(r, clock, now);
            s.next_ord += 1;
            task.ord = s.next_ord;
            if let (Some(gid), Some(block)) = (parent, &task.block)
                && let Some(b) = s.graphs.get(&gid).and_then(|g| g.graph.block_index(block))
            {
                task.parent = Some((gid, b));
            }
            if let Some(key) = &task.idempotency_key {
                s.idempotency.insert((task.queue.clone(), key.clone()), id);
            }
            match task.state {
                TaskState::Running => {
                    let expires = task.lease_expires.unwrap_or(now);
                    let token = task.lease_token.unwrap_or(0);
                    s.leases.insert((expires, token, id));
                    if let Some(q) = s.queues.get_mut(&task.queue) {
                        q.running += 1;
                        if let Some(key) = &task.concurrency_key {
                            *q.key_active.entry(key.clone()).or_insert(0) += 1;
                            task.holds_key_slot = true;
                        }
                    }
                }
                TaskState::RetryWait => {
                    s.retries.insert((task.retry_at.unwrap_or(now), id));
                    if let Some(q) = s.queues.get_mut(&task.queue) {
                        q.retry_wait += 1;
                        if let Some(key) = &task.concurrency_key {
                            *q.key_active.entry(key.clone()).or_insert(0) += 1;
                            task.holds_key_slot = true;
                        }
                    }
                }
                TaskState::Queued => {
                    if let Some(deadline) = task.start_deadline {
                        s.deadlines.insert((deadline, id));
                    }
                    queued.push(id);
                }
                TaskState::Sleeping => {
                    s.timers.insert((task.wake_at.unwrap_or(now), id));
                    if let Some(q) = s.queues.get_mut(&task.queue) {
                        q.sleeping += 1;
                        // Asleep mid-run: it keeps its key, as it did before the restart.
                        if task.has_run()
                            && let Some(key) = &task.concurrency_key
                        {
                            *q.key_active.entry(key.clone()).or_insert(0) += 1;
                            task.holds_key_slot = true;
                        }
                    }
                }
                TaskState::Waiting => {
                    waiting.push(id);
                    if let Some(at) = task.limits.as_ref().and_then(|l| l.total_deadline) {
                        s.timers.insert((at, id));
                    }
                    if let Some(q) = s.queues.get_mut(&task.queue)
                        && let Some(key) = &task.concurrency_key
                    {
                        *q.key_active.entry(key.clone()).or_insert(0) += 1;
                        task.holds_key_slot = true;
                    }
                }
                _ => {
                    s.finished.push_back((task.finished_at.unwrap_or(now), id));
                    if !task.has_unfinished_children() {
                        task.compact();
                    }
                }
            }
            s.tasks.insert(id, Box::new(task));
        }
        // Finished tasks were inserted in submit order; retention needs finish order.
        s.finished.make_contiguous().sort_by_key(|(at, _)| *at);
        for id in queued {
            s.admit(id, now);
        }
        // Defensive: a wait whose join was decided goes on.
        for id in waiting {
            s.wake_if_joined(id, now);
        }
        // Waiting multi-block tasks come last: starting one submits its first blocks.
        for id in queued_graphs {
            if s.graphs
                .get(&id)
                .and_then(|g| g.start_deadline)
                .is_some_and(|d| d <= now)
            {
                s.expire_graph(id, now);
            } else {
                s.admit_graph(id, now);
            }
        }
        Ok(s)
    }

    /// Number of the latest submit. Submits are numbered in order.
    pub fn last_submit_seq(&self) -> u64 {
        self.next_seq
    }

    /// A task, a multi-block task or a block execution, with its retry policy in effect and,
    /// while it waits for a retry, when the next attempt starts.
    pub fn get(&self, id: TaskId) -> Option<TaskView> {
        self.tasks
            .get(&id)
            .map(|t| self.task_details(t))
            .or_else(|| self.graphs.get(&id).map(|g| self.graph_details(g)))
    }

    fn config_of(&self, queue: &str) -> &QueueConfig {
        self.queues
            .get(queue)
            .map_or(&self.default_config, |q| &q.config)
    }

    fn task_details(&self, t: &Task) -> TaskView {
        let mut v = t.view();
        let config = self.config_of(&t.queue);
        v.retry = Some(resolve_retry(
            t.retry.as_deref(),
            config.retry_backoff_ms,
            t.max_attempts,
        ));
        v.next_retry_at_ms = t.retry_at.map(|at| self.clock.ms_of(at));
        v
    }

    fn graph_details(&self, g: &GraphTask) -> TaskView {
        let mut v = g.view();
        let config = self.config_of(&g.queue);
        v.retry = Some(resolve_retry(
            g.retry.as_ref(),
            config.retry_backoff_ms,
            g.max_attempts.unwrap_or(config.max_attempts),
        ));
        v
    }

    /// Number of multi-block tasks held in memory, including finished ones within retention.
    pub fn graph_count(&self) -> usize {
        self.graphs.len()
    }

    pub fn queue_stats(&self) -> Vec<QueueStats> {
        // Multi-block tasks wait at the task level, before any of their blocks is queued.
        let mut waiting = HashMap::<&str, usize>::new();
        for ((queue, _), gate) in &self.graph_keys {
            *waiting.entry(queue).or_default() += gate.waiting.len();
        }
        let mut stats: Vec<_> = self
            .queues
            .iter()
            .map(|(name, q)| QueueStats {
                name: name.clone(),
                max_running: q.config.max_running,
                running: q.running,
                ready: q.ready.len(),
                key_blocked: q.key_blocked_count + waiting.get(name.as_str()).unwrap_or(&0),
                retry_wait: q.retry_wait,
                sleeping: q.sleeping,
                paged: q.paged_total(),
                paused: q.config.paused,
                reject_submits: q.config.reject_submits,
            })
            .collect();
        stats.sort_by(|a, b| a.name.cmp(&b.name));
        stats
    }

    /// Number of tasks held in memory, including finished ones within retention.
    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    #[cfg(test)]
    pub(crate) fn spare_slots(&self) -> usize {
        self.tasks.capacity() + self.finished.capacity()
    }

    /// Takes the events recorded since the last call.
    pub fn drain_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }
}

/// Where a new task goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Memory,
    /// Only to the store: paged in once the tasks ahead of it start.
    Store,
}

/// After a page-in found fewer tasks than asked for, the next waits this long, unless
/// something changes which tasks may be paged in.
const PAGE_IDLE: Duration = Duration::from_millis(250);
/// After a failed page-in, the next waits this long.
const PAGE_RETRY: Duration = Duration::from_secs(1);

/// Fields of a new execution.
struct NewTask {
    queue: String,
    payload: Value,
    concurrency_key: Option<String>,
    idempotency_key: Option<String>,
    idempotency_ttl_ms: Option<u64>,
    priority: u8,
    max_attempts: Option<u32>,
    start_deadline: Option<Instant>,
    /// Starts the execution `Sleeping`, for this long.
    delay_ms: Option<u64>,
    timeout_ms: Option<u64>,
    max_duration_ms: Option<u64>,
    /// Retry settings beside the queue's; `max_attempts` is resolved separately.
    retry: Option<RetryPolicy>,
    trace_context: Option<String>,
    parent: Option<(TaskId, usize)>,
    block: Option<String>,
    /// Ordering position; `None` takes the next one.
    seq: Option<u64>,
    /// For a child task: the execution that spawned it. Its id derives from this link.
    spawned_by: Option<SpawnedBy>,
}

/// Id of a block's execution, derived from its task. A worker can start a block before the
/// change that created it is committed; if the orchestrator crashes in between, the block is
/// created again and must get the same id, because sub-block idempotency keys contain it.
///
/// Task ids are random, so flipping a few low bits stays unique across tasks.
fn block_run_id(task: TaskId, block: usize) -> TaskId {
    Uuid::from_u128(task.as_u128() ^ (block as u128 + 1))
}

/// The capacity to shrink to, or `None` while it is in proportion to `len`. Halving a
/// quarter-full collection leaves room to grow, so a steady load never resizes back and forth.
fn spare_capacity(len: usize, capacity: usize) -> Option<usize> {
    (capacity > 4_096 && len < capacity / 4).then(|| len * 2)
}

fn shrink_map<K: Eq + std::hash::Hash, V>(map: &mut HashMap<K, V>) {
    if let Some(cap) = spare_capacity(map.len(), map.capacity()) {
        map.shrink_to(cap);
    }
}

fn check_sub_block_name(name: &str) -> Result<(), Error> {
    if name.is_empty() || name.len() > 128 {
        return Err(Error::Invalid(
            "sub-block name must be 1-128 characters".into(),
        ));
    }
    validate::text("sub-block name", name)
}

fn validate_name(name: &str) -> Result<(), Error> {
    let ok = !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "queue name must be 1-128 characters of [A-Za-z0-9-_.], got {name:?}"
        )))
    }
}

fn validate_config(config: &QueueConfig) -> Result<(), Error> {
    if config.max_running == 0 || config.max_per_key == 0 || config.lease_ms == 0 {
        return Err(Error::Invalid(
            "max_running, max_per_key and lease_ms must be greater than 0".into(),
        ));
    }
    if config.idempotency_ttl_ms > MAX_IDEMPOTENCY_TTL_MS {
        return Err(Error::Invalid(format!(
            "idempotency_ttl_ms must be at most {MAX_IDEMPOTENCY_TTL_MS} (400 days)"
        )));
    }
    Ok(())
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
