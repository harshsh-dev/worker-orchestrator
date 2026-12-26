use std::time::Duration;

use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::{Row, types::Json};
use wo_core::{
    AuditEntry, Change, DeadLetter, GraphRecord, KeyRecord, PageRequest, PagedCount, QueueConfig,
    ResourceConfig, Stored, TaskId, TaskRecord, TaskState,
};

use crate::{
    AuditQuery, AuditRecord, DeadLetterEntry, DeadLetterQuery, Snapshot, Store, StoreError,
};

/// PostgreSQL store. Batches are written in one transaction with array-based upserts,
/// so a batch of thousands of changes costs a handful of round trips.
#[derive(Clone, Debug)]
pub struct PgStore {
    pool: PgPool,
    /// Epoch at which this store took over the database.
    epoch: i64,
    /// Longest one statement of a write may take; see [`PgStore::write_timeout`].
    write_timeout: Duration,
}

/// Default of [`PgStore::write_timeout`]: far above a normal batch (milliseconds), so it only
/// ends writes that are stuck.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

impl PgStore {
    /// Connects, runs migrations and takes over the database at once, whoever leads: stores
    /// connected earlier can no longer write. Without election; see [`PgStore::standby`].
    ///
    /// Taking over waits for a write in progress. When an orchestrator is killed, PostgreSQL
    /// may still be committing its last batch; loading before that lands would miss tasks
    /// that then exist in the database but not in memory.
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self, StoreError> {
        let pool = Self::open(url, max_connections, "wo").await?;
        let epoch = sqlx::query_scalar(
            "UPDATE wo_owner SET epoch = epoch + 1, since = now() RETURNING epoch",
        )
        .fetch_one(&pool)
        .await?;
        Ok(Self::with_epoch(pool, epoch))
    }

    /// Connects and runs migrations without taking over: the returned standby waits until
    /// it may lead (see [`crate::Standby::lead`]). The leader keeps a lease of `lease` that it
    /// renews; `node` names this orchestrator in `wo_owner.holder`.
    pub async fn standby(
        url: &str,
        max_connections: u32,
        node: &str,
        lease: std::time::Duration,
    ) -> Result<crate::Standby, StoreError> {
        let tag = crate::election::tag(node);
        let pool = Self::open(url, max_connections, &crate::election::app_name(&tag)).await?;
        Ok(crate::Standby::new(url, pool, tag, lease))
    }

    pub(crate) fn with_epoch(pool: PgPool, epoch: i64) -> Self {
        Self {
            pool,
            epoch,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
        }
    }

    /// `app_name` tags the sessions, so a new leader can end those of a hung one.
    async fn open(url: &str, max_connections: u32, app_name: &str) -> Result<PgPool, StoreError> {
        let options: sqlx::postgres::PgConnectOptions = url.parse()?;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect_with(options.application_name(app_name))
            .await?;
        // A newer version may have added migrations; going back to this one must still start.
        let mut migrator = sqlx::migrate!("./migrations");
        migrator.set_ignore_missing(true);
        migrator.run(&pool).await?;
        Ok(pool)
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Longest one statement of a write may take (30 s by default). A write stuck on a lock
    /// or a hung server then fails, and the writer retries it, instead of waiting for ever.
    /// Loading at startup is not limited: it may take long on a large database.
    #[must_use]
    pub fn write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout.max(Duration::from_millis(1));
        self
    }
}

fn i64_of(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn u64_of(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

fn parse_state(s: &str) -> Option<TaskState> {
    Some(match s {
        "queued" => TaskState::Queued,
        "running" => TaskState::Running,
        "retry_wait" => TaskState::RetryWait,
        "sleeping" => TaskState::Sleeping,
        "succeeded" => TaskState::Succeeded,
        "failed" => TaskState::Failed,
        "cancelled" => TaskState::Cancelled,
        "expired" => TaskState::Expired,
        _ => return None,
    })
}

fn record_from_row(row: &PgRow) -> Result<TaskRecord, StoreError> {
    let id: uuid::Uuid = row.try_get("id")?;
    let state: String = row.try_get("state")?;
    let corrupt = |reason: String| StoreError::Corrupt {
        id: id.to_string(),
        reason,
    };
    let priority: i16 = row.try_get("priority")?;
    let attempt: i32 = row.try_get("attempt")?;
    let max_attempts: i32 = row.try_get("max_attempts")?;
    Ok(TaskRecord {
        id,
        queue: row.try_get("queue")?,
        state: parse_state(&state).ok_or_else(|| corrupt(format!("unknown state {state}")))?,
        payload: row.try_get::<Json<serde_json::Value>, _>("payload")?.0,
        concurrency_key: row.try_get("concurrency_key")?,
        idempotency_key: row.try_get("idempotency_key")?,
        idempotency_ttl_ms: row
            .try_get::<Option<i64>, _>("idempotency_ttl_ms")?
            .map(u64_of),
        priority: u8::try_from(priority).map_err(|e| corrupt(e.to_string()))?,
        attempt: u32::try_from(attempt).map_err(|e| corrupt(e.to_string()))?,
        max_attempts: u32::try_from(max_attempts).map_err(|e| corrupt(e.to_string()))?,
        seq: u64_of(row.try_get("seq")?),
        created_at_ms: u64_of(row.try_get("created_at_ms")?),
        start_deadline_ms: row
            .try_get::<Option<i64>, _>("start_deadline_ms")?
            .map(u64_of),
        retry_at_ms: row.try_get::<Option<i64>, _>("retry_at_ms")?.map(u64_of),
        lease_token: row.try_get::<Option<i64>, _>("lease_token")?.map(u64_of),
        lease_expires_ms: row
            .try_get::<Option<i64>, _>("lease_expires_ms")?
            .map(u64_of),
        cancel_requested: row.try_get("cancel_requested")?,
        result: row
            .try_get::<Option<Json<serde_json::Value>>, _>("result")?
            .map(|j| j.0),
        error: row.try_get("error")?,
        trace_context: row.try_get("trace_context")?,
        finished_at_ms: row.try_get::<Option<i64>, _>("finished_at_ms")?.map(u64_of),
        parent_id: row.try_get("parent_id")?,
        block: row.try_get("block")?,
        checkpoints: row
            .try_get::<Json<Vec<wo_core::Checkpoint>>, _>("checkpoints")?
            .0,
        timeouts: row
            .try_get::<Option<Json<wo_core::Timeouts>>, _>("timeouts")?
            .map(|j| j.0),
        wake_at_ms: row.try_get::<Option<i64>, _>("wake_at_ms")?.map(u64_of),
        retry: row
            .try_get::<Option<Json<wo_core::RetryPolicy>>, _>("retry")?
            .map(|j| j.0),
    })
}

/// Column-oriented batch for an UNNEST upsert.
#[derive(Default)]
struct Columns {
    id: Vec<uuid::Uuid>,
    queue: Vec<String>,
    state: Vec<String>,
    payload: Vec<String>,
    concurrency_key: Vec<Option<String>>,
    idempotency_key: Vec<Option<String>>,
    priority: Vec<i16>,
    attempt: Vec<i32>,
    max_attempts: Vec<i32>,
    seq: Vec<i64>,
    created_at_ms: Vec<i64>,
    start_deadline_ms: Vec<Option<i64>>,
    retry_at_ms: Vec<Option<i64>>,
    lease_token: Vec<Option<i64>>,
    lease_expires_ms: Vec<Option<i64>>,
    cancel_requested: Vec<bool>,
    result: Vec<Option<String>>,
    error: Vec<Option<String>>,
    trace_context: Vec<Option<String>>,
    finished_at_ms: Vec<Option<i64>>,
    parent_id: Vec<Option<uuid::Uuid>>,
    block: Vec<Option<String>>,
    checkpoints: Vec<String>,
    idempotency_ttl_ms: Vec<Option<i64>>,
    timeouts: Vec<Option<String>>,
    wake_at_ms: Vec<Option<i64>>,
    retry: Vec<Option<String>>,
    /// For new rows only: held in memory.
    resident: Vec<bool>,
}

impl Columns {
    fn push(&mut self, r: &TaskRecord) {
        self.push_with(r, true);
    }

    fn push_with(&mut self, r: &TaskRecord, resident: bool) {
        self.resident.push(resident);
        self.id.push(r.id);
        self.queue.push(r.queue.clone());
        self.state.push(r.state.as_str().to_owned());
        self.payload.push(r.payload.to_string());
        self.concurrency_key.push(r.concurrency_key.clone());
        self.idempotency_key.push(r.idempotency_key.clone());
        self.priority.push(i16::from(r.priority));
        self.attempt
            .push(i32::try_from(r.attempt).unwrap_or(i32::MAX));
        self.max_attempts
            .push(i32::try_from(r.max_attempts).unwrap_or(i32::MAX));
        self.seq.push(i64_of(r.seq));
        self.created_at_ms.push(i64_of(r.created_at_ms));
        self.start_deadline_ms.push(r.start_deadline_ms.map(i64_of));
        self.retry_at_ms.push(r.retry_at_ms.map(i64_of));
        self.lease_token.push(r.lease_token.map(i64_of));
        self.lease_expires_ms.push(r.lease_expires_ms.map(i64_of));
        self.cancel_requested.push(r.cancel_requested);
        self.result.push(r.result.as_ref().map(ToString::to_string));
        self.error.push(r.error.clone());
        self.trace_context.push(r.trace_context.clone());
        self.finished_at_ms.push(r.finished_at_ms.map(i64_of));
        self.parent_id.push(r.parent_id);
        self.block.push(r.block.clone());
        self.checkpoints
            .push(serde_json::to_string(&r.checkpoints).unwrap_or_else(|_| "[]".into()));
        self.idempotency_ttl_ms
            .push(r.idempotency_ttl_ms.map(i64_of));
        self.timeouts.push(
            r.timeouts
                .as_ref()
                .and_then(|t| serde_json::to_string(t).ok()),
        );
        self.wake_at_ms.push(r.wake_at_ms.map(i64_of));
        self.retry
            .push(r.retry.as_ref().and_then(|p| serde_json::to_string(p).ok()));
    }
}

const UPSERT_TASKS: &str = r"
INSERT INTO wo_tasks (
    id, queue, state, payload, concurrency_key, idempotency_key, priority, attempt, max_attempts,
    seq, created_at_ms, start_deadline_ms, retry_at_ms, lease_token, lease_expires_ms,
    cancel_requested, result, error, trace_context, finished_at_ms, parent_id, block, checkpoints,
    idempotency_ttl_ms, timeouts, wake_at_ms, resident, retry, updated_at)
SELECT id, queue, state, payload::jsonb, concurrency_key, idempotency_key, priority, attempt,
    max_attempts, seq, created_at_ms, start_deadline_ms, retry_at_ms, lease_token, lease_expires_ms,
    cancel_requested, result::jsonb, error, trace_context, finished_at_ms, parent_id, block,
    checkpoints::jsonb, idempotency_ttl_ms, timeouts::jsonb, wake_at_ms, resident, retry::jsonb,
    now()
FROM UNNEST(
    $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::smallint[],
    $8::int[], $9::int[], $10::bigint[], $11::bigint[], $12::bigint[], $13::bigint[],
    $14::bigint[], $15::bigint[], $16::bool[], $17::text[], $18::text[], $19::text[], $20::bigint[],
    $21::uuid[], $22::text[], $23::text[], $24::bigint[], $25::text[],
    $26::bigint[], $27::bool[], $28::text[]
) AS u(id, queue, state, payload, concurrency_key, idempotency_key, priority, attempt,
    max_attempts, seq, created_at_ms, start_deadline_ms, retry_at_ms, lease_token,
    lease_expires_ms, cancel_requested, result, error, trace_context, finished_at_ms,
    parent_id, block, checkpoints, idempotency_ttl_ms, timeouts, wake_at_ms, resident, retry)
ON CONFLICT (id) DO UPDATE SET
    state = EXCLUDED.state,
    attempt = EXCLUDED.attempt,
    start_deadline_ms = EXCLUDED.start_deadline_ms,
    retry_at_ms = EXCLUDED.retry_at_ms,
    lease_token = EXCLUDED.lease_token,
    lease_expires_ms = EXCLUDED.lease_expires_ms,
    cancel_requested = EXCLUDED.cancel_requested,
    result = EXCLUDED.result,
    error = EXCLUDED.error,
    finished_at_ms = EXCLUDED.finished_at_ms,
    checkpoints = EXCLUDED.checkpoints,
    timeouts = EXCLUDED.timeouts,
    wake_at_ms = EXCLUDED.wake_at_ms,
    updated_at = now()
";

const UPSERT_GRAPHS: &str = r"
INSERT INTO wo_task_graphs (id, queue, state, idempotency_key, created_at_ms, finished_at_ms,
    record, priority, seq, concurrency_key, resident, updated_at)
SELECT id, queue, state, idempotency_key, created_at_ms, finished_at_ms, record::jsonb,
    priority, seq, concurrency_key, resident, now()
FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::bigint[], $7::text[],
    $8::smallint[], $9::bigint[], $10::text[], $11::bool[])
    AS u(id, queue, state, idempotency_key, created_at_ms, finished_at_ms, record, priority, seq,
        concurrency_key, resident)
ON CONFLICT (id) DO UPDATE SET
    state = EXCLUDED.state,
    finished_at_ms = EXCLUDED.finished_at_ms,
    record = EXCLUDED.record,
    updated_at = now()
";

const UPSERT_KEYS: &str = r"
INSERT INTO wo_idempotency (queue, idempotency_key, graph, task_id, state, attempt, max_attempts,
    priority, created_at_ms, finished_at_ms, expires_at_ms)
SELECT * FROM UNNEST($1::text[], $2::text[], $3::bool[], $4::uuid[], $5::text[], $6::int[],
    $7::int[], $8::smallint[], $9::bigint[], $10::bigint[], $11::bigint[])
ON CONFLICT (queue, idempotency_key, graph) DO UPDATE SET
    task_id = EXCLUDED.task_id,
    state = EXCLUDED.state,
    attempt = EXCLUDED.attempt,
    max_attempts = EXCLUDED.max_attempts,
    priority = EXCLUDED.priority,
    created_at_ms = EXCLUDED.created_at_ms,
    finished_at_ms = EXCLUDED.finished_at_ms,
    expires_at_ms = EXCLUDED.expires_at_ms
";

/// Column-oriented batch of archived idempotency keys.
#[derive(Default)]
struct KeyColumns {
    queue: Vec<String>,
    key: Vec<String>,
    graph: Vec<bool>,
    task_id: Vec<uuid::Uuid>,
    state: Vec<String>,
    attempt: Vec<i32>,
    max_attempts: Vec<i32>,
    priority: Vec<i16>,
    created_at_ms: Vec<i64>,
    finished_at_ms: Vec<i64>,
    expires_at_ms: Vec<i64>,
}

impl KeyColumns {
    fn push(&mut self, r: &KeyRecord) {
        self.queue.push(r.queue.clone());
        self.key.push(r.key.clone());
        self.graph.push(r.graph);
        self.task_id.push(r.task_id);
        self.state.push(r.state.as_str().to_owned());
        self.attempt
            .push(i32::try_from(r.attempt).unwrap_or(i32::MAX));
        self.max_attempts
            .push(i32::try_from(r.max_attempts).unwrap_or(i32::MAX));
        self.priority.push(i16::from(r.priority));
        self.created_at_ms.push(i64_of(r.created_at_ms));
        self.finished_at_ms.push(i64_of(r.finished_at_ms));
        self.expires_at_ms.push(i64_of(r.expires_at_ms));
    }
}

fn key_from_row(row: &PgRow) -> Result<KeyRecord, StoreError> {
    let task_id: uuid::Uuid = row.try_get("task_id")?;
    let corrupt = |reason: String| StoreError::Corrupt {
        id: task_id.to_string(),
        reason,
    };
    let state: String = row.try_get("state")?;
    let attempt: i32 = row.try_get("attempt")?;
    let max_attempts: i32 = row.try_get("max_attempts")?;
    let priority: i16 = row.try_get("priority")?;
    Ok(KeyRecord {
        queue: row.try_get("queue")?,
        key: row.try_get("idempotency_key")?,
        graph: row.try_get("graph")?,
        task_id,
        state: parse_state(&state).ok_or_else(|| corrupt(format!("unknown state {state}")))?,
        attempt: u32::try_from(attempt).map_err(|e| corrupt(e.to_string()))?,
        max_attempts: u32::try_from(max_attempts).map_err(|e| corrupt(e.to_string()))?,
        priority: u8::try_from(priority).map_err(|e| corrupt(e.to_string()))?,
        created_at_ms: u64_of(row.try_get("created_at_ms")?),
        finished_at_ms: u64_of(row.try_get("finished_at_ms")?),
        expires_at_ms: u64_of(row.try_get("expires_at_ms")?),
    })
}

/// Column-oriented batch of graph snapshots.
#[derive(Default)]
struct GraphColumns {
    id: Vec<uuid::Uuid>,
    queue: Vec<String>,
    state: Vec<String>,
    idempotency_key: Vec<Option<String>>,
    created_at_ms: Vec<i64>,
    finished_at_ms: Vec<Option<i64>>,
    record: Vec<String>,
    priority: Vec<i16>,
    seq: Vec<i64>,
    concurrency_key: Vec<Option<String>>,
    resident: Vec<bool>,
}

impl GraphColumns {
    fn push(&mut self, r: &GraphRecord) -> Result<(), StoreError> {
        self.push_with(r, true)
    }

    fn push_with(&mut self, r: &GraphRecord, resident: bool) -> Result<(), StoreError> {
        let record = serde_json::to_string(r).map_err(|e| StoreError::Corrupt {
            id: r.id.to_string(),
            reason: e.to_string(),
        })?;
        self.id.push(r.id);
        self.queue.push(r.queue.clone());
        self.state.push(r.state.as_str().to_owned());
        self.idempotency_key.push(r.idempotency_key.clone());
        self.created_at_ms.push(i64_of(r.created_at_ms));
        self.finished_at_ms.push(r.finished_at_ms.map(i64_of));
        self.record.push(record);
        self.priority.push(i16::from(r.priority));
        self.seq.push(i64_of(r.seq));
        self.concurrency_key.push(r.concurrency_key.clone());
        self.resident.push(resident);
        Ok(())
    }
}

/// Waiting tasks that have not started: those that paging moves between memory and store.
const WAITING_TASK: &str = "state = 'queued' AND parent_id IS NULL AND attempt = 0";

/// Marks the next waiting tasks of a queue as in memory and returns them. A task with a
/// concurrency key comes only while fewer than `max_per_key` earlier tasks of its key wait.
const PAGE_IN_TASKS: &str = r"
UPDATE wo_tasks w SET resident = true
FROM (
    SELECT t.id FROM wo_tasks t
    WHERE t.queue = $1 AND t.state = 'queued' AND NOT t.resident AND t.parent_id IS NULL
        AND t.attempt = 0
        AND (t.concurrency_key IS NULL OR (
            SELECT count(*) FROM (
                SELECT 1 FROM wo_tasks e
                WHERE e.queue = t.queue AND e.concurrency_key = t.concurrency_key
                    AND e.state = 'queued' AND e.parent_id IS NULL AND e.attempt = 0
                    AND e.seq < t.seq
                LIMIT $3) earlier) < $3)
    ORDER BY t.priority DESC, t.seq
    LIMIT $2
) picked
WHERE w.id = picked.id AND NOT w.resident
RETURNING w.*
";

const PAGE_IN_GRAPHS: &str = r"
UPDATE wo_task_graphs w SET resident = true
FROM (
    SELECT t.id FROM wo_task_graphs t
    WHERE t.queue = $1 AND t.state = 'queued' AND NOT t.resident
        AND (t.concurrency_key IS NULL OR (
            SELECT count(*) FROM (
                SELECT 1 FROM wo_task_graphs e
                WHERE e.queue = t.queue AND e.concurrency_key = t.concurrency_key
                    AND e.state = 'queued' AND e.seq < t.seq
                LIMIT $3) earlier) < $3)
    ORDER BY t.priority DESC, t.seq
    LIMIT $2
) picked
WHERE w.id = picked.id AND NOT w.resident
RETURNING w.record
";

const INSERT_DEAD_LETTER: &str = r"
INSERT INTO wo_dead_letters (id, queue, graph, error, attempts, created_at_ms, failed_at_ms, request)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (id) DO NOTHING
";

const SELECT_DEAD_LETTERS: &str = r"
SELECT d.*, r.replay_of FROM wo_dead_letters d LEFT JOIN wo_replays r ON r.task_id = d.id
";

fn dead_letter_of(row: &PgRow) -> Result<DeadLetterEntry, StoreError> {
    Ok(DeadLetterEntry {
        letter: DeadLetter {
            id: row.try_get("id")?,
            queue: row.try_get("queue")?,
            graph: row.try_get("graph")?,
            error: row.try_get("error")?,
            attempts: u32::try_from(row.try_get::<i32, _>("attempts")?).unwrap_or(0),
            created_at_ms: u64_of(row.try_get("created_at_ms")?),
            failed_at_ms: u64_of(row.try_get("failed_at_ms")?),
            request: row.try_get::<Json<wo_core::SubmitRequest>, _>("request")?.0,
        },
        replays: row.try_get("replays")?,
        replay_of: row.try_get("replay_of")?,
    })
}

impl PgStore {
    /// A transaction that fails with `NotOwner` if another orchestrator has taken over.
    async fn fenced(&self) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, StoreError> {
        let mut tx = self.pool.begin().await?;
        let (epoch, _): (i64, String) = sqlx::query_as(
            "SELECT epoch, set_config('idle_in_transaction_session_timeout', '10s', true)
             FROM wo_owner FOR SHARE",
        )
        .fetch_one(&mut *tx)
        .await?;
        if epoch != self.epoch {
            return Err(StoreError::NotOwner);
        }
        Ok(tx)
    }
}

fn graph_of(row: &PgRow) -> Result<GraphRecord, StoreError> {
    Ok(row.try_get::<Json<GraphRecord>, _>("record")?.0)
}

fn priority_of(v: i16) -> u8 {
    u8::try_from(v).unwrap_or(0)
}

impl Store for PgStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        let resources = sqlx::query("SELECT name, config FROM wo_resources")
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("name")?,
                    row.try_get::<Json<ResourceConfig>, _>("config")?.0,
                ))
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        let queues = sqlx::query("SELECT name, config FROM wo_queues")
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("name")?,
                    row.try_get::<Json<QueueConfig>, _>("config")?.0,
                ))
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        let rows = sqlx::query("SELECT * FROM wo_tasks ORDER BY seq")
            .fetch_all(&self.pool)
            .await?;
        let tasks = rows
            .iter()
            .map(record_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let graphs = sqlx::query("SELECT record FROM wo_task_graphs ORDER BY created_at_ms")
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(|row| Ok(row.try_get::<Json<GraphRecord>, _>("record")?.0))
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        Ok(Snapshot {
            queues,
            resources,
            tasks,
            graphs,
            ..Snapshot::default()
        })
    }

    async fn apply(&self, changes: &[Change]) -> Result<(), StoreError> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut deletes = Vec::new();
        let mut graph_deletes = Vec::new();
        let mut cols = Columns::default();
        let mut graphs = GraphColumns::default();
        let mut keys = KeyColumns::default();
        let mut dead = Vec::new();
        let mut audit = Vec::new();
        let mut tx = self.pool.begin().await?;
        // The row lock is held until the transaction ends, so a takeover waits for it. If
        // this host vanishes mid-way, the idle timeout ends the transaction and frees the
        // lock; a statement that hangs (a lock wait, a stuck server) fails after the write
        // timeout, and the writer retries the batch.
        let statement_timeout = format!("{}ms", self.write_timeout.as_millis());
        let (epoch, _, _): (i64, String, String) = sqlx::query_as(
            "SELECT epoch, set_config('idle_in_transaction_session_timeout', '10s', true),
                    set_config('statement_timeout', $1, true)
             FROM wo_owner FOR SHARE",
        )
        .bind(&statement_timeout)
        .fetch_one(&mut *tx)
        .await?;
        if epoch != self.epoch {
            return Err(StoreError::NotOwner);
        }
        for c in changes {
            match c {
                Change::UpsertQueue { name, config } => {
                    sqlx::query(
                        "INSERT INTO wo_queues (name, config) VALUES ($1, $2)
                         ON CONFLICT (name) DO UPDATE SET config = EXCLUDED.config, updated_at = now()",
                    )
                    .bind(name)
                    .bind(Json(config))
                    .execute(&mut *tx)
                    .await?;
                }
                Change::UpsertResource { name, config } => {
                    sqlx::query(
                        "INSERT INTO wo_resources (name, config) VALUES ($1, $2)
                         ON CONFLICT (name) DO UPDATE SET config = EXCLUDED.config, updated_at = now()",
                    )
                    .bind(name)
                    .bind(Json(config))
                    .execute(&mut *tx)
                    .await?;
                }
                Change::DeleteTask(id) => deletes.push(*id),
                Change::UpsertTask(r) => cols.push(r),
                Change::DeleteGraph(id) => graph_deletes.push(*id),
                Change::UpsertGraph(r) => graphs.push(r)?,
                Change::ArchiveKey(r) => keys.push(r),
                Change::PageOutTask(r) => cols.push_with(r, false),
                Change::PageOutGraph(r) => graphs.push_with(r, false)?,
                Change::DeadLetter(d) => dead.push(d),
                Change::Audit(a) => audit.push(a),
            }
        }
        if !graph_deletes.is_empty() {
            sqlx::query("DELETE FROM wo_task_graphs WHERE id = ANY($1)")
                .bind(&graph_deletes)
                .execute(&mut *tx)
                .await?;
        }
        if !graphs.id.is_empty() {
            sqlx::query(UPSERT_GRAPHS)
                .bind(&graphs.id)
                .bind(&graphs.queue)
                .bind(&graphs.state)
                .bind(&graphs.idempotency_key)
                .bind(&graphs.created_at_ms)
                .bind(&graphs.finished_at_ms)
                .bind(&graphs.record)
                .bind(&graphs.priority)
                .bind(&graphs.seq)
                .bind(&graphs.concurrency_key)
                .bind(&graphs.resident)
                .execute(&mut *tx)
                .await?;
        }
        if !deletes.is_empty() {
            sqlx::query("DELETE FROM wo_tasks WHERE id = ANY($1)")
                .bind(&deletes)
                .execute(&mut *tx)
                .await?;
        }
        if !cols.id.is_empty() {
            sqlx::query(UPSERT_TASKS)
                .bind(&cols.id)
                .bind(&cols.queue)
                .bind(&cols.state)
                .bind(&cols.payload)
                .bind(&cols.concurrency_key)
                .bind(&cols.idempotency_key)
                .bind(&cols.priority)
                .bind(&cols.attempt)
                .bind(&cols.max_attempts)
                .bind(&cols.seq)
                .bind(&cols.created_at_ms)
                .bind(&cols.start_deadline_ms)
                .bind(&cols.retry_at_ms)
                .bind(&cols.lease_token)
                .bind(&cols.lease_expires_ms)
                .bind(&cols.cancel_requested)
                .bind(&cols.result)
                .bind(&cols.error)
                .bind(&cols.trace_context)
                .bind(&cols.finished_at_ms)
                .bind(&cols.parent_id)
                .bind(&cols.block)
                .bind(&cols.checkpoints)
                .bind(&cols.idempotency_ttl_ms)
                .bind(&cols.timeouts)
                .bind(&cols.wake_at_ms)
                .bind(&cols.resident)
                .bind(&cols.retry)
                .execute(&mut *tx)
                .await?;
        }
        for a in audit {
            sqlx::query(
                "INSERT INTO wo_audit
                    (entry_id, at_ms, actor, action, queue, reason, paused, reject_submits)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (entry_id) DO NOTHING",
            )
            // An entry without an id (from an older version) cannot be told apart; keep it.
            .bind((!a.entry_id.is_nil()).then_some(a.entry_id))
            .bind(i64_of(a.at_ms))
            .bind(&a.actor)
            .bind(a.action.as_str())
            .bind(&a.queue)
            .bind(&a.reason)
            .bind(a.paused)
            .bind(a.reject_submits)
            .execute(&mut *tx)
            .await?;
        }
        for d in dead {
            sqlx::query(INSERT_DEAD_LETTER)
                .bind(d.id)
                .bind(&d.queue)
                .bind(d.graph)
                .bind(&d.error)
                .bind(i32::try_from(d.attempts).unwrap_or(i32::MAX))
                .bind(i64_of(d.created_at_ms))
                .bind(i64_of(d.failed_at_ms))
                .bind(Json(&d.request))
                .execute(&mut *tx)
                .await?;
        }
        if !keys.queue.is_empty() {
            sqlx::query(UPSERT_KEYS)
                .bind(&keys.queue)
                .bind(&keys.key)
                .bind(&keys.graph)
                .bind(&keys.task_id)
                .bind(&keys.state)
                .bind(&keys.attempt)
                .bind(&keys.max_attempts)
                .bind(&keys.priority)
                .bind(&keys.created_at_ms)
                .bind(&keys.finished_at_ms)
                .bind(&keys.expires_at_ms)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn load_paged(&self) -> Result<Snapshot, StoreError> {
        let mut tx = self.fenced().await?;
        // What was in memory before is waiting again, to be loaded in line.
        sqlx::query(&format!(
            "UPDATE wo_tasks SET resident = false
             WHERE {WAITING_TASK} AND resident AND checkpoints = '[]'::jsonb"
        ))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE wo_task_graphs SET resident = false WHERE state = 'queued' AND resident",
        )
        .execute(&mut *tx)
        .await?;
        let resources = sqlx::query("SELECT name, config FROM wo_resources")
            .fetch_all(&mut *tx)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("name")?,
                    row.try_get::<Json<ResourceConfig>, _>("config")?.0,
                ))
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        let queues = sqlx::query("SELECT name, config FROM wo_queues")
            .fetch_all(&mut *tx)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<String, _>("name")?,
                    row.try_get::<Json<QueueConfig>, _>("config")?.0,
                ))
            })
            .collect::<Result<Vec<_>, sqlx::Error>>()?;
        let tasks = sqlx::query(&format!(
            "SELECT * FROM wo_tasks WHERE resident OR NOT ({WAITING_TASK}) ORDER BY seq"
        ))
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(record_from_row)
        .collect::<Result<Vec<_>, _>>()?;
        let graphs = sqlx::query(
            "SELECT record FROM wo_task_graphs WHERE resident OR state <> 'queued'
             ORDER BY created_at_ms",
        )
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(graph_of)
        .collect::<Result<Vec<_>, _>>()?;
        let counts = sqlx::query(&format!(
            "SELECT queue, priority, count(*) AS n, max(seq) AS max_seq FROM wo_tasks
             WHERE {WAITING_TASK} AND NOT resident GROUP BY queue, priority
             UNION ALL
             SELECT queue, priority, count(*), max(seq) FROM wo_task_graphs
             WHERE state = 'queued' AND NOT resident GROUP BY queue, priority"
        ))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let mut paged = Vec::new();
        let mut max_seq = 0;
        for row in &counts {
            max_seq = max_seq.max(u64_of(row.try_get::<i64, _>("max_seq")?));
            paged.push(PagedCount {
                queue: row.try_get("queue")?,
                priority: priority_of(row.try_get("priority")?),
                count: u64_of(row.try_get::<i64, _>("n")?),
            });
        }
        Ok(Snapshot {
            queues,
            resources,
            tasks,
            graphs,
            paged,
            max_seq,
        })
    }

    async fn page_in(&self, request: PageRequest) -> Result<Vec<Stored>, StoreError> {
        let limit = i64::try_from(request.limit).unwrap_or(i64::MAX);
        let per_key = i64::from(request.max_per_key.max(1));
        let mut tx = self.fenced().await?;
        let tasks = sqlx::query(PAGE_IN_TASKS)
            .bind(&request.queue)
            .bind(limit)
            .bind(per_key)
            .fetch_all(&mut *tx)
            .await?;
        let graphs = sqlx::query(PAGE_IN_GRAPHS)
            .bind(&request.queue)
            .bind(limit)
            .bind(per_key)
            .fetch_all(&mut *tx)
            .await?;
        tx.commit().await?;
        let mut out = Vec::with_capacity(tasks.len() + graphs.len());
        for row in &tasks {
            out.push(Stored::Task(Box::new(record_from_row(row)?)));
        }
        for row in &graphs {
            out.push(Stored::Graph(Box::new(graph_of(row)?)));
        }
        Ok(out)
    }

    async fn claim(&self, id: TaskId) -> Result<Option<Stored>, StoreError> {
        let mut tx = self.fenced().await?;
        let task = sqlx::query(&format!(
            "UPDATE wo_tasks SET resident = true
             WHERE id = $1 AND {WAITING_TASK} AND NOT resident RETURNING *"
        ))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let found = match task {
            Some(row) => Some(Stored::Task(Box::new(record_from_row(&row)?))),
            None => sqlx::query(
                "UPDATE wo_task_graphs SET resident = true
                 WHERE id = $1 AND state = 'queued' AND NOT resident RETURNING record",
            )
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| graph_of(&row).map(|g| Stored::Graph(Box::new(g))))
            .transpose()?,
        };
        tx.commit().await?;
        Ok(found)
    }

    async fn fetch(&self, id: TaskId) -> Result<Option<Stored>, StoreError> {
        if let Some(row) = sqlx::query("SELECT * FROM wo_tasks WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
        {
            return Ok(Some(Stored::Task(Box::new(record_from_row(&row)?))));
        }
        sqlx::query("SELECT record FROM wo_task_graphs WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
            .map(|row| graph_of(&row).map(|g| Stored::Graph(Box::new(g))))
            .transpose()
    }

    async fn find_live(
        &self,
        keys: Vec<(String, String, bool)>,
    ) -> Result<Vec<Stored>, StoreError> {
        let (graph_keys, task_keys): (Vec<_>, Vec<_>) = keys.into_iter().partition(|k| k.2);
        let mut out = Vec::new();
        if !task_keys.is_empty() {
            let (queues, keys): (Vec<String>, Vec<String>) =
                task_keys.into_iter().map(|(q, k, _)| (q, k)).unzip();
            for row in sqlx::query(
                "SELECT t.* FROM wo_tasks t
                 JOIN UNNEST($1::text[], $2::text[]) AS k(queue, key)
                   ON t.queue = k.queue AND t.idempotency_key = k.key
                 WHERE t.parent_id IS NULL",
            )
            .bind(&queues)
            .bind(&keys)
            .fetch_all(&self.pool)
            .await?
            {
                out.push(Stored::Task(Box::new(record_from_row(&row)?)));
            }
        }
        if !graph_keys.is_empty() {
            let (queues, keys): (Vec<String>, Vec<String>) =
                graph_keys.into_iter().map(|(q, k, _)| (q, k)).unzip();
            for row in sqlx::query(
                "SELECT g.record FROM wo_task_graphs g
                 JOIN UNNEST($1::text[], $2::text[]) AS k(queue, key)
                   ON g.queue = k.queue AND g.idempotency_key = k.key",
            )
            .bind(&queues)
            .bind(&keys)
            .fetch_all(&self.pool)
            .await?
            {
                out.push(Stored::Graph(Box::new(graph_of(&row)?)));
            }
        }
        Ok(out)
    }

    async fn unpage(
        &self,
        queue: String,
        keep: Vec<TaskId>,
        up_to_seq: u64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.fenced().await?;
        let tasks = sqlx::query(&format!(
            "UPDATE wo_tasks SET resident = false
             WHERE queue = $1 AND {WAITING_TASK} AND resident AND checkpoints = '[]'::jsonb
                 AND seq <= $3 AND NOT (id = ANY($2))"
        ))
        .bind(&queue)
        .bind(&keep)
        .bind(i64_of(up_to_seq))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let graphs = sqlx::query(
            "UPDATE wo_task_graphs SET resident = false
             WHERE queue = $1 AND state = 'queued' AND resident AND seq <= $3
                 AND NOT (id = ANY($2))",
        )
        .bind(&queue)
        .bind(&keep)
        .bind(i64_of(up_to_seq))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(tasks + graphs)
    }

    async fn audit_log(&self, q: AuditQuery) -> Result<Vec<AuditRecord>, StoreError> {
        let rows = sqlx::query(
            "SELECT * FROM wo_audit
             WHERE ($1::text IS NULL OR queue = $1) AND ($2::bigint IS NULL OR id < $2)
             ORDER BY id DESC LIMIT $3",
        )
        .bind(&q.queue)
        .bind(q.before.map(i64_of))
        .bind(i64::try_from(q.limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let action: String = row.try_get("action")?;
                let id: i64 = row.try_get("id")?;
                Ok(AuditRecord {
                    id: u64_of(id),
                    entry: AuditEntry {
                        entry_id: row
                            .try_get::<Option<uuid::Uuid>, _>("entry_id")?
                            .unwrap_or_default(),
                        at_ms: u64_of(row.try_get("at_ms")?),
                        actor: row.try_get("actor")?,
                        action: serde_json::from_value(serde_json::Value::String(action.clone()))
                            .map_err(|_| StoreError::Corrupt {
                            id: id.to_string(),
                            reason: format!("unknown audit action {action:?}"),
                        })?,
                        queue: row.try_get("queue")?,
                        reason: row.try_get("reason")?,
                        paused: row.try_get("paused")?,
                        reject_submits: row.try_get("reject_submits")?,
                    },
                })
            })
            .collect()
    }

    async fn dead_letters(&self, q: DeadLetterQuery) -> Result<Vec<DeadLetterEntry>, StoreError> {
        let (after_ms, after_id) = q
            .after
            .map_or((None, None), |(ms, id)| (Some(i64_of(ms)), Some(id)));
        sqlx::query(&format!(
            "{SELECT_DEAD_LETTERS}
             WHERE d.queue = $1
               AND ($2::bigint IS NULL OR d.failed_at_ms >= $2)
               AND ($3::bigint IS NULL OR d.failed_at_ms < $3)
               AND ($4::text IS NULL OR strpos(lower(coalesce(d.error, '')), lower($4)) > 0)
               AND ($5::bool IS NULL OR (cardinality(d.replays) > 0) = $5)
               AND ($6::bigint IS NULL OR (d.failed_at_ms, d.id) > ($6, $7::uuid))
             ORDER BY d.failed_at_ms, d.id
             LIMIT $8"
        ))
        .bind(&q.queue)
        .bind(q.since_ms.map(i64_of))
        .bind(q.until_ms.map(i64_of))
        .bind(&q.error)
        .bind(q.replayed)
        .bind(after_ms)
        .bind(after_id)
        .bind(i64::try_from(q.limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(dead_letter_of)
        .collect()
    }

    async fn dead_letter(&self, id: TaskId) -> Result<Option<DeadLetterEntry>, StoreError> {
        sqlx::query(&format!("{SELECT_DEAD_LETTERS} WHERE d.id = $1"))
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
            .as_ref()
            .map(dead_letter_of)
            .transpose()
    }

    async fn record_replay(
        &self,
        original: TaskId,
        replay: TaskId,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        let mut tx = self.fenced().await?;
        let new: bool = sqlx::query_scalar(
            "WITH ins AS (
                INSERT INTO wo_replays (task_id, replay_of, created_at_ms) VALUES ($2, $1, $3)
                ON CONFLICT (task_id) DO NOTHING RETURNING 1)
             SELECT EXISTS (SELECT 1 FROM ins)",
        )
        .bind(original)
        .bind(replay)
        .bind(i64_of(now_ms))
        .fetch_one(&mut *tx)
        .await?;
        if new {
            sqlx::query(
                "UPDATE wo_dead_letters SET replays = array_append(replays, $2) WHERE id = $1",
            )
            .bind(original)
            .bind(replay)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn replay_of(&self, id: TaskId) -> Result<Option<TaskId>, StoreError> {
        Ok(
            sqlx::query_scalar("SELECT replay_of FROM wo_replays WHERE task_id = $1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    async fn purge_dead_letters(&self, before_ms: u64, limit: u32) -> Result<u64, StoreError> {
        let letters = sqlx::query(
            "DELETE FROM wo_dead_letters WHERE id IN (
                SELECT id FROM wo_dead_letters WHERE failed_at_ms < $1 LIMIT $2)",
        )
        .bind(i64_of(before_ms))
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await?;
        let lineage = sqlx::query(
            "DELETE FROM wo_replays WHERE task_id IN (
                SELECT task_id FROM wo_replays WHERE created_at_ms < $1 LIMIT $2)",
        )
        .bind(i64_of(before_ms))
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await?;
        Ok(letters.rows_affected() + lineage.rows_affected())
    }

    async fn find_keys(
        &self,
        keys: Vec<(String, String, bool)>,
        now_ms: u64,
    ) -> Result<Vec<KeyRecord>, StoreError> {
        let mut queues = Vec::with_capacity(keys.len());
        let mut names = Vec::with_capacity(keys.len());
        let mut graphs = Vec::with_capacity(keys.len());
        for (queue, key, graph) in keys {
            queues.push(queue);
            names.push(key);
            graphs.push(graph);
        }
        sqlx::query(
            "SELECT w.* FROM wo_idempotency w
             JOIN UNNEST($1::text[], $2::text[], $3::bool[]) AS u(queue, idempotency_key, graph)
               USING (queue, idempotency_key, graph)
             WHERE w.expires_at_ms > $4",
        )
        .bind(&queues)
        .bind(&names)
        .bind(&graphs)
        .bind(i64_of(now_ms))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(key_from_row)
        .collect()
    }

    async fn purge_keys(&self, now_ms: u64, limit: u32) -> Result<u64, StoreError> {
        let done = sqlx::query(
            "DELETE FROM wo_idempotency WHERE ctid = ANY(ARRAY(
                SELECT ctid FROM wo_idempotency WHERE expires_at_ms <= $1 LIMIT $2))",
        )
        .bind(i64_of(now_ms))
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }
}
