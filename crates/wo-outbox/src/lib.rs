//! Transactional enqueue: a task is created if, and only if, the service's own transaction
//! commits.
//!
//! The service writes the task into an outbox table in the same transaction as its own data
//! ([`enqueue`]). The relay ([`Relay`] with [`PgOutbox`], or the `wo-relay` binary) submits
//! what the table holds and deletes it. Each row is sent with the idempotency key
//! `outbox:<table>:<id>` unless it has its own, so a row sent again after a crash creates
//! nothing twice: submits are at least once, executions are not repeated.
//!
//! One relay is active per table (the others wait), and rows are sent in id order, so tasks of
//! one concurrency key are created, and run, in the order the service wrote them.
//!
//! Other sources than PostgreSQL implement [`Source`].

#[cfg(feature = "kafka")]
pub mod kafka;

use std::future::Future;
use std::time::Duration;

use serde_json::Value;
use sqlx::postgres::{PgConnection, PgListener};
use sqlx::{Connection, Row};
use wo_sdk::{Client, ClientError, SubmitRequest};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("orchestrator error: {0}")]
    Orchestrator(#[from] ClientError),
    #[error("invalid outbox table name {0:?}: use lower-case letters, digits and _")]
    TableName(String),
    #[error("cannot encode the task: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("source error: {0}")]
    Source(String),
}

/// One task to submit, as a source hands it to the relay.
#[derive(Debug, Clone)]
pub struct Item {
    /// Identifies the item to the source, when it is acknowledged.
    pub id: String,
    /// The task, or why it cannot be read.
    pub request: Result<SubmitRequest, String>,
}

/// What became of an item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The orchestrator holds the task (created now, or before with the same key).
    Submitted,
    /// The orchestrator refused it for good (or it cannot be read); sending it again is useless.
    Rejected(String),
}

/// Where tasks to submit come from.
pub trait Source: Send {
    /// The next items, oldest first, at most `max`. Waits until there are some.
    fn next(&mut self, max: usize) -> impl Future<Output = Result<Vec<Item>, Error>> + Send;

    /// Records what became of the items of the last [`Source::next`], so that they are not
    /// handed out again. Items not listed are handed out again later. Called after every
    /// `next` that returned items.
    fn done(
        &mut self,
        outcomes: Vec<(String, Outcome)>,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Submits what a [`Source`] holds to the orchestrator.
pub struct Relay<S> {
    source: S,
    client: Client,
    batch: usize,
}

impl<S: Source> Relay<S> {
    pub fn new(source: S, client: Client) -> Self {
        Self {
            source,
            client,
            batch: 1_000,
        }
    }

    /// Items per submit (default 1,000).
    #[must_use]
    pub fn batch(mut self, batch: usize) -> Self {
        self.batch = batch.max(1);
        self
    }

    /// Relays until `stop` completes. Errors are logged and retried.
    pub async fn run(mut self, stop: impl Future<Output = ()>) {
        tokio::pin!(stop);
        let mut backoff = Duration::from_millis(100);
        loop {
            tokio::select! {
                () = &mut stop => return,
                step = self.step() => match step {
                    Ok(_) => backoff = Duration::from_millis(100),
                    Err(err) => {
                        tracing::warn!(%err, "relay step failed; trying again");
                        tokio::select! {
                            () = &mut stop => return,
                            () = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(5));
                    }
                },
            }
        }
    }

    /// Submits one batch, waiting for items if there are none. Returns how many items it
    /// settled.
    pub async fn step(&mut self) -> Result<usize, Error> {
        let items = self.source.next(self.batch).await?;
        if items.is_empty() {
            return Ok(0);
        }
        let mut outcomes = Vec::with_capacity(items.len());
        let mut ids = Vec::with_capacity(items.len());
        let mut requests = Vec::with_capacity(items.len());
        for item in items {
            match item.request {
                Ok(request) => {
                    ids.push(item.id);
                    requests.push(request);
                }
                Err(why) => outcomes.push((item.id, Outcome::Rejected(why))),
            }
        }
        if !requests.is_empty() {
            let results = self.client.submit_batch(&requests).await?;
            for (id, result) in ids.into_iter().zip(results) {
                match result {
                    Ok(_) => outcomes.push((id, Outcome::Submitted)),
                    Err(err) if refused(&err) => {
                        outcomes.push((id, Outcome::Rejected(err.to_string())))
                    }
                    // Left for the next round.
                    Err(err) => tracing::debug!(%err, %id, "not submitted yet"),
                }
            }
        }
        // Also with nothing settled: the source learns that it must hand the items out again.
        let settled = outcomes.len();
        self.source.done(outcomes).await?;
        Ok(settled)
    }
}

/// True if the orchestrator refused a task for good.
fn refused(err: &ClientError) -> bool {
    matches!(err, ClientError::Api { status, .. }
        if status.is_client_error() && status.as_u16() != 408 && status.as_u16() != 429)
}

/// Checks that `table` is a plain identifier, as it is used in SQL text.
fn checked(table: &str) -> Result<&str, Error> {
    let ok = !table.is_empty()
        && table.len() <= 50
        && table.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && table
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if ok {
        Ok(table)
    } else {
        Err(Error::TableName(table.to_owned()))
    }
}

/// Creates the outbox table `table`, the table `<table>_failed` for refused rows, and a trigger
/// that wakes the relay on inserts. Does nothing for what exists.
pub async fn setup(conn: &mut PgConnection, table: &str) -> Result<(), Error> {
    let t = checked(table)?;
    let statements = [
        format!(
            "CREATE TABLE IF NOT EXISTS {t} (
                id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                task JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {t}_failed (
                id BIGINT PRIMARY KEY,
                task JSONB NOT NULL,
                error TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                failed_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        ),
        format!(
            "CREATE OR REPLACE FUNCTION {t}_notify() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_notify('{t}', ''); RETURN NULL; END $$"
        ),
        format!(
            "CREATE OR REPLACE TRIGGER {t}_notify AFTER INSERT ON {t}
             FOR EACH STATEMENT EXECUTE FUNCTION {t}_notify()"
        ),
    ];
    // Several relays may set up at once: one at a time.
    let mut tx = conn.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('wo_outbox_setup'))")
        .execute(&mut *tx)
        .await?;
    for s in statements {
        sqlx::query(&s).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Writes a task into the outbox `table` with `executor`, usually the service's own
/// transaction. Returns the row id. Without an idempotency key, the relay sends it with
/// `outbox:<table>:<id>`.
pub async fn enqueue<'e, E>(executor: E, table: &str, task: &SubmitRequest) -> Result<i64, Error>
where
    E: sqlx::PgExecutor<'e>,
{
    let t = checked(table)?;
    let row = sqlx::query(&format!("INSERT INTO {t} (task) VALUES ($1) RETURNING id"))
        .bind(sqlx::types::Json(task))
        .fetch_one(executor)
        .await?;
    Ok(row.try_get("id")?)
}

/// An outbox table in PostgreSQL as a [`Source`]. Holds an advisory lock on the table while
/// connected, so one relay is active per table; the others wait for it.
pub struct PgOutbox {
    url: String,
    table: String,
    conn: Option<(PgConnection, PgListener)>,
    idle: Duration,
}

impl PgOutbox {
    /// The outbox `table` in the database at `url`.
    pub fn new(url: impl Into<String>, table: impl Into<String>) -> Result<Self, Error> {
        let table = table.into();
        checked(&table)?;
        Ok(Self {
            url: url.into(),
            table,
            conn: None,
            idle: Duration::from_secs(1),
        })
    }

    /// How often to look for rows without a notification (default 1 s).
    #[must_use]
    pub fn idle(mut self, idle: Duration) -> Self {
        self.idle = idle;
        self
    }

    async fn connected(&mut self) -> Result<&mut (PgConnection, PgListener), Error> {
        let open = match self.conn.take() {
            Some(open) => open,
            None => {
                let mut conn = PgConnection::connect(&self.url).await?;
                let busy: bool =
                    sqlx::query_scalar("SELECT NOT pg_try_advisory_lock(hashtext($1))")
                        .bind(&self.table)
                        .fetch_one(&mut conn)
                        .await?;
                if busy {
                    tracing::info!(table = %self.table, "another relay is active; waiting");
                    sqlx::query("SELECT pg_advisory_lock(hashtext($1))")
                        .bind(&self.table)
                        .execute(&mut conn)
                        .await?;
                }
                let mut listener = PgListener::connect(&self.url).await?;
                listener.listen(&self.table).await?;
                tracing::info!(table = %self.table, "relaying");
                (conn, listener)
            }
        };
        Ok(self.conn.insert(open))
    }

    async fn try_next(&mut self, max: usize) -> Result<Vec<Item>, Error> {
        let (t, idle) = (self.table.clone(), self.idle);
        let limit = i64::try_from(max).unwrap_or(i64::MAX);
        loop {
            let (conn, listener) = self.connected().await?;
            let rows = sqlx::query(&format!("SELECT id, task FROM {t} ORDER BY id LIMIT $1"))
                .bind(limit)
                .fetch_all(&mut *conn)
                .await?;
            if !rows.is_empty() {
                return rows.iter().map(|row| item(&t, row)).collect();
            }
            // Rows inserted from now on notify; the timeout covers lost notifications.
            if let Ok(received) = tokio::time::timeout(idle, listener.recv()).await {
                received?;
            }
        }
    }

    async fn try_done(&mut self, outcomes: Vec<(String, Outcome)>) -> Result<(), Error> {
        let t = self.table.clone();
        let mut submitted = Vec::new();
        let (mut failed, mut errors) = (Vec::new(), Vec::new());
        for (id, outcome) in outcomes {
            let Ok(id) = id.parse::<i64>() else { continue };
            match outcome {
                Outcome::Submitted => submitted.push(id),
                Outcome::Rejected(why) => {
                    failed.push(id);
                    errors.push(why);
                }
            }
        }
        let (conn, _) = self.connected().await?;
        let mut tx = conn.begin().await?;
        if !failed.is_empty() {
            sqlx::query(&format!(
                "INSERT INTO {t}_failed (id, task, error, created_at)
                 SELECT o.id, o.task, f.error, o.created_at
                 FROM UNNEST($1::bigint[], $2::text[]) AS f(id, error) JOIN {t} o ON o.id = f.id
                 ON CONFLICT (id) DO NOTHING"
            ))
            .bind(&failed)
            .bind(&errors)
            .execute(&mut *tx)
            .await?;
            tracing::warn!(count = failed.len(), table = %t, "rows refused; moved to {t}_failed");
        }
        submitted.extend(failed);
        sqlx::query(&format!("DELETE FROM {t} WHERE id = ANY($1)"))
            .bind(&submitted)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Drops the connection after an error: it may have lost the lock. A new one takes it again.
    fn reset<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        if result.is_err() {
            self.conn = None;
        }
        result
    }
}

fn item(table: &str, row: &sqlx::postgres::PgRow) -> Result<Item, Error> {
    let id: i64 = row.try_get("id")?;
    let task: Value = row.try_get("task")?;
    let request = serde_json::from_value::<SubmitRequest>(task)
        .map(|mut r| {
            if r.idempotency_key.is_none() {
                r.idempotency_key = Some(format!("outbox:{table}:{id}"));
            }
            r
        })
        .map_err(|e| format!("not a task: {e}"));
    Ok(Item {
        id: id.to_string(),
        request,
    })
}

impl Source for PgOutbox {
    async fn next(&mut self, max: usize) -> Result<Vec<Item>, Error> {
        let result = self.try_next(max).await;
        self.reset(result)
    }

    async fn done(&mut self, outcomes: Vec<(String, Outcome)>) -> Result<(), Error> {
        let result = self.try_done(outcomes).await;
        self.reset(result)
    }
}
