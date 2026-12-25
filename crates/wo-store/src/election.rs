//! Leader election: one orchestrator serves a database, the others wait as warm standbys.
//!
//! The leader holds a lease in `wo_owner` and renews it. It also holds a session advisory
//! lock, which PostgreSQL releases the moment the leader's process dies, so a crash is
//! noticed at once; a leader that hangs while its connection stays open is noticed when its
//! lease runs out. A standby then takes over by raising the epoch, which fences off every
//! later write of the old leader (see `PgStore::apply`).

use std::time::Duration;

use sqlx::postgres::PgPool;
use sqlx::{Connection, PgConnection};

use crate::{PgStore, StoreError};

/// Key of the advisory lock the leader holds. Below 2^32, so `pg_locks.objid` is the key.
const LOCK_KEY: i64 = 2_002_002_019;

/// A connected orchestrator that does not lead yet.
pub struct Standby {
    url: String,
    pool: PgPool,
    node: String,
    lease: Duration,
    lock: Option<PgConnection>,
}

/// The right to serve the database, for as long as the lease is renewed.
pub struct Leader {
    url: String,
    node: String,
    pool: PgPool,
    epoch: i64,
    lease: Duration,
    lock: Option<PgConnection>,
}

/// `node` made unique per process, so that ending the sessions of a hung leader can never hit
/// a newer process that reuses its name.
pub(crate) fn tag(node: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    format!("{node}#{:x}{nanos:x}", std::process::id())
}

/// `application_name` of the sessions of orchestrator `node`.
pub(crate) fn app_name(node: &str) -> String {
    let name = format!("wo:{node}");
    // PostgreSQL keeps at most 63 bytes.
    name.char_indices()
        .take_while(|(i, c)| i + c.len_utf8() <= 63)
        .map(|(_, c)| c)
        .collect()
}

/// A connection for the advisory lock. Keepalives let PostgreSQL notice a leader host that
/// vanished without closing its connection.
async fn lock_connection(url: &str, node: &str) -> Result<PgConnection, StoreError> {
    let options: sqlx::postgres::PgConnectOptions = url.parse()?;
    let mut conn = PgConnection::connect_with(&options.application_name(&app_name(node))).await?;
    for setting in [
        "SET tcp_keepalives_idle = 5",
        "SET tcp_keepalives_interval = 2",
        "SET tcp_keepalives_count = 3",
    ] {
        // Not available on every connection type (e.g. Unix sockets); only an optimisation.
        let _ = sqlx::query(setting).execute(&mut conn).await;
    }
    Ok(conn)
}

async fn try_lock(conn: &mut PgConnection) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(LOCK_KEY)
        .fetch_one(conn)
        .await?)
}

fn secs(d: Duration) -> f64 {
    d.as_secs_f64()
}

impl Standby {
    /// `tag` is unique per process (see [`tag`]).
    pub(crate) fn new(url: &str, pool: PgPool, tag: String, lease: Duration) -> Self {
        Self {
            url: url.to_owned(),
            pool,
            node: tag,
            lease,
            lock: None,
        }
    }

    /// Waits until this node may lead, checking every `every`, then takes over the database.
    /// Errors (the database is unreachable) are logged and retried.
    pub async fn lead(mut self, every: Duration) -> (PgStore, Leader) {
        let mut waiting_since_logged = false;
        loop {
            match self.try_lead().await {
                Ok(Some(won)) => return won,
                Ok(None) => {
                    if !waiting_since_logged {
                        tracing::info!(node = %self.node, "standby: another orchestrator leads");
                        waiting_since_logged = true;
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "leader election failed; retrying");
                    self.lock = None;
                }
            }
            tokio::time::sleep(every).await;
        }
    }

    /// One round: takes over if the leader's session is gone or its lease ran out.
    pub async fn try_lead(&mut self) -> Result<Option<(PgStore, Leader)>, StoreError> {
        if self.lock.is_none() {
            self.lock = Some(lock_connection(&self.url, &self.node).await?);
        }
        let Some(conn) = self.lock.as_mut() else {
            return Ok(None);
        };
        let mut locked = try_lock(conn).await?;
        let (epoch, expired, holder): (i64, bool, Option<String>) = sqlx::query_as(
            "SELECT epoch, coalesce(leader_until < now(), true), holder FROM wo_owner",
        )
        .fetch_one(&self.pool)
        .await?;
        if !locked && !expired {
            return Ok(None);
        }
        if !locked {
            // The lease ran out while the leader's sessions are still open: it hangs, maybe in
            // the middle of a write that holds `wo_owner`. Ending its sessions frees that row
            // and the lock. Without the right to do so, this takes over anyway once the hung
            // write times out; the epoch fences the old leader either way.
            // Only that leader's sessions, in this database: the tag is unique per process.
            if let Some(holder) = &holder {
                let ended = sqlx::query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                     WHERE application_name = $1 AND datname = current_database()
                       AND pid <> pg_backend_pid()",
                )
                .bind(app_name(holder))
                .execute(&self.pool)
                .await;
                if let Err(err) = ended {
                    tracing::warn!(%err, "cannot end the sessions of the hung leader");
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            locked = try_lock(conn).await?;
        }
        // Compare and set on the epoch seen: of two standbys only one wins. Waits for a
        // write of the old leader in progress, which holds the row with FOR SHARE, but not
        // for long: a round that cannot get the row is tried again.
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL lock_timeout = '2s'")
            .execute(&mut *tx)
            .await?;
        let won: Option<i64> = sqlx::query_scalar(
            "UPDATE wo_owner SET epoch = epoch + 1, since = now(),
                 leader_until = now() + make_interval(secs => $2), holder = $3
             WHERE epoch = $1 RETURNING epoch",
        )
        .bind(epoch)
        .bind(secs(self.lease))
        .bind(&self.node)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        let Some(epoch) = won else {
            if locked {
                let _ = sqlx::query("SELECT pg_advisory_unlock_all()")
                    .execute(&mut *conn)
                    .await;
            }
            return Ok(None);
        };
        tracing::info!(node = %self.node, epoch, with_lock = locked, "took over the database");
        let store = PgStore::with_epoch(self.pool.clone(), epoch);
        let leader = Leader {
            url: self.url.clone(),
            node: self.node.clone(),
            pool: self.pool.clone(),
            epoch,
            lease: self.lease,
            lock: if locked { self.lock.take() } else { None },
        };
        Ok(Some((store, leader)))
    }
}

impl Leader {
    pub fn lease(&self) -> Duration {
        self.lease
    }

    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// Extends the lease. `Ok(false)`: another orchestrator has taken over; this one must stop.
    pub async fn renew(&mut self) -> Result<bool, StoreError> {
        let renewed = sqlx::query(
            "UPDATE wo_owner SET leader_until = now() + make_interval(secs => $2) WHERE epoch = $1",
        )
        .bind(self.epoch)
        .bind(secs(self.lease))
        .execute(&self.pool)
        .await?
        .rows_affected()
            == 1;
        if renewed {
            self.keep_lock().await;
        }
        Ok(renewed)
    }

    /// Holds on to the advisory lock, so that a crash of this process is noticed at once.
    /// Best effort: if another node has it, the lease and the epoch still decide.
    async fn keep_lock(&mut self) {
        if let Some(conn) = self.lock.as_mut()
            && sqlx::query("SELECT 1").execute(&mut *conn).await.is_ok()
        {
            return;
        }
        self.lock = None;
        if let Ok(mut conn) = lock_connection(&self.url, &self.node).await
            && try_lock(&mut conn).await.unwrap_or(false)
        {
            self.lock = Some(conn);
        }
    }

    /// Gives up the lease at once, so a standby takes over without waiting for it to run out.
    pub async fn resign(mut self) {
        let _ = sqlx::query(
            "UPDATE wo_owner SET leader_until = now() - interval '1 millisecond' WHERE epoch = $1",
        )
        .bind(self.epoch)
        .execute(&self.pool)
        .await;
        if let Some(conn) = self.lock.take() {
            let _ = conn.close().await;
        }
    }
}
