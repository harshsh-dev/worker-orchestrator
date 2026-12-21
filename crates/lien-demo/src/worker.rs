//! The LMS's worker: runs the three blocks of a lien operation.
//!
//! Every block may run more than once, after a crash or a lost answer, and must then have
//! no second effect. The account's lock names the operation that holds it, and `last_op`
//! the one that finished last.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::ReturnDocument;
use prometheus::{HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts, Registry};
use serde_json::{Value, json};
use tracing::Instrument;
use wo_sdk::{ClientError, Handler, HandlerError, TaskContext, Worker, WorkerConfig};

use crate::cbs::SetLien;
use crate::{
    AnyError, CBS_QUEUE, COMMIT_QUEUE, Change, LienDb, Operation, PREPARE_QUEUE, env, metrics_page,
    now_ms,
};

struct Liens {
    db: LienDb,
    orchestrator: wo_sdk::Client,
    http: reqwest::Client,
    cbs_url: String,
    finished: HistogramVec,
    blocks: IntCounterVec,
    lock_conflicts: IntCounter,
    lock_takeovers: IntCounter,
}

#[derive(Debug, Clone, PartialEq)]
struct Lien {
    id: String,
    amount: i64,
}

/// Total and number of an account's liens after `change`, or why it is not possible.
fn after(liens: &[Lien], change: &Change) -> Result<(i64, i64), String> {
    let mut total: i64 = liens.iter().map(|l| l.amount).sum();
    let mut count = liens.len() as i64;
    let find = |id: &str| {
        liens
            .iter()
            .find(|l| l.id == id)
            .ok_or_else(|| format!("lien {id} does not exist"))
    };
    match change {
        Change::Create { amount, .. } => {
            total += amount;
            count += 1;
        }
        Change::Modify {
            lien_id, amount, ..
        } => {
            let lien = find(lien_id)?;
            total += amount.unwrap_or(lien.amount) - lien.amount;
        }
        Change::Delete { lien_id } => {
            total -= find(lien_id)?.amount;
            count -= 1;
        }
    }
    Ok((total, count))
}

fn retry(err: impl std::fmt::Display) -> HandlerError {
    HandlerError::retryable(err.to_string())
}

fn is_duplicate(err: &mongodb::error::Error) -> bool {
    match &*err.kind {
        ErrorKind::Command(e) => e.code == 11_000,
        ErrorKind::Write(WriteFailure::WriteError(e)) => e.code == 11_000,
        _ => false,
    }
}

impl Handler for Liens {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let operation: Operation = serde_json::from_value(ctx.task_payload.clone())
            .map_err(|e| HandlerError::fatal(format!("bad operation: {e}")))?;
        let id = ctx
            .parent_id
            .ok_or_else(|| HandlerError::fatal("not part of a workflow"))?
            .to_string();
        let block = ctx.block.clone().unwrap_or_default();
        let result = match block.as_str() {
            "prepare" => self.prepare(&id, &operation).await,
            "apply-cbs" => self.apply_cbs(&id, &operation, &ctx).await,
            "commit" => self.commit(&id, &operation, &ctx).await,
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        };
        let outcome = match &result {
            Ok(_) => "ok",
            Err(e) if e.retryable => "retry",
            Err(_) => "rejected",
        };
        self.blocks.with_label_values(&[&block, outcome]).inc();
        if outcome == "rejected" || (outcome == "ok" && block == "commit") {
            let took = (now_ms() - operation.accepted_at).max(0) as f64 / 1_000.0;
            self.finished
                .with_label_values(&[operation.change.kind(), outcome])
                .observe(took);
        }
        result
    }
}

impl Liens {
    /// Block 1: locks the account, reads its liens and works out the new total.
    async fn prepare(&self, id: &str, op: &Operation) -> Result<Value, HandlerError> {
        let seq = self.lock(id, &op.account).await?;
        let found: Vec<Document> = async {
            let cursor = self.db.liens.find(doc! { "account": &op.account }).await?;
            cursor.try_collect().await
        }
        .instrument(tracing::info_span!(
            "mongodb find liens",
            otel.kind = "client"
        ))
        .await
        .map_err(|e: mongodb::error::Error| retry(e))?;
        let liens: Vec<Lien> = found
            .iter()
            .map(|l| {
                Ok(Lien {
                    id: l.get_str("_id")?.to_owned(),
                    amount: l.get_i64("amount")?,
                })
            })
            .collect::<Result<_, mongodb::bson::document::ValueAccessError>>()
            .map_err(|e| HandlerError::fatal(format!("bad lien document: {e}")))?;
        match after(&liens, &op.change) {
            Ok((total, count)) => {
                tracing::info!(account = %op.account, seq, total, liens = count, "account locked");
                Ok(json!({ "seq": seq, "total": total, "liens": count }))
            }
            Err(reason) => Err(self.reject(id, &op.account, reason).await?),
        }
    }

    /// Takes the account's lock and returns its next sequence number.
    ///
    /// The orchestrator already runs an account's operations one by one, so the lock is
    /// free here. It is the second line of defence, and `seq` lets the CBS refuse a late
    /// request of a worker that was given up.
    async fn lock(&self, id: &str, account: &str) -> Result<i64, HandlerError> {
        let span = tracing::info_span!("mongodb lock account", otel.kind = "client", account);
        async {
            loop {
                let locked = self
                    .db
                    .aggregated
                    .find_one_and_update(
                        doc! {
                            "_id": account,
                            "last_op": { "$ne": id },
                            "$or": [{ "lock": Bson::Null }, { "lock.op": id }],
                        },
                        doc! {
                            "$set": { "lock": { "op": id, "at": now_ms() } },
                            "$inc": { "seq": 1_i64 },
                            "$setOnInsert": {
                                "amount": 0_i64, "liens": 0_i64,
                                "applied": 0_i64, "rejected": 0_i64,
                            },
                        },
                    )
                    .upsert(true)
                    .return_document(ReturnDocument::After)
                    .await;
                match locked {
                    Ok(Some(a)) => return a.get_i64("seq").map_err(retry),
                    Ok(None) => return Err(retry("no document after locking")),
                    // The account exists but did not match, so the upsert clashed.
                    Err(err) if is_duplicate(&err) => {}
                    Err(err) => return Err(retry(err)),
                }
                let Some(a) = self
                    .db
                    .aggregated
                    .find_one(doc! { "_id": account })
                    .await
                    .map_err(retry)?
                else {
                    continue;
                };
                if a.get_str("last_op") == Ok(id) {
                    // Rejected by an earlier attempt that could not report it any more.
                    let reason = a.get_str("last_error").unwrap_or("already finished");
                    return Err(HandlerError::fatal(reason));
                }
                if let Some(holder) = a
                    .get_document("lock")
                    .ok()
                    .and_then(|l| l.get_str("op").ok())
                {
                    self.release_if_abandoned(account, holder).await?;
                }
            }
        }
        .instrument(span)
        .await
    }

    /// Frees a lock whose operation is over, for example because it was cancelled.
    async fn release_if_abandoned(&self, account: &str, holder: &str) -> Result<(), HandlerError> {
        let over = match holder.parse() {
            Ok(op) => match self.orchestrator.get(op).await {
                Ok(view) => view.state.is_terminal(),
                Err(ClientError::Api { status, .. }) if status.as_u16() == 404 => true,
                Err(err) => return Err(retry(err)),
            },
            Err(_) => true,
        };
        if !over {
            self.lock_conflicts.inc();
            tracing::warn!(
                account,
                holder,
                "the account is locked by a running operation"
            );
            return Err(retry(format!("account locked by {holder}")));
        }
        self.lock_takeovers.inc();
        tracing::warn!(account, holder, "freeing the lock of a finished operation");
        self.db
            .aggregated
            .update_one(
                doc! { "_id": account, "lock.op": holder },
                doc! { "$set": { "lock": Bson::Null } },
            )
            .await
            .map_err(retry)?;
        Ok(())
    }

    /// Ends the operation without a change: frees the lock and returns the final error.
    async fn reject(
        &self,
        id: &str,
        account: &str,
        reason: String,
    ) -> Result<HandlerError, HandlerError> {
        self.db
            .aggregated
            .update_one(
                doc! { "_id": account, "lock.op": id },
                doc! {
                    "$set": { "lock": Bson::Null, "last_op": id, "last_error": &reason },
                    "$inc": { "rejected": 1_i64 },
                },
            )
            .await
            .map_err(retry)?;
        tracing::warn!(account, reason, "operation rejected; lock released");
        Ok(HandlerError::fatal(reason))
    }

    /// Block 2: sets the account's total in the CBS.
    async fn apply_cbs(
        &self,
        id: &str,
        op: &Operation,
        ctx: &TaskContext,
    ) -> Result<Value, HandlerError> {
        let (seq, total, _) = prepared(ctx)?;
        let span =
            tracing::info_span!("call CBS", otel.kind = "client", account = %op.account, total);
        async {
            let mut req = self
                .http
                .put(format!("{}/accounts/{}/lien", self.cbs_url, op.account))
                .json(&SetLien {
                    total,
                    seq,
                    operation: id.to_owned(),
                });
            for (name, value) in wo_telemetry::current_trace_headers() {
                req = req.header(name, value);
            }
            let resp = req.send().await.map_err(|e| retry(format!("CBS: {e}")))?;
            let status = resp.status().as_u16();
            let answer: Value = resp.json().await.unwrap_or_default();
            let reason = answer["error"].as_str().unwrap_or("no reason given");
            match status {
                200 => {
                    tracing::info!(total, "CBS applied the total");
                    Ok(json!({ "cbs_ms": answer["took_ms"] }))
                }
                422 => Err(self
                    .reject(id, &op.account, format!("CBS: {reason}"))
                    .await?),
                // This worker is late: the operation went on without it.
                409 => Err(HandlerError::fatal(format!("CBS: {reason}"))),
                _ => Err(retry(format!("CBS answered {status}: {reason}"))),
            }
        }
        .instrument(span)
        .await
    }

    /// Block 3: writes the lien and the account's total, and frees the lock, all or nothing.
    async fn commit(
        &self,
        id: &str,
        op: &Operation,
        ctx: &TaskContext,
    ) -> Result<Value, HandlerError> {
        let (seq, total, count) = prepared(ctx)?;
        let span = tracing::info_span!("mongodb commit liens", otel.kind = "client");
        self.write(id, op, seq, total, count)
            .instrument(span)
            .await?;
        tracing::info!(account = %op.account, total, "lien and total saved; lock released");
        Ok(json!({
            "amount": total,
            "liens": count,
            "cbs_ms": ctx.results["apply-cbs"]["cbs_ms"],
        }))
    }

    async fn write(
        &self,
        id: &str,
        op: &Operation,
        seq: i64,
        total: i64,
        count: i64,
    ) -> Result<(), HandlerError> {
        let mut session = self.db.client.start_session().await.map_err(retry)?;
        session.start_transaction().await.map_err(retry)?;
        let held = self
            .db
            .aggregated
            .update_one(
                doc! { "_id": &op.account, "lock.op": id, "seq": seq },
                doc! {
                    "$set": {
                        "amount": total, "liens": count, "updated_at": now_ms(),
                        "lock": Bson::Null, "last_op": id, "last_error": Bson::Null,
                    },
                    "$inc": { "applied": 1_i64 },
                },
            )
            .session(&mut session)
            .await
            .map_err(retry)?
            .matched_count;
        if held == 0 {
            session.abort_transaction().await.map_err(retry)?;
            let done = self
                .db
                .aggregated
                .find_one(doc! { "_id": &op.account, "last_op": id })
                .await
                .map_err(retry)?;
            // Saved by an earlier attempt that could not report it any more.
            return done
                .map(|_| ())
                .ok_or_else(|| HandlerError::fatal("the lock was lost"));
        }
        let liens = &self.db.liens;
        let (wanted, changed) = match &op.change {
            Change::Create { lien_type, amount } => {
                let lien = doc! {
                    "_id": id, "account": &op.account, "type": *lien_type, "amount": *amount,
                    "created_at": now_ms(),
                };
                liens
                    .insert_one(lien)
                    .session(&mut session)
                    .await
                    .map_err(retry)?;
                (1, 1)
            }
            Change::Modify {
                lien_id,
                lien_type,
                amount,
            } => {
                let mut set = doc! { "updated_at": now_ms() };
                if let Some(t) = lien_type {
                    set.insert("type", *t);
                }
                if let Some(a) = amount {
                    set.insert("amount", *a);
                }
                let filter = doc! { "_id": lien_id, "account": &op.account };
                let result = liens
                    .update_one(filter, doc! { "$set": set })
                    .session(&mut session)
                    .await;
                (1, result.map_err(retry)?.matched_count)
            }
            Change::Delete { lien_id } => {
                let filter = doc! { "_id": lien_id, "account": &op.account };
                let result = liens.delete_one(filter).session(&mut session).await;
                (1, result.map_err(retry)?.deleted_count)
            }
        };
        if wanted != changed {
            session.abort_transaction().await.map_err(retry)?;
            return Err(HandlerError::fatal("the lien changed under the lock"));
        }
        session.commit_transaction().await.map_err(retry)
    }
}

/// What block 1 found: sequence number, new total and number of liens.
fn prepared(ctx: &TaskContext) -> Result<(i64, i64, i64), HandlerError> {
    let p = &ctx.results["prepare"];
    let field = |name: &str| {
        p[name]
            .as_i64()
            .ok_or_else(|| HandlerError::fatal(format!("block 1 gave no {name}")))
    };
    Ok((field("seq")?, field("total")?, field("liens")?))
}

pub async fn run() -> Result<(), AnyError> {
    let name = env("HOSTNAME", "worker".to_owned());
    let registry = Registry::new();
    let finished = HistogramVec::new(
        HistogramOpts::new(
            "lien_operation_seconds",
            "From the API accepting an operation to its end, waiting included",
        )
        .buckets(vec![
            0.05, 0.1, 0.15, 0.2, 0.3, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 40.0, 80.0, 160.0,
        ]),
        &["kind", "result"],
    )?;
    let blocks = IntCounterVec::new(
        Opts::new("lien_blocks_total", "Blocks run by this worker"),
        &["block", "result"],
    )?;
    let lock_conflicts = IntCounter::new(
        "lien_lock_conflicts_total",
        "Times an account was locked by another running operation",
    )?;
    let lock_takeovers = IntCounter::new(
        "lien_lock_takeovers_total",
        "Locks freed because their operation was over",
    )?;
    registry.register(Box::new(finished.clone()))?;
    registry.register(Box::new(blocks.clone()))?;
    registry.register(Box::new(lock_conflicts.clone()))?;
    registry.register(Box::new(lock_takeovers.clone()))?;

    let client = crate::orchestrator()?;
    let handler = Arc::new(Liens {
        db: LienDb::connect().await?,
        orchestrator: client.clone(),
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?,
        cbs_url: env("CBS_URL", "http://localhost:9100".to_owned()),
        finished,
        blocks,
        lock_conflicts,
        lock_takeovers,
    });
    for (queue, slots) in [
        (PREPARE_QUEUE, env("PREPARE_SLOTS", 50)),
        (CBS_QUEUE, env("CBS_SLOTS", 200)),
        (COMMIT_QUEUE, env("COMMIT_SLOTS", 50)),
    ] {
        let config = WorkerConfig {
            worker_id: format!("{name}-{queue}"),
            concurrency: slots,
            ..WorkerConfig::new(queue)
        };
        let worker = Worker::new(client.clone(), config);
        tokio::spawn(worker.run(Arc::clone(&handler), std::future::pending()));
    }
    let page = move || async move { metrics_page(&registry) };
    let app = Router::new().route("/metrics", get(page));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9100").await?;
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn five() -> Vec<Lien> {
        (1..=5)
            .map(|i| Lien {
                id: format!("l{i}"),
                amount: 100,
            })
            .collect()
    }

    #[test]
    fn totals_follow_each_change() {
        let create = Change::Create {
            lien_type: 3,
            amount: 50,
        };
        assert_eq!(after(&[], &create), Ok((50, 1)));
        assert_eq!(after(&five(), &create), Ok((550, 6)));
        let modify = |amount| Change::Modify {
            lien_id: "l2".into(),
            lien_type: Some(4),
            amount,
        };
        assert_eq!(after(&five(), &modify(Some(30))), Ok((430, 5)));
        assert_eq!(after(&five(), &modify(None)), Ok((500, 5)));
        let delete = Change::Delete {
            lien_id: "l5".into(),
        };
        assert_eq!(after(&five(), &delete), Ok((400, 4)));
    }

    #[test]
    fn a_missing_lien_is_refused() {
        let delete = Change::Delete {
            lien_id: "l9".into(),
        };
        assert!(after(&five(), &delete).is_err());
    }
}
