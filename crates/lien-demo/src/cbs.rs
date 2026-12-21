//! A stand-in for a central banking system: slow and sometimes failing, before or after
//! it applied a change. It keeps one lien total per account.
//!
//! Every request carries the account's `seq`, which grows with every operation. A repeated
//! request gets its first answer again, and one older than the last is refused.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use mongodb::Collection;
use mongodb::bson::{Document, doc};
use prometheus::{IntCounter, IntCounterVec, IntGauge, Opts, Registry};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::Instrument;

use crate::{AnyError, continue_trace, env, metrics_page, now_ms};

struct Cbs {
    started_at: i64,
    accounts: Collection<Document>,
    delay_ms: (u64, u64),
    fail_fraction: f64,
    registry: Registry,
    requests: IntCounterVec,
    in_flight: IntGauge,
    peak: IntGauge,
    busy_ms: IntCounter,
    overlaps: IntCounter,
    /// Requests being served, per account.
    active: Mutex<HashMap<String, u32>>,
}

/// Counts a request as in flight until it is dropped, also when the caller hangs up.
struct InFlight<'a>(&'a Cbs, String);

impl<'a> InFlight<'a> {
    fn enter(cbs: &'a Cbs, account: &str) -> Self {
        cbs.in_flight.inc();
        cbs.peak.set(cbs.peak.get().max(cbs.in_flight.get()));
        let mut active = cbs.active.lock().unwrap_or_else(PoisonError::into_inner);
        let n = active.entry(account.to_owned()).or_default();
        *n += 1;
        if *n > 1 {
            cbs.overlaps.inc();
        }
        drop(active);
        Self(cbs, account.to_owned())
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.dec();
        let mut active = self.0.active.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = active.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                active.remove(&self.1);
            }
        }
    }
}

/// Sets the total blocked on an account.
#[derive(Debug, Serialize, Deserialize)]
pub struct SetLien {
    pub total: i64,
    pub seq: i64,
    pub operation: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OpenAccounts {
    pub ids: Vec<String>,
    pub balance: i64,
}

/// Counters since the service started.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Stats {
    pub started_at: i64,
    pub busy_ms: u64,
    pub overlaps: u64,
    pub repeated: u64,
    pub errors: u64,
}

type Answer = (StatusCode, Json<Value>);

fn error(status: StatusCode, message: impl Into<String>) -> Answer {
    (status, Json(json!({ "error": message.into() })))
}

fn unavailable(err: &mongodb::error::Error) -> Answer {
    tracing::warn!(%err, "database error");
    error(StatusCode::SERVICE_UNAVAILABLE, "database error")
}

pub async fn run() -> Result<(), AnyError> {
    let registry = Registry::new();
    let requests = IntCounterVec::new(
        Opts::new("cbs_requests_total", "Requests to set a lien total"),
        &["result"],
    )?;
    let in_flight = IntGauge::new("cbs_in_flight", "Requests being served")?;
    let peak = IntGauge::new("cbs_in_flight_peak", "Most requests served at once")?;
    let busy_ms = IntCounter::new("cbs_busy_ms_total", "Time spent serving requests")?;
    let overlaps = IntCounter::new(
        "cbs_same_account_overlaps_total",
        "Requests that arrived while another one of the same account was being served",
    )?;
    registry.register(Box::new(requests.clone()))?;
    registry.register(Box::new(in_flight.clone()))?;
    registry.register(Box::new(peak.clone()))?;
    registry.register(Box::new(busy_ms.clone()))?;
    registry.register(Box::new(overlaps.clone()))?;
    let cbs = Arc::new(Cbs {
        started_at: now_ms(),
        accounts: crate::cbs_accounts().await?,
        delay_ms: (env("CBS_MS_MIN", 50), env("CBS_MS_MAX", 150)),
        fail_fraction: env("CBS_FAIL_FRACTION", 0.02),
        registry,
        requests,
        in_flight,
        peak,
        busy_ms,
        overlaps,
        active: Mutex::default(),
    });
    let app = Router::new()
        .route("/accounts", post(open_accounts))
        .route("/accounts/{account}", get(account))
        .route("/accounts/{account}/lien", put(set_lien))
        .route("/stats", get(stats))
        .route(
            "/metrics",
            get(async |State(cbs): State<Arc<Cbs>>| metrics_page(&cbs.registry)),
        )
        .with_state(cbs);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9100").await?;
    tracing::info!("central banking system listening on :9100");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn stats(State(cbs): State<Arc<Cbs>>) -> Json<Stats> {
    let count = |result| cbs.requests.with_label_values(&[result]).get();
    Json(Stats {
        started_at: cbs.started_at,
        busy_ms: cbs.busy_ms.get(),
        overlaps: cbs.overlaps.get(),
        repeated: count("repeated"),
        errors: count("error"),
    })
}

async fn open_accounts(State(cbs): State<Arc<Cbs>>, Json(body): Json<OpenAccounts>) -> Answer {
    let docs = body
        .ids
        .iter()
        .map(|id| doc! { "_id": id, "balance": body.balance, "lien_total": 0_i64, "seq": 0_i64 });
    match cbs.accounts.insert_many(docs).await {
        Ok(_) => (
            StatusCode::CREATED,
            Json(json!({ "opened": body.ids.len() })),
        ),
        Err(err) => error(StatusCode::CONFLICT, err.to_string()),
    }
}

async fn account(State(cbs): State<Arc<Cbs>>, Path(id): Path<String>) -> Answer {
    match cbs.accounts.find_one(doc! { "_id": &id }).await {
        Ok(Some(a)) => (
            StatusCode::OK,
            Json(json!({
                "account": id,
                "balance": a.get_i64("balance").unwrap_or_default(),
                "lien_total": a.get_i64("lien_total").unwrap_or_default(),
            })),
        ),
        Ok(None) => error(StatusCode::NOT_FOUND, "no such account"),
        Err(err) => unavailable(&err),
    }
}

async fn set_lien(
    State(cbs): State<Arc<Cbs>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SetLien>,
) -> Answer {
    let span = tracing::info_span!("CBS set lien", otel.kind = "server", account = %id);
    continue_trace(&span, &headers);
    serve(&cbs, &id, &body).instrument(span).await
}

async fn serve(cbs: &Cbs, id: &str, body: &SetLien) -> Answer {
    let _in_flight = InFlight::enter(cbs, id);
    let started = std::time::Instant::now();
    let (delay, fail_before, fail_after) = {
        let mut rng = rand::rng();
        let (min, max) = cbs.delay_ms;
        let half = (cbs.fail_fraction / 2.0).clamp(0.0, 1.0);
        (
            rng.random_range(min..=max.max(min)),
            rng.random_bool(half),
            rng.random_bool(half),
        )
    };
    tokio::time::sleep(Duration::from_millis(delay)).await;
    let (result, mut answer) = if fail_before {
        let outage = error(StatusCode::INTERNAL_SERVER_ERROR, "simulated outage");
        ("error", outage)
    } else {
        apply(cbs, id, body).await
    };
    let took = u64::try_from(started.elapsed().as_millis()).unwrap_or(0);
    cbs.busy_ms.inc_by(took);
    cbs.requests.with_label_values(&[result]).inc();
    if let Some(fields) = answer.1.as_object_mut() {
        fields.insert("took_ms".into(), took.into());
    }
    tracing::info!(
        total = body.total,
        seq = body.seq,
        result,
        took,
        "CBS request"
    );
    if fail_after && !fail_before {
        cbs.requests.with_label_values(&["error"]).inc();
        tracing::warn!("simulated outage: the answer is lost");
        return error(StatusCode::INTERNAL_SERVER_ERROR, "simulated outage");
    }
    answer
}

async fn apply(cbs: &Cbs, id: &str, body: &SetLien) -> (&'static str, Answer) {
    let account = match cbs.accounts.find_one(doc! { "_id": id }).await {
        Ok(Some(a)) => a,
        Ok(None) => {
            let answer = error(StatusCode::UNPROCESSABLE_ENTITY, "no such account");
            return ("rejected", answer);
        }
        Err(err) => return ("error", unavailable(&err)),
    };
    let seq = account.get_i64("seq").unwrap_or_default();
    if body.seq == seq && account.get_str("operation") == Ok(&body.operation) {
        let accepted = account.get_bool("accepted").unwrap_or_default();
        return ("repeated", decision(accepted, body.total));
    }
    if body.seq <= seq {
        let answer = error(
            StatusCode::CONFLICT,
            "a newer operation was already applied",
        );
        return ("stale", answer);
    }
    let accepted = body.total <= account.get_i64("balance").unwrap_or_default();
    let mut set = doc! { "seq": body.seq, "operation": &body.operation, "accepted": accepted };
    if accepted {
        set.insert("lien_total", body.total);
    }
    match cbs
        .accounts
        .update_one(doc! { "_id": id, "seq": seq }, doc! { "$set": set })
        .await
    {
        Ok(r) if r.matched_count == 1 => (
            if accepted { "applied" } else { "rejected" },
            decision(accepted, body.total),
        ),
        Ok(_) => (
            "error",
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "account changed; try again",
            ),
        ),
        Err(err) => ("error", unavailable(&err)),
    }
}

fn decision(accepted: bool, total: i64) -> Answer {
    if accepted {
        (StatusCode::OK, Json(json!({ "lien_total": total })))
    } else {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "liens would exceed the balance",
        )
    }
}
