//! Two bank services on the orchestrator:
//!
//! - **LMS**, the lien management system: creates, modifies and deletes liens (amounts
//!   blocked on an account). MongoDB collections `liens` (one document per lien) and
//!   `aggregated_liens` (one per account, with the sum).
//! - **CBS**, the central banking system: holds the balance and one lien total per account.
//!
//! Every change is a workflow of three blocks: `prepare` locks the account and works out
//! its new total, `apply-cbs` sends the total to the CBS, `commit` updates `liens` and
//! `aggregated_liens` together. The account number is the workflow's concurrency key:
//! changes of one account run one by one in arrival order, different accounts in parallel.
//!
//! Run as `lien-demo cbs|lms|worker`, `lien-demo load <operations> <accounts>` or
//! `lien-demo latency <operations>`. See `docs/LIENS.md`.

mod cbs;
mod lms;
mod load;
mod worker;

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use mongodb::bson::Document;
use mongodb::{Client, Collection};
use prometheus::{Registry, TextEncoder};
use serde::{Deserialize, Serialize};
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Queue of the workflows. Its `max_per_key` of 1 keeps each account in order.
pub const LIEN_QUEUE: &str = "lien";
pub const PREPARE_QUEUE: &str = "lien-prepare";
pub const CBS_QUEUE: &str = "lien-cbs";
pub const COMMIT_QUEUE: &str = "lien-commit";

/// A change to one account's liens: the input of a workflow.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Operation {
    pub account: String,
    /// When the API accepted it, in milliseconds since the Unix epoch.
    pub accepted_at: i64,
    #[serde(flatten)]
    pub change: Change,
}

/// Amounts are in the smallest currency unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Change {
    /// The new lien gets the operation's id.
    Create {
        lien_type: i32,
        amount: i64,
    },
    Modify {
        lien_id: String,
        lien_type: Option<i32>,
        amount: Option<i64>,
    },
    Delete {
        lien_id: String,
    },
}

impl Change {
    pub fn kind(&self) -> &'static str {
        match self {
            Change::Create { .. } => "create",
            Change::Modify { .. } => "modify",
            Change::Delete { .. } => "delete",
        }
    }
}

pub fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

pub async fn mongo() -> Result<Client, AnyError> {
    let url = env("MONGO_URL", "mongodb://localhost:27017".to_owned());
    Ok(Client::with_uri_str(url).await?)
}

/// The LMS's two collections.
#[derive(Clone)]
pub struct LienDb {
    pub client: Client,
    pub liens: Collection<Document>,
    pub aggregated: Collection<Document>,
}

impl LienDb {
    pub async fn connect() -> Result<Self, AnyError> {
        let client = mongo().await?;
        let db = client.database("lms");
        Ok(Self {
            liens: db.collection("liens"),
            aggregated: db.collection("aggregated_liens"),
            client,
        })
    }
}

/// The CBS's own collection; the LMS only reaches it through the CBS's API.
pub async fn cbs_accounts() -> Result<Collection<Document>, AnyError> {
    Ok(mongo().await?.database("cbs").collection("accounts"))
}

pub fn orchestrator() -> Result<wo_sdk::Client, wo_sdk::ClientError> {
    wo_sdk::Client::new(env("ORCH_URL", "http://localhost:8080".to_owned()))
}

/// Makes `span` part of the caller's trace.
pub fn continue_trace(span: &tracing::Span, headers: &HeaderMap) {
    let pairs = headers
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v)));
    let _ = span.set_parent(wo_telemetry::context_from_headers(pairs));
}

pub fn metrics_page(registry: &Registry) -> String {
    TextEncoder::new()
        .encode_to_string(&registry.gather())
        .unwrap_or_default()
}

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    let mut number = |default| args.next().and_then(|n| n.parse().ok()).unwrap_or(default);
    let _telemetry = wo_telemetry::init(&format!("lien-{mode}"));
    match mode.as_str() {
        "cbs" => cbs::run().await,
        "lms" => lms::run().await,
        "worker" => worker::run().await,
        "load" => load::run(number(1_000), number(100)).await,
        "latency" => load::latency(number(100)).await,
        other => Err(format!("unknown mode {other:?}").into()),
    }
}
