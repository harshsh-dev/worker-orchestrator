//! End-to-end client backed by MongoDB. Every workflow is a task of three blocks, each on
//! its own queue with its own limit:
//!
//! 1. `load-order` (queue `mongo-read`): read one order by id from MongoDB;
//! 2. `price-order` (queue `api-call`): ask an HTTP API for its price;
//! 3. `save-order` (queue `mongo-write`): write the price back to the same order.
//!
//! Run as `mongo-demo api`, `mongo-demo worker` or `mongo-demo load <count>`. See
//! `deploy/docker-compose.mongo.yml` and `docs/E2E_MONGO.md`.

mod api;
mod load;
mod worker;

use std::time::{SystemTime, UNIX_EPOCH};

use mongodb::bson::Document;
use mongodb::{Client, Collection};

pub type AnyError = Box<dyn std::error::Error + Send + Sync>;

pub const READ_QUEUE: &str = "mongo-read";
pub const API_QUEUE: &str = "api-call";
pub const WRITE_QUEUE: &str = "mongo-write";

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

/// The price the API must return for an amount: 18% tax, in cents.
pub fn price_of(amount: i64) -> i64 {
    amount + amount * 18 / 100
}

pub async fn orders() -> Result<Collection<Document>, AnyError> {
    let url = env("MONGO_URL", "mongodb://localhost:27017".to_owned());
    let client = Client::with_uri_str(url).await?;
    Ok(client.database("shop").collection("orders"))
}

pub fn orchestrator() -> Result<wo_sdk::Client, wo_sdk::ClientError> {
    wo_sdk::Client::from_env(env("ORCH_URL", "http://localhost:8080".to_owned()))
}

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_default();
    let _telemetry = wo_telemetry::init(&format!("mongo-demo-{mode}"));
    match mode.as_str() {
        "api" => api::run().await,
        "worker" => worker::run().await,
        "load" => {
            let count = args.next().and_then(|n| n.parse().ok()).unwrap_or(1_000);
            load::run(count).await
        }
        other => Err(format!("unknown mode {other:?}; use api, worker or load <count>").into()),
    }
}
