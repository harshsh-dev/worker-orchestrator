//! Submits the rows of an outbox table to the orchestrator. Run one or more; one is active
//! per table at a time, the others take over when it stops.
//!
//! Env: `OUTBOX_DATABASE_URL` (required), `OUTBOX_TABLE` (`wo_outbox`), `ORCH_URL`
//! (`http://localhost:8080`, comma-separated with standbys), `API_TOKEN`, `OUTBOX_BATCH`
//! (1000), `OUTBOX_SETUP` (`true`: create the table if it does not exist).

use wo_outbox::{PgOutbox, Relay};
use wo_sdk::Client;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _telemetry = wo_telemetry::init("wo-relay");
    let url = std::env::var("OUTBOX_DATABASE_URL")
        .map_err(|_| "set OUTBOX_DATABASE_URL to the database with the outbox table")?;
    let table: String = env_or("OUTBOX_TABLE", "wo_outbox".to_owned());
    if env_or("OUTBOX_SETUP", true) {
        use sqlx::Connection;
        let mut conn = sqlx::PgConnection::connect(&url).await?;
        wo_outbox::setup(&mut conn, &table).await?;
    }
    let client = Client::from_env(env_or("ORCH_URL", "http://localhost:8080".to_owned()))?;
    let relay = Relay::new(PgOutbox::new(url, table)?, client).batch(env_or("OUTBOX_BATCH", 1_000));
    relay
        .run(async {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                () = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => {}
            }
            tracing::info!("stopping");
        })
        .await;
    Ok(())
}
