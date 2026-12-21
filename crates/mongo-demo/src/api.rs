//! A stand-in for a third-party pricing API: slow, sometimes failing, and idempotent.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use prometheus::{IntCounterVec, IntGauge, Registry, TextEncoder};
use rand::RngExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{AnyError, env, price_of};

struct Api {
    delay_ms: (u64, u64),
    fail_fraction: f64,
    registry: Registry,
    requests: IntCounterVec,
    in_flight: IntGauge,
    peak: IntGauge,
    /// Answers by idempotency key, so a repeated call has no second effect.
    answers: Mutex<HashMap<String, i64>>,
}

#[derive(Deserialize)]
struct Quote {
    amount: i64,
}

pub async fn run() -> Result<(), AnyError> {
    let registry = Registry::new();
    let requests = IntCounterVec::new(
        prometheus::Opts::new("demo_api_requests_total", "Requests to the pricing API"),
        &["result"],
    )?;
    let in_flight = IntGauge::new("demo_api_in_flight", "Requests being served")?;
    let peak = IntGauge::new("demo_api_in_flight_peak", "Most requests served at once")?;
    registry.register(Box::new(requests.clone()))?;
    registry.register(Box::new(in_flight.clone()))?;
    registry.register(Box::new(peak.clone()))?;
    let api = Arc::new(Api {
        delay_ms: (env("API_MS_MIN", 50), env("API_MS_MAX", 150)),
        fail_fraction: env("API_FAIL_FRACTION", 0.02),
        registry,
        requests,
        in_flight,
        peak,
        answers: Mutex::default(),
    });
    let app = Router::new()
        .route("/quote", post(quote))
        .route("/metrics", get(metrics))
        .with_state(api);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9100").await?;
    tracing::info!("pricing API listening on :9100");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn metrics(State(api): State<Arc<Api>>) -> String {
    TextEncoder::new()
        .encode_to_string(&api.registry.gather())
        .unwrap_or_default()
}

async fn quote(
    State(api): State<Arc<Api>>,
    headers: HeaderMap,
    Json(q): Json<Quote>,
) -> (StatusCode, Json<Value>) {
    let span = tracing::info_span!("POST /quote", otel.kind = "server", amount = q.amount);
    let parent = wo_telemetry::context_from_headers(
        headers
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v))),
    );
    let _ = span.set_parent(parent);
    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    async move {
        api.in_flight.inc();
        api.peak.set(api.peak.get().max(api.in_flight.get()));
        let (delay, fail) = {
            let mut rng = rand::rng();
            let (min, max) = api.delay_ms;
            (
                rng.random_range(min..=max.max(min)),
                rng.random_bool(api.fail_fraction.clamp(0.0, 1.0)),
            )
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
        api.in_flight.dec();
        if fail {
            api.requests.with_label_values(&["error"]).inc();
            tracing::warn!(delay_ms = delay, "answering 500: simulated outage");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "simulated outage" })),
            );
        }
        let price = price_of(q.amount);
        let repeated = api
            .answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, price)
            .is_some();
        let result = if repeated { "repeated" } else { "ok" };
        api.requests.with_label_values(&[result]).inc();
        tracing::info!(delay_ms = delay, price, repeated, "price calculated");
        (StatusCode::OK, Json(json!({ "price": price })))
    }
    .instrument(span)
    .await
}
