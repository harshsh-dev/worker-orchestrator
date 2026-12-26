//! A worker process: takes blocks from the three queues and runs them.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use mongodb::Collection;
use mongodb::bson::{Document, doc};
use prometheus::{IntCounterVec, IntGaugeVec, Opts, Registry, TextEncoder};
use serde_json::{Value, json};
use tracing::Instrument;
use wo_sdk::{Handler, HandlerError, TaskContext, Worker, WorkerConfig};

use crate::{API_QUEUE, AnyError, READ_QUEUE, WRITE_QUEUE, env, now_ms};

struct Orders {
    name: String,
    orders: Collection<Document>,
    http: reqwest::Client,
    api_url: String,
    running: IntGaugeVec,
    executed: IntCounterVec,
}

impl Handler for Orders {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let block = ctx.block.clone().unwrap_or_default();
        let running = self.running.with_label_values(&[&self.name, &block]);
        running.inc();
        let result = match block.as_str() {
            "load-order" => self.load(&ctx).await,
            "price-order" => self.price(&ctx).await,
            "save-order" => self.save(&ctx).await,
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        };
        running.dec();
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.executed
            .with_label_values(&[&self.name, &block, outcome])
            .inc();
        result
    }
}

/// A field of an earlier block's result; `Null` if the block or the field is missing.
fn result<'a>(ctx: &'a TaskContext, block: &str, field: &str) -> &'a Value {
    static NULL: Value = Value::Null;
    ctx.results
        .get(block)
        .and_then(|r| r.get(field))
        .unwrap_or(&NULL)
}

fn order_id(ctx: &TaskContext) -> Result<&str, HandlerError> {
    ctx.task_payload
        .get("order_id")
        .and_then(Value::as_str)
        .ok_or_else(|| HandlerError::fatal("task has no order_id"))
}

fn mongo_error(err: mongodb::error::Error) -> HandlerError {
    HandlerError::retryable(format!("mongodb: {err}"))
}

impl Orders {
    async fn load(&self, ctx: &TaskContext) -> Result<Value, HandlerError> {
        let started = now_ms();
        let id = order_id(ctx)?;
        let span = tracing::info_span!("mongodb find order", otel.kind = "client", order = id);
        let order = self
            .orders
            .find_one(doc! { "_id": id })
            .into_future()
            .instrument(span)
            .await
            .map_err(mongo_error)?
            .ok_or_else(|| HandlerError::fatal(format!("order {id} does not exist")))?;
        let amount = order
            .get_i64("amount")
            .map_err(|e| HandlerError::fatal(e.to_string()))?;
        tracing::info!(order = id, amount, "order read from MongoDB");
        Ok(json!({ "amount": amount, "at": started }))
    }

    async fn price(&self, ctx: &TaskContext) -> Result<Value, HandlerError> {
        let started = now_ms();
        let span = tracing::info_span!("call pricing api", otel.kind = "client");
        async {
            let mut req = self
                .http
                .post(&self.api_url)
                .header("idempotency-key", ctx.idempotency_key("quote"))
                .json(&json!({ "amount": result(ctx, "load-order", "amount") }));
            for (name, value) in wo_telemetry::current_trace_headers() {
                req = req.header(name, value);
            }
            let answer: Value = req
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| HandlerError::retryable(format!("pricing api: {e}")))?
                .json()
                .await
                .map_err(|e| HandlerError::retryable(format!("pricing api: {e}")))?;
            let price = answer.get("price").and_then(Value::as_i64);
            tracing::info!(price, "pricing API answered");
            Ok(json!({ "price": answer.get("price"), "at": started }))
        }
        .instrument(span)
        .await
    }

    async fn save(&self, ctx: &TaskContext) -> Result<Value, HandlerError> {
        let started = now_ms();
        let id = order_id(ctx)?;
        let price = result(ctx, "price-order", "price")
            .as_i64()
            .ok_or_else(|| HandlerError::fatal("no price"))?;
        // Only a new order is updated, so running this block twice changes nothing.
        let update = doc! {
            "$set": {
                "status": "done",
                "price": price,
                "saved_by": &self.name,
                "submitted_at": ctx.task_payload.get("submitted_at").and_then(Value::as_i64),
                "read_at": result(ctx, "load-order", "at").as_i64(),
                "api_at": result(ctx, "price-order", "at").as_i64(),
                "write_at": started,
                "done_at": now_ms(),
            },
            "$inc": { "updates": 1 },
        };
        let span = tracing::info_span!("mongodb update order", otel.kind = "client", order = id);
        let result = self
            .orders
            .update_one(doc! { "_id": id, "status": "new" }, update)
            .into_future()
            .instrument(span)
            .await
            .map_err(mongo_error)?;
        tracing::info!(
            order = id,
            price,
            updated = result.modified_count,
            "order saved to MongoDB"
        );
        Ok(json!({ "updated": result.modified_count }))
    }
}

pub async fn run() -> Result<(), AnyError> {
    let name = env("HOSTNAME", "worker".to_owned());
    let registry = Registry::new();
    let running = IntGaugeVec::new(
        Opts::new("demo_worker_running", "Blocks this worker is running"),
        &["worker", "block"],
    )?;
    let executed = IntCounterVec::new(
        Opts::new("demo_worker_executed_total", "Blocks this worker finished"),
        &["worker", "block", "result"],
    )?;
    registry.register(Box::new(running.clone()))?;
    registry.register(Box::new(executed.clone()))?;

    let handler = Arc::new(Orders {
        name: name.clone(),
        orders: crate::orders().await?,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?,
        api_url: env("API_URL", "http://localhost:9100/quote".to_owned()),
        running,
        executed,
    });
    let client = crate::orchestrator()?;
    for (queue, slots) in [
        (READ_QUEUE, env("READ_SLOTS", 50)),
        (API_QUEUE, env("API_SLOTS", 100)),
        (WRITE_QUEUE, env("WRITE_SLOTS", 50)),
    ] {
        let config = WorkerConfig {
            worker_id: format!("{name}-{queue}"),
            concurrency: slots,
            ..WorkerConfig::new(queue)
        };
        let worker = Worker::new(client.clone(), config);
        tokio::spawn(worker.run(Arc::clone(&handler), std::future::pending()));
    }

    let app = Router::new().route(
        "/metrics",
        get(move || async move {
            TextEncoder::new()
                .encode_to_string(&registry.gather())
                .unwrap_or_default()
        }),
    );
    let listener = tokio::net::TcpListener::bind("0.0.0.0:9100").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
