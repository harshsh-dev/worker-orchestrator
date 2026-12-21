//! The LMS's API. A change only starts a workflow and answers `202` with its id; with
//! `?wait=true` it answers once the workflow is finished.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use futures::TryStreamExt;
use mongodb::IndexModel;
use mongodb::bson::{Document, doc};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::Instrument;
use wo_sdk::{
    BlockSpec, Client, ClientError, QueueConfig, Step, SubmitRequest, TaskId, TaskState, TaskView,
};

use crate::{
    AnyError, CBS_QUEUE, COMMIT_QUEUE, Change, LIEN_QUEUE, LienDb, Operation, PREPARE_QUEUE,
    continue_trace, env, now_ms,
};

const MAX_AMOUNT: i64 = 1_000_000_000_000;

struct Lms {
    client: Client,
    db: LienDb,
}

type Answer = (StatusCode, Json<Value>);

#[derive(Deserialize)]
struct NewLien {
    #[serde(rename = "type")]
    lien_type: i32,
    amount: i64,
}

#[derive(Deserialize)]
struct LienChange {
    #[serde(rename = "type")]
    lien_type: Option<i32>,
    amount: Option<i64>,
}

#[derive(Deserialize)]
struct Wait {
    #[serde(default)]
    wait: bool,
}

pub async fn run() -> Result<(), AnyError> {
    let client = crate::orchestrator()?;
    configure_queues(&client).await?;
    let db = LienDb::connect().await?;
    db.liens
        .create_index(IndexModel::builder().keys(doc! { "account": 1 }).build())
        .await?;
    let app = Router::new()
        .route("/accounts/{account}/liens", post(create).get(liens))
        .route(
            "/accounts/{account}/liens/{lien}",
            put(modify).delete(delete),
        )
        .route("/accounts/{account}/aggregate", get(aggregate))
        .route("/operations/{id}", get(operation))
        .with_state(Arc::new(Lms { client, db }));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8090").await?;
    tracing::info!("lien management system listening on :8090");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn configure_queues(client: &Client) -> Result<(), AnyError> {
    for (queue, limit) in [
        (LIEN_QUEUE, 1_000),
        (PREPARE_QUEUE, env("PREPARE_LIMIT", 100)),
        (CBS_QUEUE, env("CBS_LIMIT", 200)),
        (COMMIT_QUEUE, env("COMMIT_LIMIT", 100)),
    ] {
        let config = QueueConfig {
            max_running: limit,
            max_per_key: 1,
            lease_ms: 10_000,
            // An outage must not end an operation half-way: it is tried again until the
            // CBS or the database answers. Only a definite "no" fails it.
            max_attempts: 1_000,
            retry_backoff_ms: 200,
        };
        let mut tries = 0;
        while let Err(err) = client.configure_queue(queue, &config).await {
            tries += 1;
            if tries > 60 {
                return Err(err.into());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    Ok(())
}

fn error(status: StatusCode, message: impl Into<String>) -> Answer {
    (status, Json(json!({ "error": message.into() })))
}

fn orchestrator_error(err: &ClientError) -> Answer {
    match err {
        ClientError::Api {
            status, message, ..
        } if status.is_client_error() => error(*status, message.clone()),
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not confirmed, send it again with the same Idempotency-Key: {err}"),
        ),
    }
}

fn check(lien_type: Option<i32>, amount: Option<i64>) -> Result<(), Answer> {
    let bad = |message| Err(error(StatusCode::BAD_REQUEST, message));
    if lien_type.is_some_and(|t| !(1..=10).contains(&t)) {
        return bad("type must be 1 to 10");
    }
    if amount.is_some_and(|a| !(1..=MAX_AMOUNT).contains(&a)) {
        return bad("amount must be positive and at most 1000000000000");
    }
    Ok(())
}

async fn create(
    State(lms): State<Arc<Lms>>,
    Path(account): Path<String>,
    Query(wait): Query<Wait>,
    headers: HeaderMap,
    Json(body): Json<NewLien>,
) -> Answer {
    if let Err(answer) = check(Some(body.lien_type), Some(body.amount)) {
        return answer;
    }
    let change = Change::Create {
        lien_type: body.lien_type,
        amount: body.amount,
    };
    start(&lms, account, change, &headers, wait.wait).await
}

async fn modify(
    State(lms): State<Arc<Lms>>,
    Path((account, lien_id)): Path<(String, String)>,
    Query(wait): Query<Wait>,
    headers: HeaderMap,
    Json(body): Json<LienChange>,
) -> Answer {
    if let Err(answer) = check(body.lien_type, body.amount) {
        return answer;
    }
    if body.lien_type.is_none() && body.amount.is_none() {
        return error(StatusCode::BAD_REQUEST, "give a new type or amount");
    }
    let change = Change::Modify {
        lien_id,
        lien_type: body.lien_type,
        amount: body.amount,
    };
    start(&lms, account, change, &headers, wait.wait).await
}

async fn delete(
    State(lms): State<Arc<Lms>>,
    Path((account, lien_id)): Path<(String, String)>,
    Query(wait): Query<Wait>,
    headers: HeaderMap,
) -> Answer {
    start(
        &lms,
        account,
        Change::Delete { lien_id },
        &headers,
        wait.wait,
    )
    .await
}

/// The three blocks, each on its own queue so each has its own limit.
fn plan() -> Step {
    Step::sequence(
        [
            ("prepare", PREPARE_QUEUE),
            ("apply-cbs", CBS_QUEUE),
            ("commit", COMMIT_QUEUE),
        ]
        .map(|(name, queue)| {
            Step::Block(BlockSpec {
                name: name.into(),
                queue: Some(queue.into()),
                ..BlockSpec::default()
            })
        }),
    )
}

async fn start(
    lms: &Lms,
    account: String,
    change: Change,
    headers: &HeaderMap,
    wait: bool,
) -> Answer {
    let kind = change.kind();
    let span = tracing::info_span!("LMS lien", otel.kind = "server", kind, account = %account);
    continue_trace(&span, headers);
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let lien_id = match &change {
        Change::Create { .. } => None,
        Change::Modify { lien_id, .. } | Change::Delete { lien_id } => Some(lien_id.clone()),
    };
    let operation = Operation {
        account: account.clone(),
        accepted_at: now_ms(),
        change,
    };
    let request = SubmitRequest {
        queue: LIEN_QUEUE.into(),
        payload: serde_json::to_value(operation).unwrap_or_default(),
        // One account, one operation at a time, in arrival order.
        concurrency_key: Some(account),
        idempotency_key,
        plan: Some(plan()),
        ..SubmitRequest::default()
    };
    async move {
        let sent = if wait {
            let limit = Duration::from_secs(25);
            lms.client.submit_and_wait(&request, limit).await
        } else {
            lms.client.submit(&request).await
        };
        match sent {
            Ok(view) => {
                let status = match view.state {
                    TaskState::Succeeded => StatusCode::OK,
                    s if s.is_terminal() => StatusCode::UNPROCESSABLE_ENTITY,
                    _ => StatusCode::ACCEPTED,
                };
                let mut body = describe(&view);
                body["lien_id"] = lien_id.unwrap_or_else(|| view.id.to_string()).into();
                (status, Json(body))
            }
            Err(err) => orchestrator_error(&err),
        }
    }
    .instrument(span)
    .await
}

fn describe(view: &TaskView) -> Value {
    let blocks = view.blocks.as_deref().unwrap_or_default();
    json!({
        "operation_id": view.id,
        "state": view.state,
        "error": blocks.iter().find_map(|b| b.error.as_ref()).or(view.error.as_ref()),
        "result": blocks.last().and_then(|b| b.result.as_ref()),
    })
}

async fn operation(State(lms): State<Arc<Lms>>, Path(id): Path<TaskId>) -> Answer {
    match lms.client.get(id).await {
        Ok(view) => (StatusCode::OK, Json(describe(&view))),
        Err(err) => orchestrator_error(&err),
    }
}

fn database_error(err: &mongodb::error::Error) -> Answer {
    tracing::warn!(%err, "database error");
    error(StatusCode::SERVICE_UNAVAILABLE, "database error")
}

async fn liens(State(lms): State<Arc<Lms>>, Path(account): Path<String>) -> Answer {
    let found: Result<Vec<Document>, _> = async {
        let cursor = lms.db.liens.find(doc! { "account": &account }).await?;
        cursor.try_collect().await
    }
    .await;
    match found {
        Ok(liens) => {
            let liens: Vec<Value> = liens
                .iter()
                .map(|l| {
                    json!({
                        "lien_id": l.get_str("_id").unwrap_or_default(),
                        "type": l.get_i32("type").unwrap_or_default(),
                        "amount": l.get_i64("amount").unwrap_or_default(),
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!({ "liens": liens })))
        }
        Err(err) => database_error(&err),
    }
}

async fn aggregate(State(lms): State<Arc<Lms>>, Path(account): Path<String>) -> Answer {
    match lms.db.aggregated.find_one(doc! { "_id": &account }).await {
        Ok(found) => {
            let a = found.unwrap_or_default();
            (
                StatusCode::OK,
                Json(json!({
                    "account": account,
                    "amount": a.get_i64("amount").unwrap_or_default(),
                    "liens": a.get_i64("liens").unwrap_or_default(),
                })),
            )
        }
        Err(err) => database_error(&err),
    }
}
