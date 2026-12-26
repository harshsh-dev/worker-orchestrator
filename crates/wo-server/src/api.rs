//! HTTP/JSON API, version 1.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::oneshot;
use tracing::{Instrument, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use wo_core::{
    Error, LeasedTask, Outcome, QueueAction, QueueConfig, QueueStats, SubmitRequest, TaskId,
    TaskState, TaskView,
};
use wo_store::{AuditQuery, DeadLetterEntry, DeadLetterQuery};

use crate::history;
use crate::state::{AppState, NotDurable};

/// Longest a single long-poll or synchronous wait may block.
const MAX_WAIT: Duration = Duration::from_secs(30);

pub fn router(state: Arc<AppState>) -> Router {
    router_with_token(state, None)
}

/// With a token, every `/v1` request must send it as `Authorization: Bearer <token>`.
/// `/healthz` and `/metrics` stay open for probes and Prometheus.
pub fn router_with_token(state: Arc<AppState>, token: Option<String>) -> Router {
    let token: Option<Arc<str>> = token.map(Into::into);
    Router::new()
        .route("/v1/queues", get(list_queues))
        .route("/v1/queues/{name}", put(configure_queue).get(get_queue))
        .route("/v1/tasks", post(submit))
        .route(
            "/v1/tasks:batch",
            post(submit_batch).layer(axum::extract::DefaultBodyLimit::max(BATCH_BODY_LIMIT)),
        )
        .route("/v1/tasks/{id}", get(get_task))
        .route("/v1/tasks/{id}/cancel", post(cancel))
        .route("/v1/tasks/{id}/heartbeat", post(heartbeat))
        .route("/v1/tasks/{id}/complete", post(complete))
        .route("/v1/tasks/{id}/checkpoint", post(checkpoint))
        .route("/v1/tasks/{id}/sleep", post(sleep))
        .route(
            "/v1/tasks/{id}/spawn",
            post(spawn).layer(axum::extract::DefaultBodyLimit::max(BATCH_BODY_LIMIT)),
        )
        .route("/v1/tasks/{id}/await", post(await_children))
        .route("/v1/tasks/{id}/children", get(children))
        .route("/v1/tasks/{id}/replay", post(replay))
        .route("/v1/tasks/{id}/lineage", get(lineage))
        .route("/v1/queues/{name}/failed", get(list_failed))
        .route("/v1/queues/{name}/pause", post(pause_queue))
        .route("/v1/queues/{name}/drain", post(drain_queue))
        .route("/v1/queues/{name}/resume", post(resume_queue))
        .route("/v1/audit", get(audit_log))
        .route("/v1/queues/{name}/failed:replay", post(replay_failed))
        .route("/v1/workers/poll", post(poll))
        .route_layer(middleware::from_fn(trace_requests))
        .route_layer(middleware::from_fn(move |req, next| {
            require_token(token.clone(), req, next)
        }))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_leader,
        ))
        .route("/metrics", get(metrics))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state)
}

/// Answer of an orchestrator that does not lead: a standby, or a leader whose lease lapsed
/// or that was replaced. Clients retry, at another address if they know one.
pub fn not_leader() -> Response {
    let body = serde_json::json!({ "error": {
        "code": "not_leader",
        "message": "this orchestrator does not lead; retry, or use another address",
    }});
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}

async fn require_leader(State(st): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    if st.is_serving() {
        next.run(req).await
    } else {
        not_leader()
    }
}

/// Ready while this orchestrator leads; for load balancers and Kubernetes readiness probes.
async fn readyz(State(st): State<Arc<AppState>>) -> (StatusCode, &'static str) {
    if st.is_serving() {
        (StatusCode::OK, "leader")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not leader")
    }
}

async fn healthz(State(st): State<Arc<AppState>>) -> (StatusCode, String) {
    match st.stop_reason() {
        Some(why) => (StatusCode::SERVICE_UNAVAILABLE, why),
        None => (StatusCode::OK, "ok".into()),
    }
}

/// Refuses requests without the token, before their body is read.
async fn require_token(token: Option<Arc<str>>, req: Request, next: Next) -> Response {
    if let Some(token) = token {
        let sent = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "));
        // Constant time, so response times do not reveal how much of a guess was right.
        if !sent.is_some_and(|sent| bool::from(sent.ct_eq(token.as_bytes()))) {
            let body = serde_json::json!({ "error": {
                "code": "unauthorized", "message": "missing or wrong API token",
            } });
            return (StatusCode::UNAUTHORIZED, Json(body)).into_response();
        }
    }
    next.run(req).await
}

/// Starts a server span per request, continuing the caller's trace from its `traceparent`.
async fn trace_requests(req: Request, next: Next) -> Response {
    let parent = wo_telemetry::context_from_headers(
        req.headers()
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str(), v))),
    );
    let route = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or_else(|| req.uri().path().to_owned(), |p| p.as_str().to_owned());
    let span = tracing::info_span!(
        "http.request",
        otel.name = format!("{} {}", req.method(), route),
        otel.kind = "server",
        http.request.method = %req.method(),
        http.route = %route,
        http.response.status_code = field::Empty,
        workflow.id = field::Empty,
    );
    if let Err(err) = span.set_parent(parent) {
        tracing::debug!(?err, "could not set trace parent");
    }
    async move {
        let response = next.run(req).await;
        tracing::Span::current().record("http.response.status_code", response.status().as_u16());
        response
    }
    .instrument(span)
    .await
}

/// Maps domain and infrastructure errors to HTTP responses.
pub enum ApiError {
    Domain(Error),
    /// Only a task that failed for good can be replayed.
    NotFailed(TaskId, TaskState),
    /// The task failed, but its dead letter is gone or was never kept.
    NoDeadLetter(TaskId),
    /// Applied in memory but not yet committed to the store; safe to retry with the
    /// same idempotency key.
    NotDurable,
}

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self::Domain(e)
    }
}

impl From<NotDurable> for ApiError {
    fn from(_: NotDurable) -> Self {
        Self::NotDurable
    }
}

/// HTTP status and error code of a scheduler error.
fn status_of(e: &Error) -> (StatusCode, &'static str) {
    match e {
        Error::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
        Error::LeaseLost(_) => (StatusCode::CONFLICT, "lease_lost"),
        Error::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
        Error::Overloaded(_) => (StatusCode::TOO_MANY_REQUESTS, "overloaded"),
        // Not a refusal of the task: relays and bridges keep it and send it again later.
        Error::QueueClosed(_) => (StatusCode::SERVICE_UNAVAILABLE, "queue_closed"),
    }
}

impl ApiError {
    /// HTTP status, error code and message.
    fn parts(&self) -> (StatusCode, &'static str, String) {
        match self {
            Self::Domain(e) => {
                let (status, code) = status_of(e);
                (status, code, e.to_string())
            }
            Self::NotFailed(id, state) => (
                StatusCode::CONFLICT,
                "not_failed",
                format!("task {id} is {state:?}; only failed tasks can be replayed"),
            ),
            Self::NoDeadLetter(id) => (
                StatusCode::CONFLICT,
                "no_dead_letter",
                format!(
                    "task {id} failed, but its dead letter was purged or never kept (it failed \
                     before this version); submit it again instead"
                ),
            ),
            Self::NotDurable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "store_unavailable",
                "the change was not confirmed by the store in time; retry with the same idempotency key"
                    .to_owned(),
            ),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.parts();
        let body = serde_json::json!({ "error": { "code": code, "message": message } });
        (status, Json(body)).into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

async fn list_queues(State(st): State<Arc<AppState>>) -> Json<Vec<QueueStats>> {
    Json(st.run(|inner, _| inner.sched.queue_stats()))
}

async fn get_queue(
    State(st): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> ApiResult<Json<QueueConfig>> {
    st.run(|inner, _| inner.sched.queue_config(&name).cloned())
        .map(Json)
        .ok_or_else(|| ApiError::Domain(Error::Invalid(format!("queue {name} does not exist"))))
}

async fn configure_queue(
    State(st): State<Arc<AppState>>,
    Path(name): Path<String>,
    Json(config): Json<QueueConfig>,
) -> ApiResult<Json<QueueConfig>> {
    let config = st
        .run_durable(|inner, _| -> Result<_, Error> {
            inner.sched.configure_queue(&name, config)?;
            Ok(inner.sched.queue_config(&name).cloned().unwrap_or_default())
        })
        .await??;
    tracing::info!(queue = %name, ?config, "queue configured");
    Ok(Json(config))
}

/// Who acts on a queue, and why. `actor` may also come as the `X-Actor` header.
#[derive(Deserialize, Default)]
struct ControlBody {
    actor: Option<String>,
    reason: Option<String>,
    /// For `pause`: also refuse new tasks.
    #[serde(default)]
    reject_submits: bool,
}

const MAX_ACTOR_LEN: usize = 200;
const MAX_REASON_LEN: usize = 2_000;

async fn pause_queue(
    st: State<Arc<AppState>>,
    name: Path<String>,
    headers: header::HeaderMap,
    body: Json<ControlBody>,
) -> ApiResult<Json<QueueConfig>> {
    control_queue(st, name, headers, body, QueueAction::Pause).await
}

async fn drain_queue(
    st: State<Arc<AppState>>,
    name: Path<String>,
    headers: header::HeaderMap,
    body: Json<ControlBody>,
) -> ApiResult<Json<QueueConfig>> {
    control_queue(st, name, headers, body, QueueAction::Drain).await
}

async fn resume_queue(
    st: State<Arc<AppState>>,
    name: Path<String>,
    headers: header::HeaderMap,
    body: Json<ControlBody>,
) -> ApiResult<Json<QueueConfig>> {
    control_queue(st, name, headers, body, QueueAction::Resume).await
}

/// Applies an operator action to a queue, with its audit entry, once both are committed.
async fn control_queue(
    State(st): State<Arc<AppState>>,
    Path(name): Path<String>,
    headers: header::HeaderMap,
    Json(body): Json<ControlBody>,
    action: QueueAction,
) -> ApiResult<Json<QueueConfig>> {
    let actor = body
        .actor
        .or_else(|| {
            headers
                .get("x-actor")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        })
        .map(|a| a.trim().to_owned())
        .filter(|a| !a.is_empty())
        .ok_or_else(|| {
            invalid("say who acts: \"actor\" in the body or the X-Actor header".into())
        })?;
    if actor.len() > MAX_ACTOR_LEN {
        return Err(invalid(format!(
            "actor is longer than {MAX_ACTOR_LEN} bytes"
        )));
    }
    if body
        .reason
        .as_ref()
        .is_some_and(|r| r.len() > MAX_REASON_LEN)
    {
        return Err(invalid(format!(
            "reason is longer than {MAX_REASON_LEN} bytes"
        )));
    }
    let reject = body.reject_submits;
    if reject && action != QueueAction::Pause {
        return Err(invalid("reject_submits goes with pause only".into()));
    }
    let reason = body.reason;
    let config = st
        .run_durable(|inner, now| {
            inner
                .sched
                .control_queue(&name, action, reject, &actor, reason, now)
        })
        .await??;
    tracing::warn!(queue = %name, %actor, action = action.as_str(), "queue control applied");
    Ok(Json(config))
}

#[derive(Deserialize)]
struct AuditParams {
    queue: Option<String>,
    /// `next` of the previous page.
    before: Option<u64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct AuditView {
    id: u64,
    #[serde(flatten)]
    entry: wo_core::AuditEntry,
}

#[derive(Serialize)]
struct AuditPage {
    entries: Vec<AuditView>,
    /// Pass as `before` for the next (older) page; absent on the last one.
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<u64>,
}

/// Operator actions on queues, newest first.
async fn audit_log(
    State(st): State<Arc<AppState>>,
    Query(q): Query<AuditParams>,
) -> ApiResult<Json<AuditPage>> {
    let limit = q.limit.unwrap_or(DEFAULT_DEAD_PAGE);
    if limit == 0 || limit > MAX_DEAD_PAGE {
        return Err(invalid(format!("limit must be 1 to {MAX_DEAD_PAGE}")));
    }
    let records = st
        .audit_log(AuditQuery {
            queue: q.queue,
            before: q.before,
            limit,
        })
        .await?;
    let next = (records.len() == limit)
        .then(|| records.last().map(|r| r.id))
        .flatten();
    Ok(Json(AuditPage {
        entries: records
            .into_iter()
            .map(|r| AuditView {
                id: r.id,
                entry: r.entry,
            })
            .collect(),
        next,
    }))
}

#[derive(Deserialize)]
struct SubmitBody {
    #[serde(flatten)]
    request: SubmitRequest,
    /// Wait up to this long for the task to finish before answering (synchronous mode).
    #[serde(default)]
    wait_ms: Option<u64>,
}

/// Tasks in one batch submit at most.
const MAX_BATCH: usize = 1_000;
/// Size of a batch request at most: 1,000 payloads of 16 KB.
const BATCH_BODY_LIMIT: usize = 16 * 1024 * 1024;

#[derive(Deserialize)]
struct BatchBody {
    tasks: Vec<SubmitRequest>,
}

#[derive(Serialize)]
struct BatchResponse {
    /// One per submitted task, in order.
    results: Vec<BatchItem>,
}

/// Outcome of one task of a batch: `201` created, `200` its idempotency key matched an
/// existing task (returned instead), or an error status with `error`.
#[derive(Serialize)]
struct BatchItem {
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    task: Option<TaskView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<serde_json::Value>,
}

impl BatchItem {
    fn task(task: TaskView, created: bool) -> Self {
        Self {
            status: if created { 201 } else { 200 },
            task: Some(task),
            created: Some(created),
            error: None,
        }
    }

    fn error(e: &Error) -> Self {
        let (status, code) = status_of(e);
        Self {
            status: status.as_u16(),
            task: None,
            created: None,
            error: Some(serde_json::json!({ "code": code, "message": e.to_string() })),
        }
    }
}

/// Submits up to 1,000 tasks at once. Each is accepted or refused on its own (see
/// [`BatchItem`]); all accepted ones are committed together before the answer. If that
/// commit is not confirmed, the whole batch answers 503 and can be sent again: with
/// idempotency keys, nothing is created twice.
async fn submit_batch(
    State(st): State<Arc<AppState>>,
    Json(body): Json<BatchBody>,
) -> ApiResult<Json<BatchResponse>> {
    let mut requests = body.tasks;
    if requests.is_empty() || requests.len() > MAX_BATCH {
        return Err(Error::Invalid(format!(
            "a batch holds 1 to {MAX_BATCH} tasks, not {}",
            requests.len()
        ))
        .into());
    }
    let trace = wo_telemetry::current_traceparent();
    for r in &mut requests {
        if r.trace_context.is_none() {
            r.trace_context.clone_from(&trace);
        }
    }
    // Keys only the store holds, looked up together (the lookups share queries).
    let mut found: Vec<Option<TaskView>> = vec![None; requests.len()];
    let mut lookups = tokio::task::JoinSet::new();
    for (i, r) in requests.iter().enumerate() {
        if let Some(key) = &r.idempotency_key {
            let (st, queue, key) = (Arc::clone(&st), r.queue.clone(), key.clone());
            let (graph, archived) = (r.plan.is_some(), r.idempotency_ttl_ms != Some(0));
            lookups.spawn(async move { (i, st.stored_key(&queue, &key, graph, archived).await) });
        }
    }
    while let Some(done) = lookups.join_next().await {
        let (i, task) = done.map_err(|_| ApiError::NotDurable)?;
        if let Some(slot) = found.get_mut(i) {
            *slot = task?;
        }
    }
    let results = st
        .run_durable(|inner, now| {
            requests
                .into_iter()
                .zip(found)
                .map(|(request, found)| {
                    if let Some(task) = found {
                        return BatchItem::task(task, false);
                    }
                    let label = request.idempotency_key.clone();
                    match inner.sched.submit(request, now) {
                        Ok((task, created)) => {
                            if created {
                                history::submitted(&task, label.as_deref());
                            }
                            BatchItem::task(task, created)
                        }
                        Err(e) => BatchItem::error(&e),
                    }
                })
                .collect()
        })
        .await?;
    Ok(Json(BatchResponse { results }))
}

#[derive(Serialize)]
struct SubmitResponse {
    #[serde(flatten)]
    task: TaskView,
    /// False when an idempotency key matched an existing task.
    created: bool,
}

async fn submit(
    State(st): State<Arc<AppState>>,
    Json(body): Json<SubmitBody>,
) -> ApiResult<(StatusCode, Json<SubmitResponse>)> {
    let mut request = body.request;
    if request.trace_context.is_none() {
        // Workers continue the trace of this request.
        request.trace_context = wo_telemetry::current_traceparent();
    }
    let wait = body
        .wait_ms
        .map(|ms| Duration::from_millis(ms).min(MAX_WAIT));
    let (task, created, rx) = submit_request(&st, request, wait.is_some()).await?;

    let task = match (rx, wait) {
        (Some(rx), Some(wait)) => match tokio::time::timeout(wait, rx).await {
            Ok(Ok(done)) => done,
            _ => {
                let id = task.id;
                st.run(|inner, _| {
                    inner.unwatch_closed(id);
                    inner.sched.get(id)
                })
                .unwrap_or(task)
            }
        },
        _ => task,
    };
    let status = if task.state.is_terminal() || wait.is_none() {
        if created && wait.is_none() {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        }
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(SubmitResponse { task, created })))
}

/// Submits one task and waits until it is committed. With `watch`, also returns a receiver
/// for its end, registered before anything can finish it.
async fn submit_request(
    st: &AppState,
    request: SubmitRequest,
    watch: bool,
) -> ApiResult<(TaskView, bool, Option<oneshot::Receiver<TaskView>>)> {
    // A key whose task was already removed returns that task's outcome instead of running it again.
    // With a TTL of 0 the key only protects retries, so only tasks still kept count.
    if let Some(key) = &request.idempotency_key
        && let Some(task) = st
            .stored_key(
                &request.queue,
                key,
                request.plan.is_some(),
                request.idempotency_ttl_ms != Some(0),
            )
            .await?
    {
        tracing::Span::current().record("workflow.id", field::display(task.id));
        return Ok((task, false, None));
    }
    let (task, created, rx) = st
        .run_durable(|inner, now| -> Result<_, Error> {
            let label = request.idempotency_key.clone();
            let (task, created) = inner.sched.submit(request, now)?;
            if created {
                history::submitted(&task, label.as_deref());
            }
            let rx = (watch && !task.state.is_terminal()).then(|| inner.watch(task.id));
            Ok((task, created, rx))
        })
        .await??;
    // Lets the trace be found by workflow id.
    tracing::Span::current().record("workflow.id", field::display(task.id));
    Ok((task, created, rx))
}

/// Most dead letters listed, or replayed in bulk, per request.
const MAX_DEAD_PAGE: usize = 1_000;
const DEFAULT_DEAD_PAGE: usize = 100;

/// A dead letter as the API shows it: how the task failed, what it was submitted with, and
/// its replays.
#[derive(Serialize)]
struct DeadLetterView {
    #[serde(flatten)]
    letter: wo_core::DeadLetter,
    /// Tasks replayed from it, oldest first.
    replays: Vec<TaskId>,
    /// The task it was replayed from, if it is a replay.
    #[serde(skip_serializing_if = "Option::is_none")]
    replay_of: Option<TaskId>,
}

impl From<DeadLetterEntry> for DeadLetterView {
    fn from(e: DeadLetterEntry) -> Self {
        Self {
            letter: e.letter,
            replays: e.replays,
            replay_of: e.replay_of,
        }
    }
}

/// Which dead letters of a queue: failed in `[since_ms, until_ms)`, with an error containing
/// `error` (case ignored), replayed or not.
#[derive(Deserialize, Default)]
struct DeadFilter {
    since_ms: Option<u64>,
    until_ms: Option<u64>,
    error: Option<String>,
    replayed: Option<bool>,
}

impl DeadFilter {
    fn query(
        self,
        queue: String,
        after: Option<(u64, TaskId)>,
        limit: Option<usize>,
    ) -> ApiResult<DeadLetterQuery> {
        let limit = limit.unwrap_or(DEFAULT_DEAD_PAGE);
        if limit == 0 || limit > MAX_DEAD_PAGE {
            return Err(invalid(format!("limit must be 1 to {MAX_DEAD_PAGE}")));
        }
        Ok(DeadLetterQuery {
            queue,
            since_ms: self.since_ms,
            until_ms: self.until_ms,
            error: self.error,
            replayed: self.replayed,
            after,
            limit,
        })
    }
}

fn invalid(message: String) -> ApiError {
    ApiError::Domain(Error::Invalid(message))
}

/// Query of `list_failed`. Not flattened from `DeadFilter`: query strings lose their
/// types through `serde(flatten)`.
#[derive(Deserialize)]
struct ListFailed {
    since_ms: Option<u64>,
    until_ms: Option<u64>,
    error: Option<String>,
    replayed: Option<bool>,
    /// `next` of the previous page.
    after: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct FailedPage {
    tasks: Vec<DeadLetterView>,
    /// Pass as `after` for the next page; absent on the last one.
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<String>,
}

fn cursor_of(e: &DeadLetterEntry) -> String {
    format!("{}.{}", e.letter.failed_at_ms, e.letter.id)
}

fn parse_cursor(s: &str) -> ApiResult<(u64, TaskId)> {
    s.split_once('.')
        .and_then(|(ms, id)| Some((ms.parse().ok()?, id.parse().ok()?)))
        .ok_or_else(|| invalid(format!("after {s:?} is not a cursor this API returned")))
}

/// Tasks of a queue that failed for good, oldest failure first (in the same millisecond, by id).
async fn list_failed(
    State(st): State<Arc<AppState>>,
    Path(queue): Path<String>,
    Query(q): Query<ListFailed>,
) -> ApiResult<Json<FailedPage>> {
    let after = q.after.as_deref().map(parse_cursor).transpose()?;
    let filter = DeadFilter {
        since_ms: q.since_ms,
        until_ms: q.until_ms,
        error: q.error,
        replayed: q.replayed,
    };
    let query = filter.query(queue, after, q.limit)?;
    let limit = query.limit;
    let entries = st.dead_letters(query).await?;
    let next = (entries.len() == limit)
        .then(|| entries.last().map(cursor_of))
        .flatten();
    Ok(Json(FailedPage {
        tasks: entries.into_iter().map(Into::into).collect(),
        next,
    }))
}

/// The dead letter of a task, or why there is none.
async fn dead_letter_of(st: &AppState, id: TaskId) -> ApiResult<DeadLetterEntry> {
    if let Some(e) = st.dead_letter(id).await? {
        return Ok(e);
    }
    let view = match st.run(|inner, _| inner.sched.get(id)) {
        Some(v) => Some(v),
        None => st.stored_view(id).await?,
    };
    Err(match view {
        Some(v) if v.state == TaskState::Failed => ApiError::NoDeadLetter(id),
        Some(v) => ApiError::NotFailed(id, v.state),
        None => ApiError::Domain(Error::NotFound(id)),
    })
}

/// The idempotency key of the next replay of `e`: numbered after the replays already made,
/// so a retried replay finds the task it made instead of making another.
fn replay_key(e: &DeadLetterEntry) -> String {
    let base = e
        .letter
        .request
        .idempotency_key
        .clone()
        .unwrap_or_else(|| e.letter.id.to_string());
    format!("{base}:replay:{}", e.replays.len() + 1)
}

/// Submits a dead letter again and records the lineage.
async fn replay_entry(st: &AppState, e: &DeadLetterEntry) -> ApiResult<(TaskView, bool)> {
    let mut request = e.letter.request.clone();
    request.idempotency_key = Some(replay_key(e));
    if request.idempotency_ttl_ms == Some(0) {
        // The key must outlive a retry of the replay.
        request.idempotency_ttl_ms = None;
    }
    // The replay belongs to the trace of this request, if there is one.
    request.trace_context = wo_telemetry::current_traceparent().or(request.trace_context);
    let (task, created, _) = submit_request(st, request, false).await?;
    st.record_replay(e.letter.id, task.id).await?;
    Ok((task, created))
}

#[derive(Serialize)]
struct ReplayResponse {
    #[serde(flatten)]
    task: TaskView,
    created: bool,
    replay_of: TaskId,
}

/// Runs a failed task again as a new task, from the same payload and plan.
async fn replay(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
) -> ApiResult<(StatusCode, Json<ReplayResponse>)> {
    let entry = dead_letter_of(&st, id).await?;
    let (task, created) = replay_entry(&st, &entry).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(ReplayResponse {
            task,
            created,
            replay_of: id,
        }),
    ))
}

#[derive(Serialize)]
struct Lineage {
    id: TaskId,
    /// The failed task this one was replayed from.
    #[serde(skip_serializing_if = "Option::is_none")]
    replay_of: Option<TaskId>,
    /// Tasks replayed from this one (if it failed), oldest first.
    replays: Vec<TaskId>,
}

/// Where a task comes from and what was replayed from it.
async fn lineage(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
) -> ApiResult<Json<Lineage>> {
    let (replay_of, replays) = match dead_letter_of(&st, id).await {
        Ok(e) => (e.replay_of, e.replays),
        Err(ApiError::NotFailed(..) | ApiError::NoDeadLetter(_)) => {
            (st.replay_of(id).await?, Vec::new())
        }
        Err(err) => return Err(err),
    };
    Ok(Json(Lineage {
        id,
        replay_of,
        replays,
    }))
}

#[derive(Deserialize)]
struct BulkReplay {
    #[serde(flatten)]
    filter: DeadFilter,
    limit: Option<usize>,
    /// Only list what would be replayed.
    #[serde(default)]
    dry_run: bool,
}

#[derive(Serialize)]
struct BulkReplayItem {
    original: TaskId,
    /// Idempotency key of the replay.
    key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task: Option<TaskView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<ErrorBody>,
}

#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
}

#[derive(Serialize)]
struct BulkReplayResponse {
    dry_run: bool,
    results: Vec<BulkReplayItem>,
}

/// Replays the failed tasks of a queue that match a filter, oldest first. Unless the filter
/// says `"replayed": true` (or `null`), only those never replayed, so a repeated call goes
/// on where the last one stopped.
async fn replay_failed(
    State(st): State<Arc<AppState>>,
    Path(queue): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<Json<BulkReplayResponse>> {
    let replayed_given = body.get("replayed").is_some();
    let BulkReplay {
        mut filter,
        limit,
        dry_run,
    } = serde_json::from_value(body).map_err(|e| invalid(e.to_string()))?;
    if !replayed_given {
        filter.replayed = Some(false);
    }
    let entries = st.dead_letters(filter.query(queue, None, limit)?).await?;
    if dry_run {
        let results = entries
            .iter()
            .map(|e| BulkReplayItem {
                original: e.letter.id,
                key: replay_key(e),
                status: None,
                task: None,
                error: None,
            })
            .collect();
        return Ok(Json(BulkReplayResponse { dry_run, results }));
    }
    // Concurrent, so their commits are grouped.
    let mut runs = tokio::task::JoinSet::new();
    for (i, e) in entries.into_iter().enumerate() {
        let st = Arc::clone(&st);
        runs.spawn(async move {
            let key = replay_key(&e);
            let item = match replay_entry(&st, &e).await {
                Ok((task, created)) => BulkReplayItem {
                    original: e.letter.id,
                    key,
                    status: Some(if created { 201 } else { 200 }),
                    task: Some(task),
                    error: None,
                },
                Err(err) => {
                    let (status, code, message) = err.parts();
                    BulkReplayItem {
                        original: e.letter.id,
                        key,
                        status: Some(status.as_u16()),
                        task: None,
                        error: Some(ErrorBody { code, message }),
                    }
                }
            };
            (i, item)
        });
    }
    let mut results: Vec<(usize, BulkReplayItem)> = runs.join_all().await;
    results.sort_by_key(|(i, _)| *i);
    let results = results.into_iter().map(|(_, item)| item).collect();
    Ok(Json(BulkReplayResponse { dry_run, results }))
}

async fn get_task(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
) -> ApiResult<Json<TaskView>> {
    if let Some(view) = st.run(|inner, _| inner.sched.get(id)) {
        return Ok(Json(view));
    }
    // Waiting in the store, not in memory.
    st.stored_view(id)
        .await?
        .map(Json)
        .ok_or(ApiError::Domain(Error::NotFound(id)))
}

async fn cancel(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
) -> ApiResult<Json<TaskView>> {
    match st
        .run_durable(|inner, now| inner.sched.cancel(id, now))
        .await?
    {
        Err(Error::NotFound(_)) => {
            // Waiting in the store: load it, then cancel it.
            let item = st.claim(id).await?.ok_or(Error::NotFound(id))?;
            Ok(Json(
                st.run_durable(|inner, now| {
                    inner.sched.page_in_one(item, now);
                    inner.sched.cancel(id, now)
                })
                .await??,
            ))
        }
        done => Ok(Json(done?)),
    }
}

#[derive(Deserialize)]
struct LeaseBody {
    lease_token: u64,
}

#[derive(Serialize)]
struct HeartbeatResponse {
    cancel_requested: bool,
    /// The task's queue is paused: finish this task, but no new ones will come.
    queue_paused: bool,
}

async fn heartbeat(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<LeaseBody>,
) -> ApiResult<Json<HeartbeatResponse>> {
    let ack = st.run(|inner, now| inner.sched.heartbeat(id, body.lease_token, now))?;
    Ok(Json(HeartbeatResponse {
        cancel_requested: ack.cancel_requested,
        queue_paused: ack.queue_paused,
    }))
}

#[derive(Deserialize)]
struct CheckpointBody {
    lease_token: u64,
    name: String,
    #[serde(default)]
    output: serde_json::Value,
}

#[derive(Serialize)]
struct CheckpointResponse {
    /// False when a checkpoint of that name already existed (the first one is kept).
    recorded: bool,
    cancel_requested: bool,
}

/// Records a completed sub-block. Answers only after the checkpoint is durable, so a
/// worker that moves on after this call never repeats the sub-block after a crash.
async fn checkpoint(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<CheckpointBody>,
) -> ApiResult<Json<CheckpointResponse>> {
    let ack = st
        .run_durable(|inner, now| {
            inner
                .sched
                .checkpoint(id, body.lease_token, &body.name, body.output, now)
        })
        .await??;
    Ok(Json(CheckpointResponse {
        recorded: ack.recorded,
        cancel_requested: ack.cancel_requested,
    }))
}

#[derive(Deserialize)]
struct SleepBody {
    lease_token: u64,
    name: String,
    duration_ms: u64,
}

/// Puts a running execution to sleep: its lease ends, and it runs again when the time is up.
/// Answers only after the sleep is durable, so the worker can drop the handler right away.
async fn sleep(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<SleepBody>,
) -> ApiResult<Json<wo_core::SleepAck>> {
    let ack = st
        .run_durable(|inner, now| {
            inner
                .sched
                .sleep(id, body.lease_token, &body.name, body.duration_ms, now)
        })
        .await??;
    Ok(Json(ack))
}

/// Starts child tasks of a running execution. Answers only after they are durable, so the
/// handler can move on and a repeat after a crash finds them.
async fn spawn(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<wo_core::SpawnRequest>,
) -> ApiResult<Json<wo_core::SpawnAck>> {
    let ack = st
        .run_durable(|inner, now| inner.sched.spawn(id, body, now))
        .await??;
    Ok(Json(ack))
}

/// Waits for a group of children. Answers after the wait is durable: with the group's
/// outcome if its join is decided, else the execution's lease has ended.
async fn await_children(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<wo_core::AwaitRequest>,
) -> ApiResult<Json<wo_core::AwaitAck>> {
    let ack = st
        .run_durable(|inner, now| {
            inner.sched.await_children(
                id,
                body.lease_token,
                &body.group,
                body.join,
                body.on_failure,
                now,
            )
        })
        .await??;
    Ok(Json(ack))
}

/// Default and largest page of `GET /v1/tasks/{id}/children`.
const CHILDREN_PAGE: u32 = 100;
const MAX_CHILDREN_PAGE: u32 = 1_000;

#[derive(Deserialize)]
struct ChildrenQuery {
    group: String,
    /// Number of the first child to list.
    #[serde(default)]
    start: u32,
    limit: Option<u32>,
}

/// Lists the children of one group of an execution, in the order they were spawned.
async fn children(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Query(q): Query<ChildrenQuery>,
) -> ApiResult<Json<wo_core::ChildrenPage>> {
    let limit = q.limit.unwrap_or(CHILDREN_PAGE).clamp(1, MAX_CHILDREN_PAGE);
    let group = match st.run(|inner, _| inner.sched.child_group(id, &q.group)) {
        Some(g) => g,
        None => st
            .stored_view(id)
            .await?
            .and_then(|v| v.children.into_iter().find(|g| g.name == q.group))
            .ok_or(ApiError::Domain(Error::NotFound(id)))?,
    };
    let end = q.start.saturating_add(limit).min(group.spawned);
    let ids: Vec<TaskId> = (q.start..end)
        .map(|i| wo_core::child_id_of(id, &q.group, i))
        .collect();
    let in_memory = st.run(|inner, _| ids.iter().map(|c| inner.sched.get(*c)).collect::<Vec<_>>());
    let mut children = Vec::with_capacity(ids.len());
    for (child, view) in ids.iter().zip(in_memory) {
        match view {
            Some(v) => children.push(v),
            // Waiting in the store, or removed after its retention.
            None => children.extend(st.stored_view(*child).await?),
        }
    }
    Ok(Json(wo_core::ChildrenPage {
        next: (end < group.spawned).then_some(end),
        group,
        children,
    }))
}

#[derive(Deserialize)]
struct CompleteBody {
    lease_token: u64,
    outcome: Outcome,
}

async fn complete(
    State(st): State<Arc<AppState>>,
    Path(id): Path<TaskId>,
    Json(body): Json<CompleteBody>,
) -> ApiResult<Json<TaskView>> {
    Ok(Json(
        st.run_durable(|inner, now| {
            inner
                .sched
                .complete(id, body.lease_token, body.outcome, now)
        })
        .await??,
    ))
}

#[derive(Deserialize)]
struct PollBody {
    queue: String,
    #[serde(default)]
    worker_id: String,
    /// Credits: how many tasks the worker can start now.
    max_tasks: usize,
    /// Long-poll: wait up to this long for work.
    #[serde(default)]
    wait_ms: u64,
}

#[derive(Serialize)]
struct PollResponse {
    tasks: Vec<LeasedTask>,
    /// The queue is paused: no tasks until it is resumed.
    queue_paused: bool,
}

async fn poll(State(st): State<Arc<AppState>>, Json(body): Json<PollBody>) -> Json<PollResponse> {
    let max = body.max_tasks.min(1_000);
    let deadline = Instant::now() + Duration::from_millis(body.wait_ms).min(MAX_WAIT);
    loop {
        let notified = st.work_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let tasks = if max == 0 {
            Vec::new()
        } else {
            st.lease(&body.queue, max)
        };
        if !tasks.is_empty() || Instant::now() >= deadline {
            // Only real queues get their own metric; any name would grow memory for good.
            let known =
                !tasks.is_empty() || st.run(|i, _| i.sched.queue_config(&body.queue).is_some());
            let queue = if known { &body.queue } else { "(unknown)" };
            st.metrics.record_poll(queue, !tasks.is_empty());
            if !tasks.is_empty() {
                tracing::debug!(worker = %body.worker_id, count = tasks.len(), "tasks leased");
            }
            let queue_paused = st.run(|i, _| i.sched.is_paused(&body.queue));
            return Json(PollResponse {
                tasks,
                queue_paused,
            });
        }
        tokio::select! {
            () = &mut notified => {}
            () = tokio::time::sleep_until(deadline.into()) => {}
        }
    }
}

async fn metrics(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    (
        [("content-type", "text/plain; version=0.0.4")],
        st.metrics.render(),
    )
}
