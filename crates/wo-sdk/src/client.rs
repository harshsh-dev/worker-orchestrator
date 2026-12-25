use std::time::Duration;

use reqwest::header::{AUTHORIZATION, HeaderValue};
use reqwest::{RequestBuilder, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use wo_core::{LeasedTask, Outcome, QueueConfig, QueueStats, SubmitRequest, TaskId, TaskView};

use crate::propagation;

/// Errors from the orchestrator API.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("the API token contains characters that cannot be sent")]
    InvalidToken,
    #[error("orchestrator returned {status} ({code}): {message}")]
    Api {
        status: StatusCode,
        code: String,
        message: String,
    },
}

impl ClientError {
    /// True if the worker's lease was lost (the task was re-leased or finished elsewhere).
    pub fn is_lease_lost(&self) -> bool {
        matches!(self, ClientError::Api { code, .. } if code == "lease_lost")
    }

    /// True if the orchestrator refused the request itself, so sending it again is useless.
    pub(crate) fn is_rejected(&self) -> bool {
        matches!(self, ClientError::Api { status, .. } if status.is_client_error()
            && *status != StatusCode::REQUEST_TIMEOUT
            && *status != StatusCode::TOO_MANY_REQUESTS)
    }
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Deserialize)]
struct ErrorDetail {
    code: String,
    message: String,
}

#[derive(Deserialize)]
struct PollResponse {
    tasks: Vec<LeasedTask>,
}

#[derive(Deserialize)]
struct HeartbeatResponse {
    cancel_requested: bool,
}

/// HTTP client for the orchestrator. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Client {
    http: reqwest::Client,
    base: String,
    /// `Authorization` header; marked sensitive, so it never shows up in debug output.
    auth: Option<HeaderValue>,
}

impl Client {
    /// `base_url` like `http://localhost:8080`.
    pub fn new(base_url: impl Into<String>) -> Result<Self, ClientError> {
        let http = reqwest::Client::builder()
            // Keep connections of a busy worker open between requests: closing and reopening
            // them uses up local ports under load.
            .pool_max_idle_per_host(4_096)
            .timeout(Duration::from_secs(40)) // above the server's 30 s long-poll cap
            .build()?;
        Ok(Self {
            http,
            base: base_url.into().trim_end_matches('/').to_owned(),
            auth: None,
        })
    }

    /// Sends `token` with every request, for an orchestrator started with `API_TOKEN`.
    pub fn with_token(mut self, token: &str) -> Result<Self, ClientError> {
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| ClientError::InvalidToken)?;
        auth.set_sensitive(true);
        self.auth = Some(auth);
        Ok(self)
    }

    /// Like [`Client::new`], with the token from the environment variable `API_TOKEN` if set.
    pub fn from_env(base_url: impl Into<String>) -> Result<Self, ClientError> {
        let client = Self::new(base_url)?;
        match std::env::var("API_TOKEN") {
            Ok(token) => client.with_token(&token),
            Err(_) => Ok(client),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    async fn send<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
    ) -> Result<(StatusCode, T), ClientError> {
        let mut req = req;
        if let Some(auth) = &self.auth {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        for (k, v) in propagation::current_headers() {
            req = req.header(k, v);
        }
        let resp = req.send().await?;
        let status = resp.status();
        if status.is_success() {
            return Ok((status, resp.json().await?));
        }
        let (code, message) = match resp.json::<ErrorBody>().await {
            Ok(body) => (body.error.code, body.error.message),
            Err(_) => ("unknown".to_owned(), String::new()),
        };
        Err(ClientError::Api {
            status,
            code,
            message,
        })
    }

    /// Creates or updates a queue.
    pub async fn configure_queue(
        &self,
        name: &str,
        config: &QueueConfig,
    ) -> Result<QueueConfig, ClientError> {
        let req = self
            .http
            .put(self.url(&format!("/v1/queues/{name}")))
            .json(config);
        Ok(self.send(req).await?.1)
    }

    pub async fn queues(&self) -> Result<Vec<QueueStats>, ClientError> {
        Ok(self.send(self.http.get(self.url("/v1/queues"))).await?.1)
    }

    /// Submits a task and returns at once.
    #[tracing::instrument(name = "task.submit", skip_all, fields(queue = %request.queue, otel.kind = "client"))]
    pub async fn submit(&self, request: &SubmitRequest) -> Result<TaskView, ClientError> {
        let req = self.http.post(self.url("/v1/tasks")).json(request);
        Ok(self.send(req).await?.1)
    }

    /// Submits a task and waits up to `wait` (max 30 s) for it to finish.
    /// Returns the task in whatever state it reached; check `state.is_terminal()`.
    #[tracing::instrument(name = "task.submit_and_wait", skip_all, fields(queue = %request.queue, otel.kind = "client"))]
    pub async fn submit_and_wait(
        &self,
        request: &SubmitRequest,
        wait: Duration,
    ) -> Result<TaskView, ClientError> {
        let mut body = serde_json::to_value(request).unwrap_or_default();
        if let Some(obj) = body.as_object_mut() {
            let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
            obj.insert("wait_ms".into(), ms.into());
        }
        let req = self.http.post(self.url("/v1/tasks")).json(&body);
        Ok(self.send(req).await?.1)
    }

    pub async fn get(&self, id: TaskId) -> Result<TaskView, ClientError> {
        Ok(self
            .send(self.http.get(self.url(&format!("/v1/tasks/{id}"))))
            .await?
            .1)
    }

    pub async fn cancel(&self, id: TaskId) -> Result<TaskView, ClientError> {
        Ok(self
            .send(self.http.post(self.url(&format!("/v1/tasks/{id}/cancel"))))
            .await?
            .1)
    }

    pub(crate) async fn poll(
        &self,
        queue: &str,
        worker_id: &str,
        max_tasks: usize,
        wait: Duration,
    ) -> Result<Vec<LeasedTask>, ClientError> {
        let body = serde_json::json!({
            "queue": queue,
            "worker_id": worker_id,
            "max_tasks": max_tasks,
            "wait_ms": u64::try_from(wait.as_millis()).unwrap_or(30_000),
        });
        let req = self.http.post(self.url("/v1/workers/poll")).json(&body);
        Ok(self.send::<PollResponse>(req).await?.1.tasks)
    }

    pub(crate) async fn heartbeat(
        &self,
        id: TaskId,
        lease_token: u64,
    ) -> Result<bool, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/heartbeat")))
            .json(&serde_json::json!({ "lease_token": lease_token }));
        Ok(self
            .send::<HeartbeatResponse>(req)
            .await?
            .1
            .cancel_requested)
    }

    /// Records a completed sub-block. Returns whether cancellation was requested.
    pub(crate) async fn checkpoint(
        &self,
        id: TaskId,
        lease_token: u64,
        name: &str,
        output: &serde_json::Value,
    ) -> Result<bool, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/checkpoint")))
            .json(&serde_json::json!({
                "lease_token": lease_token,
                "name": name,
                "output": output,
            }));
        Ok(self
            .send::<HeartbeatResponse>(req)
            .await?
            .1
            .cancel_requested)
    }

    /// Puts the execution to sleep; its lease ends. Returns when it wakes up, or `None` if
    /// it ended instead (cancelled, or out of `max_duration_ms`).
    pub(crate) async fn sleep(
        &self,
        id: TaskId,
        lease_token: u64,
        name: &str,
        duration_ms: u64,
    ) -> Result<Option<u64>, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/sleep")))
            .json(&serde_json::json!({
                "lease_token": lease_token,
                "name": name,
                "duration_ms": duration_ms,
            }));
        Ok(self.send::<wo_core::SleepAck>(req).await?.1.wake_at_ms)
    }

    pub(crate) async fn complete(
        &self,
        id: TaskId,
        lease_token: u64,
        outcome: &Outcome,
    ) -> Result<TaskView, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/complete")))
            .json(&serde_json::json!({ "lease_token": lease_token, "outcome": outcome }));
        Ok(self.send(req).await?.1)
    }
}
