# worker-orchestrator

A generic, high-performance worker orchestration platform in Rust. External services submit tasks
through an SDK; the orchestrator queues them, enforces concurrency limits, hands them to workers under
leases, retries failures, and reports results. Everything emits OpenTelemetry traces and Prometheus metrics.

Status: **Slice 1 (walking skeleton)**. In-memory store, HTTP/JSON API, Rust SDK. See
[`docs/DEVELOPMENT_PLAN.md`](docs/DEVELOPMENT_PLAN.md) and [`PROGRESS.md`](PROGRESS.md).

## Run the demo stack

Requires Docker with Compose.

```sh
docker compose -f deploy/docker-compose.yml up --build
```

| What | URL |
| --- | --- |
| Grafana dashboard "Worker Orchestrator" (no login) | http://localhost:3000 |
| Jaeger traces | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Orchestrator API | http://localhost:8080 |

The demo client submits tasks in a two-minute wave between 50 and 700 per second into queue `demo`
with `max_running: 500`. At the peaks exactly 500 run and the rest wait; the dashboard shows running
pinned at the limit, the waiting backlog and queue-wait latency rising, then draining.

## Concepts

| Concept | Meaning |
| --- | --- |
| Queue | Named stream of tasks with limits: `max_running`, `max_per_key`, `lease_ms`, `max_attempts`, `retry_backoff_ms` |
| Concurrency limit | At most `max_running` executions of a queue hold a permit at once; the rest wait in priority, then arrival order |
| Concurrency key | Tasks with the same key run at most `max_per_key` at a time (1 = serial, in order); different keys run in parallel |
| Lease | A worker holds a task for `lease_ms`, extended by heartbeats. An expired lease releases the permit and the task is retried (at-least-once) |
| Idempotency key | Resubmitting with the same key returns the original task |
| Start deadline | A task not started within `start_deadline_ms` expires instead of running late |
| Sync submit | `wait_ms` on submit: the call waits for the result (up to 30 s), else returns 202 with the current state |

## API (v1, HTTP/JSON)

| Method and path | Purpose |
| --- | --- |
| `PUT /v1/queues/{name}` | Create or update a queue's limits |
| `GET /v1/queues` | Queue stats |
| `POST /v1/tasks` | Submit (`queue`, `payload`, optional `concurrency_key`, `idempotency_key`, `priority`, `max_attempts`, `start_deadline_ms`, `wait_ms`) |
| `GET /v1/tasks/{id}` | Task status and result |
| `POST /v1/tasks/{id}/cancel` | Cancel |
| `POST /v1/workers/poll` | Long-poll for up to `max_tasks` (credits) tasks |
| `POST /v1/tasks/{id}/heartbeat` | Extend a lease; returns `cancel_requested` |
| `POST /v1/tasks/{id}/complete` | Report `{"status":"success","result":...}` or `{"status":"failure","error":...,"retryable":bool}` |
| `GET /metrics`, `GET /healthz` | Prometheus metrics, liveness |

Callers' W3C `traceparent` headers are continued, and each task carries the submit span's context to the
worker, so one trace covers submit, queue, execution and completion.

## Rust SDK

```rust
use wo_sdk::{Client, Handler, HandlerError, SubmitRequest, TaskContext, Worker, WorkerConfig};

let client = Client::new("http://localhost:8080")?;
let task = client.submit(&SubmitRequest { queue: "emails".into(), payload: json!({"to": "x"}), ..Default::default() }).await?;

struct SendEmail;
impl Handler for SendEmail {
    async fn handle(&self, ctx: TaskContext) -> Result<serde_json::Value, HandlerError> {
        Ok(json!({"sent": true}))
    }
}
Worker::new(client, WorkerConfig::new("emails")).run(Arc::new(SendEmail), shutdown_signal).await;
```

## Layout

```
crates/wo-core        scheduler state machine and domain types (no I/O)
crates/wo-server      HTTP API, dispatch, metrics (binary: wo-server)
crates/wo-sdk         Rust client and worker SDK
crates/wo-telemetry   shared logging and OpenTelemetry setup
crates/demo-client    example integrating service (binary: demo-client)
deploy/               docker compose, OTel Collector, Prometheus, Grafana provisioning
scripts/              dashboard generator
```

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets
python3 scripts/gen_dashboard.py   # after editing the dashboard definition
```
