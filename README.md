# worker-orchestrator

A generic, high-performance worker orchestration platform in Rust. External services submit tasks
through an SDK; the orchestrator queues them, enforces concurrency limits, hands them to workers under
leases, retries failures, and reports results. Everything emits OpenTelemetry traces and Prometheus metrics.

Status: **Slice 2b (blocks)**. PostgreSQL-backed (or in-memory), HTTP/JSON API, Rust SDK, multi-block
tasks with resumable sub-blocks ([`docs/BLOCKS.md`](docs/BLOCKS.md)). See
[`docs/DEVELOPMENT_PLAN.md`](docs/DEVELOPMENT_PLAN.md), [`docs/benchmarks.md`](docs/benchmarks.md) and [`PROGRESS.md`](PROGRESS.md).

## Durability

Set `DATABASE_URL` (PostgreSQL 14+) and the orchestrator persists every task change; without it, it runs in
memory. Migrations run on start.

- A `2xx` reply to submit, complete, cancel or queue configuration means the change is committed.
  If the store is unreachable these calls return `503 store_unavailable` after 10 s and the write is
  retried in the background.
- Workers get a task only after its submit is committed, so a crash cannot undo a task that already
  started. Resubmitting after an unconfirmed submit is therefore safe with an idempotency key.
- Leases and heartbeats are written in the background. A crash can lose a just-granted lease; the task
  is then handed out again (at-least-once, as with any lease expiry).
- On start the orchestrator loads all tasks and rebuilds its exact state: running tasks keep their leases,
  retries keep their backoff, queued tasks keep their order and concurrency-key position.
- All writes go through one writer that merges whatever queued up during the previous commit into a single
  transaction (group commit), so throughput grows with load. Measured: about 12k durable submits/s with
  p99 under 10 ms on a 4-vCPU box ([benchmarks](docs/benchmarks.md)).
- One orchestrator node owns the database in this slice. Starting one takes the database over, after any
  write still in progress: an older one that still runs can no longer write, hands out no more work and
  answers `/healthz` with 503. Sharding and failover come in Slice 4.

| Env | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | unset (in memory) | PostgreSQL connection string |
| `DATABASE_POOL_SIZE` | 8 | Connection pool size |
| `API_TOKEN` | unset (open) | If set, every `/v1` request must send `Authorization: Bearer <token>` |
| `RETENTION_SECS` | 300 | How long finished tasks are kept (memory and database) |

## Security

- Set `API_TOKEN` to a long random value, for example from `openssl rand -hex 32`. Without it anyone who can
  reach the port can submit, read and cancel tasks. In the SDK use `Client::new(url)?.with_token(token)?`, or
  `Client::from_env(url)?` to read `API_TOKEN`. There is one token for everything, no users or roles.
- The server speaks plain HTTP. Put a TLS proxy in front of it when traffic leaves a trusted network.
- `/healthz` and `/metrics` need no token. Metrics contain queue names, no payloads.
- Payloads, results and errors are stored unencrypted in PostgreSQL, and task errors go to the logs.
- The compose stack is for local use: default passwords, Grafana without login, ports on 127.0.0.1 only.

## Run the demo stack

Requires Docker with Compose.

```sh
docker compose -f deploy/docker-compose.yml up --build
```

| What | URL |
| --- | --- |
| Grafana dashboard "Worker Orchestrator" (no login) | http://localhost:3000 |
| Grafana: every workflow, its timeline and logs ([how](docs/WORKFLOW_UI.md)) | http://localhost:3000/d/workflows |
| Jaeger traces | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Orchestrator API | http://localhost:8080 |
| PostgreSQL (user/password/db `wo`) | localhost:5432 |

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
| Plan, block | A task can carry a `plan`: blocks in `sequence` or `parallel` (join `all`/`any`/`at_least`, `fail_fast`/`wait_all`). Each block is its own leased execution. See [`docs/BLOCKS.md`](docs/BLOCKS.md) |
| Sub-block | A checkpointed step inside one execution (`ctx.sub_block`). A retry resumes after the last saved one |
| Fencing token | The lease token: strictly increasing, never reused. Writes with a stale token get `409 lease_lost` |

## API (v1, HTTP/JSON)

| Method and path | Purpose |
| --- | --- |
| `PUT /v1/queues/{name}` | Create or update a queue's limits |
| `GET /v1/queues` | Queue stats |
| `POST /v1/tasks` | Submit (`queue`, `payload`, optional `concurrency_key`, `idempotency_key`, `priority`, `max_attempts`, `start_deadline_ms`, `wait_ms`, `plan`) |
| `GET /v1/tasks/{id}` | Task status and result |
| `POST /v1/tasks/{id}/cancel` | Cancel |
| `POST /v1/workers/poll` | Long-poll for up to `max_tasks` (credits) tasks |
| `POST /v1/tasks/{id}/heartbeat` | Extend a lease; returns `cancel_requested` |
| `POST /v1/tasks/{id}/checkpoint` | Save a completed sub-block (`lease_token`, `name`, `output`); answers after commit |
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
crates/wo-store       Store port and PostgreSQL adapter (migrations in crates/wo-store/migrations)
crates/wo-bench       load generator for benchmarks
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
# store integration tests need a PostgreSQL:
DATABASE_URL=postgres://wo:wo@localhost:5432/wo cargo test -p wo-store
cargo clippy --workspace --all-targets
python3 scripts/gen_dashboard.py   # after editing the dashboard definition
```

## License

[Apache-2.0](LICENSE)
