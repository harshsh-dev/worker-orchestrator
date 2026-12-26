# Worker Orchestrator

[![CI](https://github.com/harshsh-dev/worker-orchestrator/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/harshsh-dev/worker-orchestrator/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/harshsh-dev/worker-orchestrator)](https://github.com/harshsh-dev/worker-orchestrator/releases)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

Queues, limits, retries and multi-step workflows for your services, in one Rust server on PostgreSQL.

Your service submits a task. The orchestrator queues it, enforces limits, hands it to a worker, retries it
if the worker fails or dies, and reports the result. You can watch every step in Grafana.

![Overview dashboard: running tasks held at the limit of 500 while the rest wait](docs/img/overview.png)

- **Limits that hold.** At most N tasks of a queue run at once; the rest wait, whatever the load.
- **Order per key.** Tasks with the same key (a customer, an account) run one at a time in arrival order. Different keys run in parallel.
- **Workflows.** Blocks run in sequence or in parallel. A retry resumes after the last completed step.
- **Fan-out.** A handler can start thousands of child tasks while it runs and wait for all, any or
  some of them, without holding a worker. A crash halfway creates none twice.
- **Cleanup.** If a workflow fails, your [`on_failure` steps](docs/BLOCKS.md#when-a-task-fails-on_failure) run: a refund, an alert, whatever you choose.
- **Survives crashes.** An accepted task is in PostgreSQL. A dead worker's task is given to another one.
- **Visible.** Metrics, traces, and a page per workflow with its timeline and logs.

## Quick start

You need Docker with Compose.

```sh
git clone https://github.com/harshsh-dev/worker-orchestrator.git
cd worker-orchestrator
docker compose -f deploy/docker-compose.yml up --build
```

This starts the orchestrator, its database, a demo client that sends 50 to 700 tasks per second in waves, and
the dashboards:

| What | Where |
| --- | --- |
| Overview dashboard | http://localhost:3000 |
| Workflows, with timeline and logs | http://localhost:3000/d/workflows |
| Traces (Jaeger) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Orchestrator API | http://localhost:8080 |

Submit a task yourself, then take it as a worker would:

```sh
curl -X POST localhost:8080/v1/tasks -H 'content-type: application/json' \
  -d '{"queue":"emails","payload":{"to":"ada@example.com"},"idempotency_key":"welcome-ada"}'

curl -X POST localhost:8080/v1/workers/poll -H 'content-type: application/json' \
  -d '{"queue":"emails","worker_id":"w1","max_tasks":1,"wait_ms":1000}'
```

## A worker in Rust

Add the SDK to `Cargo.toml`:

```toml
wo-sdk = { git = "https://github.com/harshsh-dev/worker-orchestrator", tag = "v0.3.0" }
```

This workflow has two blocks; the second one uses the result of the first. Run it with
`cargo run -p wo-sdk --example hello`.

```rust
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use wo_sdk::{
    Client, Handler, HandlerError, Step, SubmitRequest, TaskContext, Worker, WorkerConfig,
};

struct Hello;

impl Handler for Hello {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        match ctx.block.as_deref() {
            Some("load") => Ok(json!({ "name": ctx.task_payload["name"] })),
            Some("greet") => {
                let name = ctx.results["load"]["name"].as_str().unwrap_or("nobody");
                Ok(json!(format!("Hello, {name}!")))
            }
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("ORCH_URL").unwrap_or("http://localhost:8080".into());
    let client = Client::from_env(url)?; // sends API_TOKEN if it is set

    let worker = Worker::new(client.clone(), WorkerConfig::new("greetings"));
    tokio::spawn(worker.run(Arc::new(Hello), std::future::pending()));

    let request = SubmitRequest {
        queue: "greetings".into(),
        payload: json!({ "name": "Ada" }),
        // Tasks with the same key run one at a time, in arrival order.
        concurrency_key: Some("customer-42".into()),
        plan: Some(Step::sequence([Step::block("load"), Step::block("greet")])),
        ..SubmitRequest::default()
    };
    let task = client
        .submit_and_wait(&request, Duration::from_secs(10))
        .await?;
    println!("{:?}: {:?}", task.state, task.blocks);
    Ok(())
}
```

### Child tasks

When a handler only learns at run time how much work there is, it starts child tasks and waits for them.
The worker is free while they run; the handler runs again when they are done, and its `spawn` then
creates nothing twice. Cancelling the parent cancels its children.

```rust
async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
    let rows: Vec<Value> = serde_json::from_value(ctx.payload["rows"].clone()).unwrap_or_default();
    let children = rows
        .into_iter()
        .map(|row| SubmitRequest { queue: "rows".into(), payload: row, ..SubmitRequest::default() })
        .collect();
    ctx.spawn("rows", children).await?;
    let group = ctx.await_all("rows").await?; // also await_any, await_at_least(n)
    Ok(json!({ "succeeded": group.succeeded, "failed": group.failed }))
}
```

`GET /v1/tasks/{id}/children?group=rows` lists them. Details: [child tasks](docs/BLOCKS.md#child-tasks-dynamic-fan-out).

## Java, Python and Go

The [SDKs](sdks/README.md) for [Java](sdks/java), [Python](sdks/python) and [Go](sdks/go) all work the
same way. In Python, the same workflow is:

```python
from worker_orchestrator import Client, Worker, sequence

client = Client.from_env()  # ORCH_URL and API_TOKEN
worker = Worker(client, "greetings")

@worker.on("load")
def load(ctx):
    return {"name": ctx.input["name"]}

@worker.on("greet")
def greet(ctx):
    return f"Hello, {ctx.results['load']['name']}!"

with worker:
    task = client.run("greetings", {"name": "Ada"}, plan=sequence("load", "greet"))
    print(task.result["greet"])
```

Moving a Java project from Temporal? See [what maps to what](sdks/java/README.md#coming-from-temporal).
Workers in other languages use the [HTTP API](#api): poll, send heartbeats, complete.

## What you see

**Every workflow**, with its state, duration and trace. Search by ID or idempotency key.

![List of workflows](docs/img/workflow-list.png)

**One workflow.** Here the worker died during `price-order`: its lease expired, and the block was retried
and completed. Click an activity to see only its logs.

![Timeline, event history and logs of one workflow](docs/img/workflow-detail.png)

**Its trace** in Jaeger, through every service it touched. Here `charge` and `reserve-stock` run in parallel.

![Trace of an order workflow in Jaeger](docs/img/trace.png)

More in [Workflow pages](docs/WORKFLOW_UI.md).

## How it works

```mermaid
flowchart LR
    S[Your service] -- submit --> O[Orchestrator]
    O -- every change --> P[(PostgreSQL)]
    W[Workers] -- poll, heartbeat, complete --> O
    O -. metrics, traces, logs .-> G[Grafana and Jaeger]
```

Workers pull tasks, so they need no open port, and you add capacity by starting more of them. The orchestrator
decides everything in memory and answers `2xx` only once the change is committed. After a restart it rebuilds
its state from PostgreSQL.

| Concept | Meaning |
| --- | --- |
| Queue | Named stream of tasks with limits: `max_running`, `max_per_key`, `lease_ms`, `max_attempts`, `retry_backoff_ms`, `idempotency_ttl_ms` |
| Concurrency limit | At most `max_running` executions of a queue hold a permit at once; the rest wait in priority, then arrival order |
| Concurrency key | Tasks with the same key run at most `max_per_key` at a time (1 = serial, in order); different keys run in parallel |
| Lease | A worker holds a task for `lease_ms`, extended by heartbeats. An expired lease releases the permit and the task is retried (at-least-once) |
| Idempotency key | Resubmitting with the same key returns the original task, for `idempotency_ttl_ms` (default 7 days) after it finished, even once the task itself was removed. See [below](#idempotency-keys) |
| Start deadline | A task not started within `start_deadline_ms` expires instead of running late |
| Timeouts | `timeout_ms`: longest one attempt may run, even while its worker heartbeats; then it fails and is retried. `max_duration_ms`: longest all attempts together may take, from the first start; then it fails for good. Per task, or per block in a plan |
| Pause, drain | Operators pause a queue (no new leases), drain it (no new tasks), and resume it; each action is audited and counted. See [`docs/QUEUE_CONTROLS.md`](docs/QUEUE_CONTROLS.md) |
| Retry policies | Per task and per block: first wait, multiplier, longest wait, attempts, and errors that are never retried; shown in task details with the next retry time. See [`docs/RETRY_POLICY.md`](docs/RETRY_POLICY.md) |
| Dead letters | A task that fails for good can be listed by queue, error and time, and replayed alone or in bulk; replays are linked to their original. See [`docs/DEAD_LETTERS.md`](docs/DEAD_LETTERS.md) |
| Batch, outbox | `POST /v1/tasks:batch` submits up to 1,000 tasks at once. `wo-relay` submits an outbox table that a service writes in its own transactions; `wo-kafka-bridge` submits Kafka messages. See [`docs/OUTBOX.md`](docs/OUTBOX.md) |
| Sync submit | `wait_ms` on submit: the call waits for the result (up to 30 s), else returns 202 with the current state |
| Plan, block | A task can carry a `plan`: blocks in `sequence` or `parallel` (join `all`/`any`/`at_least`, `fail_fast`/`wait_all`). Each block is its own leased execution. See [`docs/BLOCKS.md`](docs/BLOCKS.md) |
| Sub-block | A checkpointed step inside one execution (`ctx.sub_block`). A retry resumes after the last saved one |
| Timers | `delay_ms` starts a task (or a block) later. `ctx.sleep(name, duration)` in a handler sleeps durably: the worker is freed, and the handler runs again when the time is up, also after restarts. Both wait as `sleeping`, holding no worker or permit |
| Child tasks | A handler spawns child tasks at run time (`ctx.spawn`) and waits for them (`ctx.await_all`, `await_any`, `await_at_least`) without holding a worker; spawns are idempotent across crashes, and cancelling the parent cancels its children. See [`docs/BLOCKS.md`](docs/BLOCKS.md#child-tasks-dynamic-fan-out) |
| Fencing token | The lease token: strictly increasing, never reused. Writes with a stale token get `409 lease_lost` |

### Guarantees

- **An accepted task is not lost.** `2xx` on submit, complete, cancel or queue configuration means committed. If
  PostgreSQL cannot be reached, you get `503` after 10 s; send it again with the same idempotency key.
- **Tasks run at least once.** If a worker dies after its side effect but before reporting it, the task runs again. Give
  the systems you call an idempotency key; each sub-block gets a stable one.
- **A key runs its task once.** Within its TTL, an idempotency key returns its task instead of starting another one,
  also after the task was removed and after restarts.
- **A late worker cannot overwrite a newer one.** Every lease has a higher token, and old tokens are refused.
- **One orchestrator leads at a time.** Others on the same database wait as standbys and take over by themselves
  when the leader dies (in about 0.25 s) or hangs (after its lease, 5 s by default). A replaced leader can no
  longer write and exits. Nothing acknowledged is lost (RPO 0). See [failover](docs/FAILOVER.md).

## Performance

| Test | Result |
| --- | --- |
| Submits, durable on PostgreSQL | 12,200 per second, p99 9 ms |
| 20,000 workflows of three blocks, with MongoDB and an HTTP API | 1,961 workflows per second, orchestrator limited to 1 CPU and 1 GB |
| 5 million queued tasks: submit, restart, drain | orchestrator under 280 MB throughout; restart in 3.4 s |

Each on one machine. Details, limits and how to repeat them: [benchmarks](docs/benchmarks.md) and the
[MongoDB test](docs/E2E_MONGO.md).

### Adding workers

The same 20,000 three-block workflows (MongoDB read, HTTP API call, MongoDB write), run three times while
workers were added: 1, then 3, then 5. The API queue is limited to 300 at once; each worker has 100 slots,
0.5 CPU and 128 MB. The orchestrator has 1 CPU and 1 GB. Every order was correct and saved exactly once.

| Workers (API slots) | Time | Workflows/s | End to end p50 / p99 | Orchestrator peak CPU / memory | Each worker, peak CPU |
| ---: | ---: | ---: | --- | --- | --- |
| 1 (100) | 25.5 s | 786 | 10.4 / 20.0 s | 0.60 of 1 CPU / 266 MB | 0.50 of 0.5 (full) |
| 3 (300) | 9.4 s | 2,127 | 2.7 / 4.6 s | 0.82 of 1 CPU / 381 MB | 0.49 of 0.5 |
| 5 (500) | 8.9 s | 2,239 | 0.7 / 1.75 s | 0.91 of 1 CPU / 426 MB | 0.34 of 0.5 |

One worker is the bottleneck: its CPU is full and blocks wait 20 s for it. Three workers fill the API's
limit of 300, and the orchestrator shares the blocks out evenly (6,714 / 6,660 / 6,626). With five, the
limit decides how fast work goes, and workers have spare CPU, but blocks wait less, so each workflow
finishes sooner. Memory per worker stays near 50 MB.

![Dashboard over the three runs: workers up 1, 3, 5; blocks per worker; CPU and memory against limits](docs/img/e2e-mongo-workers.png)

## API

HTTP and JSON, version 1.

| Method and path | Purpose |
| --- | --- |
| `PUT /v1/queues/{name}` | Create or update a queue's limits |
| `GET /v1/queues` | Queue stats |
| `POST /v1/queues/{name}/pause`, `/drain`, `/resume` | Stop handing out tasks, refuse new ones, or both; resume. Needs `actor` (or `X-Actor`), takes `reason`. See [queue controls](docs/QUEUE_CONTROLS.md) |
| `GET /v1/audit` | Operator actions on queues, newest first (`queue`, `limit`, `before`) |
| `POST /v1/tasks` | Submit (`queue`, `payload`, optional `concurrency_key`, `idempotency_key`, `idempotency_ttl_ms`, `priority`, `max_attempts`, `start_deadline_ms`, `delay_ms`, `timeout_ms`, `max_duration_ms`, `wait_ms`, `plan`, `on_failure`, `retry`, see [retry policies](docs/RETRY_POLICY.md)) |
| `POST /v1/tasks:batch` | Submit up to 1,000 tasks (`{"tasks": [...]}`), with a result per task. See [batch, outbox and Kafka](docs/OUTBOX.md) |
| `GET /v1/tasks/{id}` | Task status and result |
| `POST /v1/tasks/{id}/cancel` | Cancel |
| `GET /v1/queues/{name}/failed` | Tasks that failed for good, with what they were submitted with (`since_ms`, `until_ms`, `error`, `replayed`, `limit`, `after`). See [dead letters](docs/DEAD_LETTERS.md) |
| `POST /v1/tasks/{id}/replay` | Run a failed task again as a new task |
| `POST /v1/queues/{name}/failed:replay` | Replay the failed tasks matching a filter; `"dry_run": true` only lists them |
| `GET /v1/tasks/{id}/lineage` | The task it was replayed from, and its replays |
| `POST /v1/workers/poll` | Long-poll for up to `max_tasks` (credits) tasks |
| `POST /v1/tasks/{id}/heartbeat` | Extend a lease; returns `cancel_requested` |
| `POST /v1/tasks/{id}/checkpoint` | Save a completed sub-block (`lease_token`, `name`, `output`); answers after commit |
| `POST /v1/tasks/{id}/sleep` | Sleep durably (`lease_token`, `name`, `duration_ms`); ends the lease, answers after commit |
| `POST /v1/tasks/{id}/spawn` | Start child tasks (`lease_token`, `group`, `start`, `children`, `on_parent_close`); idempotent by number, answers after commit |
| `POST /v1/tasks/{id}/await` | Wait for a group of children (`lease_token`, `group`, `join`, `on_failure`); returns the group, or ends the lease until its join is decided |
| `GET /v1/tasks/{id}/children` | The children of one group, in spawn order (`group`, `start`, `limit`) |
| `POST /v1/tasks/{id}/complete` | Report `{"status":"success","result":...}` or `{"status":"failure","error":...,"retryable":bool}` |
| `GET /metrics`, `GET /healthz`, `GET /readyz` | Prometheus metrics, liveness, and whether this orchestrator leads (`200`) or is a standby (`503`) |

A `traceparent` header is continued, so one trace covers submit, queue, execution and completion.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | unset | PostgreSQL 14 or later. Without it everything is in memory and lost on restart |
| `API_TOKEN` | unset (open) | If set, every `/v1` request must send `Authorization: Bearer <token>` |
| `BIND_ADDR` | `0.0.0.0:8080` | Address to listen on |
| `RETENTION_SECS` | 300 | How long finished tasks are kept in full. Their idempotency keys last longer: see below |
| `HOT_TASKS_PER_QUEUE` | 10000 | Waiting tasks held in memory per queue; the rest wait in PostgreSQL. See [large backlogs](docs/PAGING.md) |
| `MAX_TASKS_IN_MEMORY` | 1000000 | Unfinished tasks held in memory at most. Beyond it new work waits in PostgreSQL, or gets `429` without it |
| `MAX_FINISHED_IN_MEMORY` | 100000 | Finished tasks kept in memory at most, besides `RETENTION_SECS` |
| `DEAD_LETTER_RETENTION_SECS` | 604800 (7 days) | How long failed tasks stay listable and replayable |
| `DEFAULT_MAX_RUNNING` | 100 | Limit of queues that were not configured |
| `DATABASE_POOL_SIZE` | 8 | Database connections |
| `STORE_WRITE_TIMEOUT_MS` | 30000 | Longest one statement of a store write may take; a stuck write then fails and is retried |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | Where to send traces and logs |
| `LEADER_LEASE_MS` | 5000 | With standbys: how long a hung leader keeps leadership. See [failover](docs/FAILOVER.md) |
| `NODE_ID` | host name and process id | Name of this orchestrator in logs and in the database |
| `EXIT_WHEN_REPLACED` | `true` | A leader that was replaced exits with code 3, to be restarted as a standby |

Clients take `ORCH_URL`; with standbys, list all addresses separated by commas
(`http://orch-a:8080,http://orch-b:8080`), and the SDKs follow the leader.

Migrations run on start.

### Idempotency keys

A finished task is kept in full for `RETENTION_SECS`. After that only a small record of its idempotency key stays:
its id, final state, attempts and times. Submitting the key again returns that record with `"archived": true`
and `"created": false`; nothing runs again. The result, error and blocks are gone, so store what you need from them
yourself.

- **How long:** the queue's `idempotency_ttl_ms` (default 7 days, at most 400), counted from when the task finished.
  A submit can set its own `idempotency_ttl_ms`. With `0` the key only lasts as long as the task.
- **SDK keys:** without a key of yours, the SDKs send a random one so that retried submits are safe, with
  `idempotency_ttl_ms: 0`. Those cost nothing extra.
- **Speed:** a key the orchestrator no longer holds in memory is looked up in PostgreSQL before the task is created.
  Lookups of concurrent submits share one query. With 8 clients this adds about 0.3 ms to a submit (1.6 ms instead of
  1.3 ms at the median).
- **Expiry:** expired records are deleted every minute. Past its TTL a key starts a new task.
- **Use one TTL per key.** A key submitted with different TTLs may return an older task.

## Security

- Set `API_TOKEN` to a long random value, for example from `openssl rand -hex 32`. Without it anyone who can
  reach the port can submit, read and cancel tasks. In the SDK use `Client::new(url)?.with_token(token)?`, or
  `Client::from_env(url)?` to read `API_TOKEN`. There is one token for everything, no users or roles.
- The server speaks plain HTTP. Put a TLS proxy in front of it when traffic leaves a trusted network.
- `/healthz` and `/metrics` need no token. Metrics contain queue names, no payloads.
- Payloads, results and errors are stored unencrypted in PostgreSQL, and task errors go to the logs.
- The compose stack is for local use: default passwords, Grafana without login, ports on 127.0.0.1 only.

## Limits today

- One active orchestrator per database (plus standbys): no sharding yet.
- Waiting work beyond each queue's window stays in PostgreSQL, but running work is held in memory: plan about
  2 KB per running task. Without PostgreSQL, submits beyond `MAX_TASKS_IN_MEMORY` get `429`.
- The Java, Python and Go SDKs are installed from this repository, not from Maven Central or PyPI yet.
- Child tasks are in the Rust SDK only so far; other languages can use the [HTTP API](#api).
- Before 1.0: the API may still change.

Next steps are in the [development plan](docs/DEVELOPMENT_PLAN.md).

## Development

```sh
cargo test --workspace    # tests that need PostgreSQL are skipped without DATABASE_URL
DATABASE_URL=postgres://wo:wo@localhost:5432/wo cargo test --workspace
cargo clippy --workspace --all-targets
```

| Path | What |
| --- | --- |
| `crates/wo-core` | Scheduler and domain types, without I/O |
| `crates/wo-store` | PostgreSQL storage and migrations |
| `crates/wo-server` | HTTP API, metrics, the `wo-server` binary |
| `crates/wo-sdk` | Rust client and worker |
| `sdks/` | Java, Python and Go SDKs and the test they share |
| `crates/wo-telemetry` | Logging and OpenTelemetry setup |
| `crates/wo-bench` | Load generator |
| `crates/demo-client`, `crates/mongo-demo` | Example clients |
| `deploy/`, `scripts/` | Compose stack; dashboard generators and tests |

More: [blocks and sub-blocks](docs/BLOCKS.md), [workflow pages](docs/WORKFLOW_UI.md),
[MongoDB test](docs/E2E_MONGO.md), [benchmarks](docs/benchmarks.md).

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

Unless you say otherwise, any contribution you submit for inclusion is licensed the same way,
without any additional terms. See [CONTRIBUTING.md](CONTRIBUTING.md).
