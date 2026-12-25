# Development plan

Architecture and reasoning: [vision analysis doc](https://claude.ai/artifact/KSaMuN5B8ste2ma11jEThP).
Live status and resume notes: [`PROGRESS.md`](../PROGRESS.md).

The platform is built in thin vertical slices. Each slice ends runnable, measured and documented,
and every slice keeps the same public concepts: queues with limits, tasks, concurrency keys,
leases, sync or async replies, OpenTelemetry everywhere.

## Slice 1: walking skeleton (done)

Goal: one process end to end, observable, with the core scheduling semantics correct.

| Piece | Scope |
| --- | --- |
| `wo-core` | Scheduler state machine: per-queue `max_running` permits, concurrency keys (`max_per_key`), priority then FIFO, leases + heartbeats + expiry, retries with exponential backoff, dead-letter (`failed`), start deadlines, idempotency keys, cancel, retention. Pure and deterministic (time passed in). |
| `wo-server` | axum HTTP/JSON API v1, long-poll dispatch with credits, synchronous submit (`wait_ms`), Prometheus `/metrics`, OTLP traces with W3C context continued from callers. |
| `wo-sdk` | Rust `Client` (submit, submit_and_wait, get, cancel, configure_queue) and `Worker` (credits-based pull, heartbeats, cancellation, trace propagation). |
| `demo-client` | External-service simulation: wave-shaped load, keyed tasks, failures, sync calls. |
| `deploy/` | Docker Compose: orchestrator, demo client, OTel Collector (+ span metrics), Jaeger, Prometheus, Grafana with a provisioned dashboard. |

Acceptance (met): running never exceeds the limit and the rest queue; tasks of one key run serially in order;
a trace spans client, orchestrator and worker; dashboard populated from Prometheus.

## Slice 2: durability (Postgres) (done)

| Piece | Scope |
| --- | --- |
| `wo-core` | Scheduler records every change (`drain_changes`) and rebuilds exact state from rows (`Scheduler::restore`): leases, backoff, key order, idempotency, retention. Lease tokens never repeat across restarts. |
| `wo-store` | `Store` port (`load`, `apply`) and PostgreSQL adapter: sqlx migrations, one transaction per batch, `UNNEST` array upserts. |
| `wo-server` | Single ordered writer with group commit; submit, complete, cancel and configure reply after commit (503 if the store is down); lease and heartbeat writes in the background; restore on start; store metrics and dashboard row. |
| `wo-bench` | Load tool for submit throughput/latency and end-to-end execution rate. |

Design choice: the scheduler stays in memory and makes every decision; Postgres is a write-through log of
task snapshots, not a queue that workers claim from (`FOR UPDATE SKIP LOCKED`). That keeps dispatch
latency independent of the database and group commit keeps write cost per task low. The cost is that one node
owns a set of queues, which Slice 4 addresses with sharding. Standbys that take over automatically are in
[failover](FAILOVER.md).

Acceptance (met, see [benchmarks](benchmarks.md)): `docker kill` under load lost 0 of 11,171 acknowledged
tasks; idempotency held across the restart; about 12k durable submits/s with p99 under 10 ms on 4 vCPU.

Deferred: transactional outbox for completion callbacks/webhooks (comes with callbacks in a later slice);
pipelined commits; paging very large backlogs out of memory (Slice 4).

## Slice 2b: tasks, blocks and sub-blocks (done)

Design and usage: [`BLOCKS.md`](BLOCKS.md).

| Piece | Scope |
| --- | --- |
| `wo-core` | `plan` module: `Step` (block, sequence, parallel with join and on_failure), validation, and `Graph`, a pure state machine with decided-is-final semantics. Scheduler runs blocks as executions (inheriting the task's place in line), advances plans as blocks finish, cancels and skips, holds task-level concurrency keys across all blocks, records sub-block checkpoints fenced by the lease token. |
| `wo-store` | Migration 0002: `wo_task_graphs` snapshot table, `parent_id`, `block`, `checkpoints` on `wo_tasks`. Same group commit. |
| `wo-server` | `plan` on submit, `blocks` in task views, `POST /v1/tasks/{id}/checkpoint` (durable), metrics, lib target for in-process tests. |
| `wo-sdk` | `TaskContext::sub_block` (skip if saved, idempotency key, durable checkpoint, abandon on lease loss), block name, task input, earlier results, fencing token. |
| Demo and dashboard | Order flow with parallel blocks and sub-blocks; "Multi-block tasks and sub-blocks" row. |

Acceptance (met): worker killed mid-block resumes on another worker with each side effect run once; `kill -9`
of the orchestrator with 2,000 four-block tasks in flight finishes all of them, with 33 of 24,000 sub-block
effects repeated (only those whose checkpoint had not committed); 37 core tests, 3 end-to-end, 1 store test.

## Slice 3: protocol and SDKs

- Protobuf API v1, gRPC (tonic) with HTTP/JSON gateway from the same definitions; bidirectional worker stream with credits.
- SDKs: Java and Python first (most likely integrators), then Go and TypeScript. Conformance test suite shared by all SDKs.
- Acceptance: the same demo scenario passes with Java and Python workers.

## Slice 4: scale-out and high availability

- Queue sharding with shard ownership leases and fencing; any node accepts API calls and forwards.
- Global limits split across shards; rebalancing.
- Deterministic simulation tests (simulated time, injected failures) for the scheduler and shard handover.
- Acceptance: 3-node cluster, node loss under load, limits still exact, recovery time measured.

## Slice 5: schedules and batches

- Cron and calendar schedules with time zones and catch-up policies; batch windows with progress tracking.
- Pluggable transports for fan-out (Kafka, NATS JetStream).
- Acceptance: a scheduled run of 1M executions completes within the window on reference hardware.

## Slice 6: hosted runtimes and isolation

- Runtime host with WASM (Wasmtime) tier and per-execution memory, CPU and time budgets; process-pool tier.
- Tenant quotas and weighted fair queueing.

## Cross-cutting, every slice

- `cargo fmt`, `cargo clippy -D warnings` (no `unwrap` in core crates), `cargo test`, `cargo deny`/`cargo audit` in CI.
- Benchmarks with a fixed harness; results kept in `docs/benchmarks.md`.
- Dashboards and alerts updated with every new metric.
- Semantic versioning for the API and SDKs; changelog.
