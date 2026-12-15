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

## Slice 2: durability (Postgres)

- `TaskStore` port; Postgres adapter with partitioned task table, `FOR UPDATE SKIP LOCKED` claim, batched writes.
- Scheduler state rebuilt from the store on start; leases survive restarts.
- Transactional outbox for completion events (callbacks/webhooks with retries and dead letters).
- Testcontainers-based integration tests.
- Acceptance: kill -9 the orchestrator under load; no task lost, no task completed twice under the same lease;
  measured throughput and p99 dispatch latency recorded in `docs/benchmarks.md`.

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
