# Benchmarks

Numbers are from a small shared machine: **4 vCPU, 16 GB**, with the orchestrator, PostgreSQL 17 (Docker,
default settings except `max_wal_size=2GB`) and the load tool all on the same host. Treat them as a floor,
not a ceiling. Reproduce with `wo-bench` (see `crates/wo-bench/src/main.rs` for options).

```sh
cargo build --release -p wo-server -p wo-bench
DATABASE_URL=postgres://wo:wo@localhost:5432/bench ./target/release/wo-server &
SECS=15 ./target/release/wo-bench
```

`submit` = 64 concurrent clients submitting back to back. With a store, a reply means the task was
committed. `drain` = 4 SDK workers x 500 slots with a no-op handler; each task costs a poll (lease)
and a complete, both persisted.

## Slice 2 (2026-12-15)

| Run | Submits accepted/s | Submit latency p50 / p95 / p99 | Executed/s (drain) |
| --- | ---: | --- | ---: |
| In memory (no store) | 53,300 | 1.1 / 2.2 / 3.1 ms | 27,800 |
| PostgreSQL, durable | 12,200 | 5.1 / 7.1 / 9.2 ms | 15,100 |
| PostgreSQL, 10,000 concurrency keys | 12,300 | 5.0 / 7.3 / 10.2 ms | 17,200 |

- Group commit: in the keyed run the writer averaged **76 task changes per transaction** at **3.8 ms per commit**.
  One writer with one transaction in flight is the current ceiling (it was busy about 90% of the time).
  Next step: pipeline commits (start the next transaction while the previous one is in flight) or one
  writer per shard.
- Restart: **1.12 million tasks restored in 8.8 s** (about 127k rows/s) before the API opens. 35k tasks: 0.3 s.
- Memory: about 2 KB per task held by the orchestrator (1.1 M queued tasks = 2.3 GB). Large backlogs should
  eventually stay in the database and be paged in (planned with sharding, Slice 4).

## Crash test (2026-12-15)

Compose stack under the demo load (500 running), plus 8 clients submitting with idempotency keys to a
second queue. `docker kill` (SIGKILL) the orchestrator 6 s in, restart it 2 s later, keep submitting.

| Result | Value |
| --- | --- |
| Submits acknowledged (2xx) | 11,171 |
| Acknowledged tasks missing after restart | **0** |
| Resubmits with the same idempotency key returning a different task (500 checked) | **0** |
| Rows in the DB for the queue | 11,172 (one task committed whose reply was cut by the kill; a client retry with its idempotency key returns it) |
| Running leases | kept across the restart; a lease whose worker died expires and the task is retried |
| Demo workload | resumed by itself, no operator action |
