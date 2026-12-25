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

## Large backlog: 5 million queued tasks (2026-12-26)

Paging on (default `HOT_TASKS_PER_QUEUE=10000`, `MAX_FINISHED_IN_MEMORY=100000`), PostgreSQL 17 in Docker with
default settings, on a 10-core, 16 GB laptop. 5 million tasks submitted through the API, the orchestrator
restarted with all of them waiting, then drained. RSS of the orchestrator sampled every 0.5 s.

```sh
TOTAL=5000000 PHASE=submit ./target/release/wo-bench   # then restart wo-server
TOTAL=5000000 PHASE=drain DRAIN_SECS=1800 ./target/release/wo-bench
```

| Phase | Result | Orchestrator memory (RSS) |
| --- | --- | --- |
| Submit 5,000,000 (64 clients, durable) | 15,861/s, p50 3.5 ms, p99 10.8 ms, 0 errors | peak **42 MB**; 10,000 tasks in memory, 4,990,000 in PostgreSQL |
| Restart with 5,000,000 waiting | ready in **3.4 s** (restore 3.26 s) | 11 MB after restore |
| Drain 5,000,000 (4 workers x 500 slots) | 11,647/s, 429 s | peak **276 MB** (window plus the last 100,000 finished tasks) |

- Without paging the same backlog would need about 10 GB (about 2 KB per task held), and its restart would load every row:
  1.12 million took 8.8 s before.
- Memory no longer grows with the backlog: the window, running tasks and recently finished tasks set it.
- Draining is slower than with everything in memory (15,100/s in Slice 2): each task now also costs its
  page-in and its early removal (a delete) once 100,000 newer tasks finished. Not tuned yet.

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

## Slice 2b: blocks and sub-blocks (2026-12-18)

In-process server with the Postgres store, SDK workers (4 x 250 slots, no-op work), every task submitted
with `wait_ms` (end to end, durable). Reproduce:
`DATABASE_URL=... cargo test --release -p wo-server --test blocks_bench -- --ignored --nocapture`.

| Scenario | 1 caller: p50 / p99 | 200 callers: tasks/s, p50 / p99 |
| --- | --- | --- |
| Plain task | 1.4 / 2.5 ms | 9,609, 15 / 91 ms |
| Plain task, 2 sub-blocks | 2.6 / 3.9 ms | 6,036, 31 / 49 ms |
| 3 blocks in sequence | 1.7 / 2.9 ms | 3,526, 55 / 91 ms |
| 3 blocks, 2 sub-blocks each | 8.3 / 12.4 ms | 1,640, 114 / 172 ms |
| Block, 3 in parallel, block | 2.0 / 2.9 ms | 2,284, 84 / 117 ms |

Each block is a lease plus a durable completion and each sub-block a durable write, so under load the
single writer (about 12k changes/s) sets the ceiling: 3,526 three-block tasks/s is about 10.6k block
completions/s. Cheaper options if this matters: batch several sub-blocks into one checkpoint, or the
pipelined commits planned for Slice 4.

### Crash test

`DATABASE_URL=... cargo test --release -p wo-server --test blocks_crash -- --ignored --nocapture` starts the
real `wo-server` binary, submits 2,000 tasks (block, two parallel blocks, block; three 20 ms sub-blocks
each) and sends `SIGKILL` once a third of the sub-blocks are done, then restarts it on the same database.
Three runs: restart in about 100 ms, all 2,000 tasks succeeded within 1.9 s after restart, 24,000 of
24,000 sub-block effects present, 29 to 37 run twice. Those are sub-blocks whose effect ran but whose
checkpoint had not committed at the kill; the idempotency key handed to each sub-block is for exactly
this case. Workers kept their leases across the restart.

A second test in the same file kills the server while 50 clients are submitting, with commits slowed to
20 ms, and lets them resubmit with the same idempotency keys. None of the 3,000 tasks may run under two
execution ids. Before workers had to wait for a task's submit to commit, 49 to 50 of them did.

Same thing on the Docker stack under the demo load (20% of requests are 4-block orders): `docker kill`
of the orchestrator, restored 68,990 executions and 8,739 tasks with plans in 617 ms; no task failed.
