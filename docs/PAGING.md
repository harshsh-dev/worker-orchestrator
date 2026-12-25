# Large backlogs: paging and memory limits

With PostgreSQL, the orchestrator keeps only the front of each queue in memory, the **hot window**. The rest
of a backlog waits in PostgreSQL and is loaded as the work ahead of it starts. Memory stays flat whether
10,000 or 10 million tasks wait, and a restart loads the window instead of the whole backlog.

```mermaid
flowchart LR
    S[Submits] -->|window has room| M[Memory: hot window<br/>per queue]
    S -->|window full| P[(PostgreSQL:<br/>waiting rows)]
    P -->|paged in, by priority<br/>then submit order| M
    M --> W[Workers]
```

Nothing changes for clients or workers: the same API, the same guarantees.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOT_TASKS_PER_QUEUE` | 10000 | Waiting tasks held in memory per queue. `0` turns paging off: everything is held in memory |
| `MAX_TASKS_IN_MEMORY` | 1000000 | Unfinished executions and multi-block tasks held in memory at most. Beyond it, new work waits in PostgreSQL; without PostgreSQL (or with paging off) a submit gets `429 overloaded` |
| `MAX_FINISHED_IN_MEMORY` | 100000 | Finished tasks kept queryable in memory at most. A finished task is forgotten after `RETENTION_SECS` or once this many newer ones finished, whichever comes first. Its idempotency key is archived either way |

Keep the window well above the number of worker slots of a queue: a window of 16 for 200 workers keeps
them waiting for page-ins. The default suits up to several thousand slots per queue.

## What waits in PostgreSQL

Only work that has not started: a task without a parent block that has not run yet, and a multi-block task
that has not started a block. Running tasks, retries, sleeping tasks (`delay_ms`, `sleep`) and started
multi-block tasks always stay in memory.

A submit goes to PostgreSQL instead of memory when its queue's window is full, when that queue already has
work waiting there (so it does not pass it), or when `MAX_TASKS_IN_MEMORY` is reached. The reply comes once
the row is committed, as for any submit.

## Order and guarantees

- **Priority, then submit order.** Work is loaded highest priority first, then in submit order. A task of
  higher priority than anything in the window is loaded at once, so urgent work does not wait behind a
  window of low-priority tasks.
- **Per-key order.** A task with a `concurrency_key` is loaded only while fewer than `max_per_key` earlier
  tasks of its key wait, so a key's tasks start in submit order, whatever their priorities, and one busy key
  cannot fill the window.
- **Idempotency.** A submit with the key of a task waiting in PostgreSQL returns that task, also with
  `idempotency_ttl_ms: 0` and across restarts.
- **Reads and cancels.** `GET /v1/tasks/{id}` and `POST /v1/tasks/{id}/cancel` work for waiting tasks: the
  first reads the row, the second loads the task and cancels it.
- **Failover.** Each page-in is one fenced statement: a replaced leader cannot load work. A new leader
  releases what the old one held and loads its own window.

## Watching it

| Metric | Meaning |
| --- | --- |
| `wo_queue_paged{queue}` | Tasks waiting in PostgreSQL, not in memory |
| `wo_paged_in_total{queue}` | Tasks loaded from PostgreSQL |
| `wo_tasks_in_memory` | Tasks held in memory, finished ones included |

`GET /v1/queues` shows `paged` per queue; `ready` counts only the window.
