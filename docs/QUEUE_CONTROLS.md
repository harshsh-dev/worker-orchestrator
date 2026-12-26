# Pausing, draining and resuming queues

Operators can stop a queue during an incident or before a downstream maintenance window,
without stopping workers or the orchestrator.

| Action | Workers get new tasks | New tasks accepted | Use it to |
| --- | --- | --- | --- |
| `pause` | no | yes | Hold work while a dependency is down; nothing is lost |
| `pause` with `"reject_submits": true` | no | no | Halt a queue completely |
| `drain` | yes | no | Let a queue run empty, for example before removing it |
| `resume` | yes | yes | Undo either |

```
POST /v1/queues/payments/pause
{"actor": "alice@example.com", "reason": "bank API maintenance until 14:00"}
```

The answer is the queue's config, with `paused` and `reject_submits`. `actor` is required, either
in the body or as the `X-Actor` header. `reason` is optional.

## What happens

- **Pause takes effect at once.** The next poll gets no task, and the poll answer says
  `"queue_paused": true`. A worker that is long-polling keeps waiting, and gets work as soon as
  the queue is resumed. Tasks already running keep their leases and finish. Their heartbeats
  answer `"queue_paused": true`, so a worker can tell.
- **What waits while paused:** ready tasks, retries whose backoff ended, tasks whose timer fired,
  and the next blocks of multi-block tasks. Start deadlines still count: a task whose
  `start_deadline_ms` passes while the queue is paused expires.
- **Refused submits answer `503 queue_closed`.** That is not the task's fault. `wo-relay` keeps the
  outbox row, and the Kafka bridge doesn't commit the offset; both send it again after the
  resume. The SDKs retry for 15 s, then report the error. A submit whose idempotency key is
  already known still answers `200` with its task, so retries of earlier submits succeed.
  In a batch, each new task of the closed queue gets its own `503`.
- **The state lasts.** It is part of the queue's config in PostgreSQL, so it survives restarts and
  failovers. `PUT /v1/queues/{name}` changes the other settings but keeps `paused` and
  `reject_submits` as they are: a config deploy doesn't resume a queue someone paused.
- A queue that doesn't exist yet can be paused. It is created with the default config.

## Audit log

Every action is recorded in the same transaction: who, when, what, why, and the state it left.

```
GET /v1/audit?queue=payments&limit=50
{"entries": [{"id": 12, "at_ms": 1767225600000, "actor": "alice@example.com", "action": "pause",
  "queue": "payments", "reason": "bank API maintenance until 14:00", "paused": true,
  "reject_submits": false}], "next": 12}
```

Entries are listed newest first. Pass `next` as `before` for older entries. With PostgreSQL the
log (`wo_audit`) is kept until you delete rows yourself; in memory, the newest 10,000 are kept.
Each action is also logged under the target `wo::audit`.

## Metrics

| Metric | Meaning |
| --- | --- |
| `wo_queue_controls_total{queue, action}` | Actions taken |
| `wo_queue_paused{queue}` | 1 while paused |
| `wo_queue_rejecting_submits{queue}` | 1 while new tasks are refused |

`GET /v1/queues` shows `paused` and `reject_submits` per queue as well.
