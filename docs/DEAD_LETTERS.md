# Dead letters and replay

A task that fails for good (its last attempt failed, timed out or lost its lease) leaves a
**dead letter**: how it failed, and the submit it was made with. A multi-block task leaves one
for the whole task, with its plan, not one per block. Cancelled and expired tasks leave none.

Dead letters outlive the task itself (`RETENTION_SECS`): they are kept for
`DEAD_LETTER_RETENTION_SECS`, 7 days by default. With PostgreSQL they are written with the
failure, in the same transaction, and survive restarts and failovers. Without it, the newest
100,000 are kept in memory.

## Listing

```
GET /v1/queues/payments/failed?error=timeout&since_ms=1767225600000&limit=100
```

```json
{
  "tasks": [
    {
      "id": "1b0e…", "queue": "payments", "graph": false,
      "error": "timeout talking to the bank", "attempts": 3,
      "created_at_ms": 1767225601000, "failed_at_ms": 1767225640000,
      "request": {"queue": "payments", "payload": {"order": 7}, "idempotency_key": "order-7", "max_attempts": 3},
      "replays": []
    }
  ],
  "next": "1767225640000.1b0e…"
}
```

| Parameter | Meaning |
| --- | --- |
| `since_ms`, `until_ms` | Failed in `[since_ms, until_ms)`, unix milliseconds |
| `error` | The error contains this text, case ignored |
| `replayed` | `true`: only those replayed; `false`: only those never replayed |
| `limit` | 1 to 1,000, default 100 |
| `after` | `next` of the previous page |

They are listed oldest failure first; failures in the same millisecond are listed by id.

## Replaying one

```
POST /v1/tasks/{id}/replay
```

This makes a new task from the same payload, plan, keys and limits. It answers `201` with the
new task and `"replay_of"`. A task that did not fail answers `409 not_failed`. A task whose dead
letter was purged, or that failed before this version, answers `409 no_dead_letter`.

The replay's idempotency key is `<original key>:replay:<n>`, where `n` counts the replays made so
far. If the original had no key, the task id takes its place. A replay that is retried, for
example after a timeout, therefore finds the task it already made (`200`, `"created": false`)
and doesn't make another. Each further replay gets the next number. If the original's key had
a TTL of 0, the replay uses the queue's default TTL, so that its key outlives a retry.

## Replaying in bulk

```
POST /v1/queues/payments/failed:replay
{"error": "timeout", "since_ms": 1767225600000, "limit": 500, "dry_run": true}
```

This takes the same filters as listing, oldest first, up to `limit` (1 to 1,000, default 100).
By default it takes only tasks **never replayed**, so calling it again continues where the last
call stopped. Send `"replayed": true` for those already replayed, or `"replayed": null` for all.

With `"dry_run": true`, it lists what it would replay and the key each replay would get. Without
it, every result carries its own status: `201` with the new task, `200` if a replay with that key
already existed, or an error such as `429` when the orchestrator is full. Refused tasks stay
unreplayed, so the next call picks them up.

## Lineage

```
GET /v1/tasks/{id}/lineage
{"id": "1b0e…", "replays": ["7c41…", "90aa…"]}

GET /v1/tasks/7c41…/lineage
{"id": "7c41…", "replay_of": "1b0e…", "replays": []}
```

A replay that fails again is a dead letter of its own. Its listing shows `replay_of`, and it can
be replayed in turn.
