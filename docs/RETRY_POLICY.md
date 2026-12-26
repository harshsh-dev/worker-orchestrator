# Retry policies

A failed attempt is retried while attempts are left. How long it waits, how many attempts
it gets and which errors are final can be set per task and per block, beside the queue's
`max_attempts` and `retry_backoff_ms`.

```json
POST /v1/tasks
{
  "queue": "payments",
  "retry": {"initial_ms": 500, "multiplier": 3, "max_ms": 30000, "max_attempts": 6,
            "non_retryable_errors": ["ValidationError", "CardDeclined"]},
  "plan": {"sequence": [
    {"block": {"name": "reserve"}},
    {"block": {"name": "charge", "retry": {"initial_ms": 2000, "max_attempts": 10}}}
  ]}
}
```

| Field | Meaning | Default |
|---|---|---|
| `initial_ms` | Wait before the second attempt (1 ms to 30 days) | The queue's `retry_backoff_ms` |
| `multiplier` | Each further wait is this many times the one before (1 to 100) | 2 |
| `max_ms` | Longest wait (1 ms to 30 days) | 60 s, or `initial_ms` if longer |
| `max_attempts` | Attempts in all, the first included (1 to 10,000). Same as `max_attempts` beside `retry`: set one, or both to the same value | The queue's `max_attempts` |
| `non_retryable_errors` | Up to 100 texts. A failure whose error **starts with** one of them is final, even if the worker reported it as retryable | None |

The wait before attempt *n*+1 is `initial_ms × multiplier^(n−1)`, at most `max_ms`. A
multiplier of 1 waits the same each time.

## Which setting wins

Each field is resolved on its own, from the first level that sets it:

1. the block's `retry` (or the block's `max_attempts`),
2. the task's `retry` (or the task's `max_attempts`),
3. the queue's settings, then the defaults above.

So a block that sets only `initial_ms` keeps its task's `non_retryable_errors`. A task without
a plan uses its own `retry`.

## Matching errors

The match is on the start of the error text a worker reports, so name what comes first:

| SDK | A thrown error is reported as | To make it final |
|---|---|---|
| Python | `"ValueError: message"` (class name, then message) | `"ValueError"` |
| Java | `Throwable.toString()`: `"com.acme.ValidationException: message"` | `"com.acme.ValidationException"` |
| Go | `err.Error()` | the start of that message |
| Rust | the handler error's message | the start of that message |

Errors that are already final (Python `FatalError`, Java `FatalException`, Go `wo.Fatal`, a
non-retryable Rust error) are never retried, whatever the policy. Expired leases and timeouts
are retried while attempts are left; `non_retryable_errors` only applies to errors that
workers report.

## Seeing the policy

Task details (`GET /v1/tasks/{id}`) show the policy in effect, every field resolved, and while
the task waits for a retry, when the next attempt starts:

```json
{
  "id": "…", "state": "retry_wait", "attempt": 2, "max_attempts": 6,
  "retry": {"initial_ms": 500, "multiplier": 3.0, "max_ms": 30000, "max_attempts": 6,
            "non_retryable_errors": ["ValidationError", "CardDeclined"]},
  "next_retry_at_ms": 1798294127466
}
```

A multi-block task shows the defaults its blocks inherit; each block execution
(`GET /v1/tasks/{block id}`) shows its own.

## Durability

A task's own settings are stored with it (`wo_tasks.retry`); a multi-block task keeps its
default and its blocks' settings in its plan. After a restart or a failover, waits, attempts
and non-retryable errors are the same as before. A replayed dead letter keeps its policy.

## SDKs

```python
from worker_orchestrator import block, retry_policy
client.submit("payments", plan=block("charge", retry=retry_policy(initial_ms=2000, max_attempts=10)),
              retry=retry_policy(non_retryable_errors=["ValidationError"]))
```

```go
client.Submit(ctx, wo.Request{Queue: "payments",
	Plan:  wo.Block("charge", wo.Retry(wo.RetryPolicy{InitialMs: 2000, MaxAttempts: 10})),
	Retry: &wo.RetryPolicy{NonRetryableErrors: []string{"invalid amount"}}})
```

```java
client.submit("payments", null,
        block("charge").retry(new RetryPolicy().initialMs(2000).maxAttempts(10)),
        new TaskOptions().retry(new RetryPolicy().nonRetryableErrors(ValidationException.class.getName())));
```

In Rust, set `retry` on `SubmitRequest` or `BlockSpec` with a `wo_sdk::RetryPolicy`.
