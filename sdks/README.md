# SDKs

The [Java](java), [Python](python) and [Go](go) SDKs work the same way. The Rust one is in
[`crates/wo-sdk`](../crates/wo-sdk).

| In a handler | Java | Python | Go |
| --- | --- | --- | --- |
| What the task was submitted with | `ctx.input(Order.class)` | `ctx.input` | `e.Input(&order)` |
| Result of an earlier block | `ctx.result("load", Order.class)` | `ctx.results["load"]` | `e.Result("load", &order)` |
| The block's own payload | `ctx.payload(X.class)` | `ctx.payload` | `e.Payload(&x)` |
| A step that is saved | `ctx.subBlock("pay", String.class, key -> ...)` | `ctx.sub_block("pay", lambda key: ...)` | `wo.SubBlock(ctx, e, "pay", func(key string) ...)` |
| Sleep without holding a worker | `ctx.sleep("wait", Duration.ofHours(1))` | `ctx.sleep("wait", 3600)` | `return nil, e.Sleep(ctx, "wait", time.Hour)` (when it is not nil) |
| Fail without another try | `throw new FatalException("...")` | `raise FatalError("...")` | `return nil, wo.Fatal(err)` |
| In an `on_failure` step: what went wrong | `ctx.failure()` | `ctx.failure` | `e.Failure` |
| Was the task cancelled? | `ctx.cancelled()` | `ctx.cancelled` | `ctx.Done()` |

What they do for you:

- Take only as many tasks as there are free slots, and keep their leases while the handlers run.
- Any error is retried until the attempts run out, unless it is marked as fatal.
- A finished result is reported again after a short outage, as long as the lease lasts.
- When the worker stops (SIGTERM), it takes no new tasks and finishes the running ones.
- Submitting is safe to retry: without an idempotency key, a random one is sent, kept only as long as the task.
- With a key of yours, submitting it again returns the first task for 7 days by default, even after the task was
  removed (`archived` is then true). Set `idempotency_ttl_ms` per queue or per submit.
- Many tasks at once: `submitBatch` / `submit_batch` / `SubmitBatch` send 1,000 per request and return a result per
  task. See [batch submit](../docs/OUTBOX.md#batch-submit).

**A step can run twice** if its worker dies before the result is saved. The `key` a sub-block gets is
the same on every attempt: pass it to the system you call, such as a payment provider, so that it can
drop the duplicate.

Handlers get the submitter's `traceparent`, but unlike the Rust SDK these do not send spans of their
own. The orchestrator's part of a trace is there either way.

## When a workflow fails

Name the steps to run then. This is the same workflow in each language:

```java
client.run("orders", order, sequence("reserve", "charge"), new TaskOptions().onFailure("refund", "release"));
```
```python
client.run("orders", order, plan=sequence("reserve", "charge"), on_failure=sequence("refund", "release"))
```
```go
client.Run(ctx, wo.Request{Queue: "orders", Payload: order,
	Plan:      wo.Sequence(wo.Block("reserve"), wo.Block("charge")),
	OnFailure: wo.Sequence(wo.Block("refund"), wo.Block("release"))})
```

A failed charge may still have gone through, if only the answer got lost. So a refund step first asks the
payment provider, with the key the charge used:

```python
@worker.on("refund")
def refund(ctx):
    for failed in ctx.failure.blocks:
        if failed.name == "charge":
            payment = bank.find(failed.idempotency_key("card"))  # charge used ctx.sub_block("card", ...)
            if payment:
                ctx.sub_block("refund", lambda key: bank.refund(payment.id, key))
```

[When exactly these steps run](../docs/BLOCKS.md#when-a-task-fails-on_failure)

## Tests

Start an orchestrator and set `ORCH_URL` (and `API_TOKEN` if it has one). Without `ORCH_URL` the tests
skip themselves.

```sh
cd sdks
(cd java && mvn test)
(cd go && go test -race ./...)
(cd python && PYTHONPATH=. python3 tests/test_sdk.py)

# Every SDK must pass this: speed, broken connections, killed workers.
(cd go && go build -o /tmp/go-worker ./internal/conformance)
PYTHONPATH=python python3 conformance/crash.py /tmp/go-worker
```
