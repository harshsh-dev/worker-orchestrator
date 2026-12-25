# Java SDK

Java 17 or newer. Its only dependency is Jackson. It is not on Maven Central yet, so install it from a
clone of tag `v0.2.0` with `cd sdks/java && mvn install`, then:

```xml
<dependency>
  <groupId>io.github.harshsh-dev</groupId>
  <artifactId>worker-orchestrator</artifactId>
  <version>0.2.0</version>
</dependency>
```

```java
import static io.github.harshshdev.wo.Step.sequence;

Client client = new Client("http://localhost:8080"); // or new Client(url, token)
// With standbys, all addresses: new Client("http://orch-a:8080,http://orch-b:8080")

Worker worker = new Worker(client, "orders")
        .on("load", ctx -> orders.load(ctx.input("orderId")))
        .on("price", ctx -> pricing.price(ctx.result("load", Order.class)))
        .start(); // close() finishes the running tasks

Task task = client.run("orders", Map.of("orderId", "o-123"), sequence("load", "price"));
Price price = task.result("price", Price.class);
```

A complete program is in [`Hello.java`](src/test/java/io/github/harshshdev/wo/Hello.java).
[What all SDKs have in common](../README.md)

## Coming from Temporal

Activities can stay as they are; the workflow class becomes a plan.

| Temporal | Here |
| --- | --- |
| Activity method | A block handler that calls it: `.on("charge", ctx -> payments.charge(...))` |
| Activities called one after another | `sequence("reserve", "charge")` |
| `Async.function` and `Promise.allOf` | `parallel("reserve", "charge")` |
| Task queue | Queue, which also has limits (`configureQueue`) |
| Workflow id | `new TaskOptions().idempotencyKey(id)` |
| `RetryOptions.maximumAttempts` | `block("charge").maxAttempts(5)` |
| `setStartToCloseTimeout` | `block("charge").timeoutMs(10_000)` |
| `setScheduleToCloseTimeout` | `block("charge").maxDurationMs(60_000)`, counted from the first start |
| `ApplicationFailure.newNonRetryableFailure` | `throw new FatalException("...")` |
| `Saga` compensation | `new TaskOptions().onFailure("refund", "release")`; [how it works](../../docs/BLOCKS.md#when-a-task-fails-on_failure) |
| Heartbeat | Automatic |
| `Workflow.sleep(Duration.ofHours(1))` | `ctx.sleep("wait", Duration.ofHours(1))` in the block handler; code before it that must not repeat goes into `ctx.subBlock` |
| Starting a workflow later | `new TaskOptions().delayMs(...)`, or `block("x").delayMs(...)` |

Not available yet: signals and queries, child workflows, cron
schedules, and choosing the next step from a result. A plan is fixed when it is
submitted. A handler can branch inside one block, or submit another task. Leave workflows that depend
on these in Temporal for now.

Let running workflows finish in Temporal, and send only new ones here.
