# Moving off a message broker: batch submit, outbox, Kafka bridge

Three tools for services that today publish to a broker and consume with their own code:

| Need | Tool |
| --- | --- |
| Many tasks at once | `POST /v1/tasks:batch`, `submit_batch` in every SDK |
| The task exists if, and only if, my database transaction commits | The outbox table and `wo-relay` |
| Keep producing to Kafka for now | `wo-kafka-bridge` |

## Batch submit

```http
POST /v1/tasks:batch
{"tasks": [{"queue": "emails", "payload": {"to": "a@example.com"}, "idempotency_key": "mail-1"}, ...]}
```

Up to 1,000 tasks per request, each as `POST /v1/tasks` takes it (without `wait_ms`). The answer has one result per
task, in order:

```json
{"results": [
  {"status": 201, "task": {"id": "…", "state": "queued", …}, "created": true},
  {"status": 200, "task": {…}, "created": false},
  {"status": 400, "error": {"code": "invalid_request", "message": "on_failure needs a plan"}}
]}
```

- `201` created, `200` its idempotency key matched an existing task (returned instead), or an error status
  (`400`, `429` when memory is full) for that task alone.
- All accepted tasks are committed together before the answer. If the commit is not confirmed, the whole request
  answers `503`; send it again: with idempotency keys nothing is created twice.
- Tasks are created in the order of the request, so tasks of one concurrency key run in that order.

| SDK | Call |
| --- | --- |
| Rust | `client.submit_batch(&requests).await?` → `Vec<Result<TaskView, ClientError>>` |
| Python | `client.submit_batch([{"queue": "q", "payload": 1}, ...])` → list of `Task` or `ApiError` |
| Go | `client.SubmitBatch(ctx, []wo.Request{...})` → `[]wo.BatchResult{Task, Err}` |
| Java | `client.submitBatch(List.of(NewTask.of("q", 1)))` → `List<BatchResult>` |

The SDKs split larger lists into requests of 1,000, retry transient failures (also `429` of single tasks) for
15 s, and give tasks without a key a random one so that retries are safe.

Speed, durable on PostgreSQL, on a laptop: **about 70,000 tasks per second** with batches of 100 or 1,000
(8 and 4 clients), against 22,000 with single submits from 64 clients.

## Transactional enqueue: the outbox

Write the task into an outbox table **in the same transaction** as your own data. A relay submits what the table
holds and deletes it. If your transaction rolls back, there is no task; if it commits, there will be one.

```sql
BEGIN;
INSERT INTO orders (id, customer) VALUES (42, 'ada');
INSERT INTO wo_outbox (task) VALUES ('{"queue": "orders", "payload": {"order": 42}, "concurrency_key": "ada"}');
COMMIT;
```

From Rust, `wo_outbox::enqueue(&mut *tx, "wo_outbox", &request)` does the insert.

Run the relay next to your service:

```bash
OUTBOX_DATABASE_URL=postgres://.../shop ORCH_URL=http://orch:8080 wo-relay
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `OUTBOX_DATABASE_URL` | required | Your service's database |
| `OUTBOX_TABLE` | `wo_outbox` | The table; `<table>_failed` holds refused rows |
| `OUTBOX_SETUP` | `true` | Create the tables and the trigger that wakes the relay, if missing |
| `OUTBOX_BATCH` | 1000 | Rows per submit |
| `ORCH_URL`, `API_TOKEN` | | As for the SDKs; several addresses with standbys |

Guarantees:

- **At least once, never twice.** A row is deleted only after the orchestrator holds its task. A row sent again
  after a crash has the same idempotency key (`outbox:<table>:<id>`, unless the row sets its own), so it returns
  the first task instead of creating a second.
- **In order.** Rows are sent in id order, and one relay is active per table (others wait on an advisory lock and
  take over when it stops), so tasks of a concurrency key run in the order your service wrote them.
- **Nothing blocks the table.** A row the orchestrator refuses (for example, an invalid plan) is moved to
  `<table>_failed` with the reason.
- **Fast.** New rows wake the relay at once (`LISTEN`/`NOTIFY`); without a notification it looks every second.

Tested by killing the active relay (SIGKILL) 8 times while 3,000 orders were written and run: each order ran once,
and the orders of each key in order.

Other sources implement the `wo_outbox::Source` trait and run with `wo_outbox::Relay`.

## Kafka bridge

Keep producing to Kafka and let the orchestrator run the consumers' work:

```bash
KAFKA_BROKERS=kafka:9092 KAFKA_TOPICS=orders ORCH_URL=http://orch:8080 wo-kafka-bridge
```

Each message becomes a task in the queue named after the topic (`BRIDGE_QUEUE` to change it), with the message
value as payload, the message key as concurrency key, and the idempotency key `kafka:<topic>:<partition>:<offset>`.
Configure the queue with `max_per_key: 1` to run the messages of a key one at a time, in order.

| Variable | Default | Meaning |
| --- | --- | --- |
| `KAFKA_BROKERS`, `KAFKA_TOPICS` | required | Brokers, and topics separated by commas |
| `KAFKA_GROUP` | `wo-bridge` | Consumer group. Run several bridges in one group to share the partitions |
| `BRIDGE_QUEUE` | the topic | Queue for the tasks |
| `BRIDGE_FORMAT` | `payload` | `payload`: the value is the payload (JSON, else a string). `task`: the value is a whole task as JSON |
| `BRIDGE_KEY_AS_CONCURRENCY_KEY` | `true` | Use the message key as concurrency key |
| `BRIDGE_BATCH` | 1000 | Messages per submit |
| `KAFKA_<SETTING>` | | Any librdkafka setting: `KAFKA_SECURITY_PROTOCOL=ssl` sets `security.protocol` |

- Offsets are committed only after the orchestrator holds the tasks. After a crash or a rebalance, messages are
  read again and submitted again, which creates nothing twice.
- Messages of a partition are submitted in offset order, so a key's messages keep their order across crashes and
  rebalances.
- A message the orchestrator refuses is logged and skipped.

Tested with 4,000 messages of 20 keys on 4 partitions and two bridges, one killed three times: each message ran
once, the messages of each key in order.

Build it with the `kafka` feature (it builds librdkafka, which needs a C compiler):
`cargo build --release -p wo-outbox --features kafka`.

## Limits

- Order holds as long as the orchestrator accepts tasks. Without PostgreSQL, a full orchestrator refuses tasks
  with `429`; the relays retry them for 15 s, after which later tasks may get ahead of them.
- An idempotency key protects for the queue's `idempotency_ttl_ms` (7 days by default). A row or message submitted
  again later than that would create a new task.
