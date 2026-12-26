# Tasks, blocks and sub-blocks

A task can be a **plan of blocks** that run in sequence or in parallel. Each block is one execution
that a worker leases, with its own queue, limits, retries and lease. Inside a block, a handler runs
**sub-blocks**: steps whose completion is saved durably, so a retried execution resumes after the last
saved one instead of starting over.

```text
Task (plan, declared up front)
 ├─ Block "validate"                        one leased execution
 ├─ Parallel (join: all, on_failure: fail_fast)
 │   ├─ Block "reserve-stock"
 │   └─ Block "charge"
 └─ Block "ship"
     └─ sub-blocks, run in order by the handler: pick → pack → label (each checkpointed)
```

A task without a plan is a single block: the plain API is unchanged.

Design notes and the trade-offs behind this model are in the
[architecture doc](https://claude.ai/artifact/KSaMuN5B8ste2ma11jEThP), section "Task, block and
sub-block model".

## Submitting a task with a plan

`POST /v1/tasks` with a `plan`. `queue`, `priority`, `max_attempts`, `timeout_ms`, `max_duration_ms` and `retry` are
defaults for the blocks;
`payload` is the task input that every block receives.

```json
{
  "queue": "orders",
  "payload": {"order_id": "o-123", "amount": 100},
  "idempotency_key": "order-o-123",
  "concurrency_key": "account-42",
  "wait_ms": 5000,
  "plan": {"sequence": [
    {"block": {"name": "validate"}},
    {"parallel": {
      "steps": [
        {"block": {"name": "reserve-stock", "queue": "inventory"}},
        {"block": {"name": "charge", "max_attempts": 5, "concurrency_key": "psp"}}
      ],
      "join": "all",
      "on_failure": "fail_fast"
    }},
    {"block": {"name": "ship", "payload": {"carrier": "x"}}}
  ]}
}
```

| Step | Fields |
| --- | --- |
| `{"block": {...}}` | `name` (unique in the task, `[A-Za-z0-9-_.]`), optional `queue`, `payload`, `concurrency_key`, `max_attempts`, `priority`, `timeout_ms`, `max_duration_ms`, `delay_ms`, `retry` ([retry policies](RETRY_POLICY.md)) |
| `{"sequence": [steps]}` | Children run one after another; the first failure fails the sequence and the rest are skipped |
| `{"parallel": {...}}` | `steps`; `join`: `"all"` (default), `"any"`, `{"at_least": n}`; `on_failure`: `"fail_fast"` (default) or `"wait_all"` |

Limits: 1,000 blocks and 32 levels of nesting per task.

The response (and `GET /v1/tasks/{id}`) carries `blocks`: name, state (`pending`, `active`,
`succeeded`, `failed`, `cancelled`, `skipped`), `run_id` (the block's execution, which you can also
`GET`), result and error. When the task succeeds, `result` is a map of block results by name. When it
fails, `error` names the first failed block. `wait_ms` waits for the whole task.

## Rules

- **Sequence**: one child at a time; the first failure fails the sequence and skips the rest.
- **Parallel join**: `all` needs every child; `any` takes the first success and cancels the others;
  `at_least: n` succeeds at `n` and cancels the rest.
- **Parallel on_failure**: `fail_fast` fails as soon as the join can no longer be met and cancels the
  running branches; `wait_all` lets every branch run to its end, then fails. Use it when branches must
  reach a clean end, for example to release what they reserved.
- **Decided is final**: a group that has succeeded or failed never changes, even if a cancelled branch
  finishes successfully a moment later.
- **Retries** are per block (from the block, else the task, else the block's queue). A block fails only
  after its retries.
- **Cancel** (`POST /v1/tasks/{id}/cancel`) skips pending blocks and cancels active ones; workers hear it
  on their next heartbeat.
- **Data**: a block receives `payload` (its own), `task_payload` and `results` (results of blocks that
  already succeeded, by name).
- **Ordering**: a block takes its task's place in line, so tasks already started finish ahead of tasks
  submitted later. Under sustained overload this halves the time of multi-block tasks compared with
  chaining steps as separate tasks; plain tasks submitted later wait correspondingly longer (simulation in
  `crates/wo-core/src/graph_tests.rs`).

## When a task fails: `on_failure`

Beside its `plan`, a task can name steps to run if the plan does not succeed. What they do is up to you:
refund, release, alert.

```json
{
  "queue": "orders",
  "plan": {"sequence": [{"block": {"name": "reserve"}}, {"block": {"name": "charge"}}]},
  "on_failure": {"sequence": [{"block": {"name": "refund"}}, {"block": {"name": "release"}}]}
}
```

- **When**: after the plan failed, or was cancelled after a worker had taken one of its blocks. Not after a
  success, and not if the task expired or was cancelled before any work began. After a success the steps
  show as `skipped`.
- **Only once everything has stopped**: other blocks may still run when one fails. The steps wait until
  those have ended, or their leases have expired, so a refund never races with a charge. Until the steps
  are done the task is `running`, shows its `error`, and keeps its concurrency key.
- **Same guarantees as a plan**: the steps are blocks, with retries, leases, sub-blocks and any nesting.
  They are stored with the task, so they also run after a crash. Names must differ from those in the plan.
- **What they receive**: the task's input, the `results` of the blocks that succeeded, and `failure`:
  `cancelled`, `error`, and `blocks`, those that started and did not succeed, each with its `state`,
  `run_id`, `attempts`, `error` and the `checkpoints` it saved.
- **How the task ends**: still `failed` or `cancelled`, with the original error. If a step fails after its
  retries, the rest is skipped and the error gets `; on_failure: block refund failed: ...` added.
- **Cancel**: cancelling the task does not stop these steps. To stop one, cancel its execution
  (`run_id` of the block).

`on_failure` needs server 0.2.0 or newer. Older servers ignore it without an error, so upgrade the server
before the clients. Going back to 0.1 is only possible once no such task is stored any more; 0.1 refuses to
start otherwise.

A failed block may have done its work: the worker can die, or an answer can get lost, right after the
payment. Do not take "failed" for "did not happen". Ask the other system, using the key the sub-block used:
`<run_id>:<sub-block name>`.

## Concurrency keys at two levels

- **Task key**: `concurrency_key` on a task with a plan is held from its first block to the end of its
  last. Tasks with the same key run one whole task at a time (up to the queue's `max_per_key`), in
  arrival order; different keys run in parallel. A task that is decided early (fail-fast, `any`,
  `at_least`, cancel) keeps its key until its cancelled blocks have stopped on their workers. The task shows `queued` while it waits for its key,
  and ends as `expired` if its `start_deadline_ms` passes first.
- **Block key**: `concurrency_key` on a block limits only that block on its queue, for example one call at
  a time to a fragile downstream.

## Timeouts

A heartbeat keeps a lease alive, so a worker stuck on a call that never answers would hold its block, and
its concurrency key, forever. Time limits end that:

- **`timeout_ms`**: the longest one attempt may run, heartbeats or not. Then the attempt fails with
  `timed out: the attempt took longer than timeout_ms (… ms)` and is retried like any error, after the
  [retry policy](RETRY_POLICY.md)'s wait, until `max_attempts` is used up.
- **`max_duration_ms`**: the longest all attempts together may take, counted from the first start. Then the
  execution fails for good. A retry that could only start after this time is not scheduled.

The worker learns it on its next heartbeat (`409 lease_lost`). The SDKs then tell the handler to stop,
as for a cancel (Go cancels its context; Python and Java set the context's cancel signal), and drop its
result. A handler that ignores the signal keeps running, so its work should be safe to repeat, as for any
retry. A result that arrives before the reaper notices the
timeout (within 100 ms) is still accepted. Deadlines are stored with the execution and survive restarts;
`wo_task_timeouts_total{queue,block,kind}` counts them (`kind` is `attempt` or `total`; `block` is the queue for a task without a plan). Time spent waiting to
start is limited by `start_deadline_ms` instead.

## Timers: delayed start and durable sleep

Long waits (a cool-down, polling a slow system, "try again tomorrow") do not need a worker thread that
sleeps and is lost on a restart.

- **`delay_ms`** on a submit starts the task that long after the submit; with a plan, the whole task
  waits. On a block it waits that long after the block would have started. The task or block shows
  `sleeping` meanwhile and holds nothing: no worker, no permit, and no concurrency key, so other tasks of
  the key run first. It must be shorter than `start_deadline_ms`.
- **`ctx.sleep(name, duration)`** in a handler (Go: `e.Sleep(ctx, name, d)`, then return the error it gives)
  records the sleep under `name`, ends the lease and frees the worker. When the time is up the execution
  is queued again and the handler runs from the start; this time the sleep returns at once. Put work that
  must not repeat before the sleep into sub-blocks: they are skipped the same way. Names are shared with
  sub-blocks.

```python
def remind(ctx):
    ctx.sub_block("send", lambda key: mail.send(ctx.input, key))
    ctx.sleep("wait-a-day", timedelta(days=1))
    return ctx.sub_block("check", lambda key: mail.was_read(ctx.input))
```

A sleeping execution keeps its concurrency key, so the next task of the key still waits for it, and it does
not use up an attempt: it starts again with the same attempt number, and gets a fresh `timeout_ms`.
`max_duration_ms` keeps counting while it sleeps; a sleep that would end after it fails the execution at
once. Cancelling a sleeping execution ends it at once.

Wake-up times are stored with the execution, so sleeps and delays survive restarts of the orchestrator
and of the workers. The reaper fires timers within about 100 ms of their time:
`wo_timer_wake_lag_seconds{queue}` shows how late, and `wo_queue_sleeping{queue}` how many are waiting.
A delay or sleep is at most 365 days.

## Child tasks: dynamic fan-out

A plan is fixed at submit time. When a handler only finds out at run time how much work there is
(one task per record of an uploaded file, for example), it spawns **child tasks** and waits for them.

```rust
async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
    let rows: Vec<Row> = ctx.sub_block("read", |_| read_file(&ctx.payload)).await?;
    let children = rows.iter().map(|r| SubmitRequest {
        queue: "rows".into(),
        payload: json!(r),
        ..SubmitRequest::default()
    }).collect();
    ctx.spawn("rows", children).await?;          // durable; repeats create nothing twice
    let group = ctx.await_all("rows").await?;     // the worker is freed while they run
    if group.outcome == Some(NodeStatus::Failed) { /* a row failed; the rest were cancelled */ }
    let results = ctx.children("rows").await?;   // each child, with its result
    Ok(json!({ "rows": group.succeeded }))
}
```

- **Children are ordinary tasks**, with or without a plan, in any queue, with their own retries,
  limits and keys. A child shows `spawned_by` (parent, group, number); the parent shows its `children`
  groups with counts: `spawned`, `succeeded`, `failed`, `cancelled`, and the join's `outcome`.
- **Spawn** (`POST /v1/tasks/{id}/spawn`, at most 1,000 children per call; the SDK splits larger
  lists): children are numbered in their group in spawn order, and their ids derive from
  (parent, group, number). A child and the group's count are written in one store transaction, so a
  handler that runs again after a crash, a retry or a wait repeats its spawns and only the missing
  children are created. Keep what a run spawns the same on every run. A child cannot set an
  `idempotency_key`, nor take a concurrency key its parent holds on the same queue (the parent's
  own, or its task's if it is a block): the waiting parent keeps that key, so the child could
  never start.
- **Await** (`POST /v1/tasks/{id}/await`): `await_all`, `await_any`, `await_at_least(n)` and
  `on_failure` (`fail_fast`, `wait_all`) work as in a parallel group, over the children spawned so
  far. The first await closes the group to new children. If the join is decided, the call returns
  the group and the handler goes on. If not, the lease ends and the execution is `waiting`: it holds
  no worker or permit, but keeps its concurrency key. When the join is decided it is queued again
  and the handler runs from the start, without using up an attempt; its spawns and the await then
  answer from what is recorded. Put work that must not repeat before them into sub-blocks.
- **Deciding** a join cancels the children still unfinished (`any`, `at_least`, or `fail_fast` after
  a failure). Decided is final; later ends of children only change the counts.
- **When the parent ends** (succeeded without waiting, failed or cancelled), its unfinished children are
  cancelled, unless the group was spawned with `on_parent_close: "abandon"` (`spawn_with` in the
  SDK). Cancelling a waiting parent ends it at once. Children waiting in the store (see
  [paging](PAGING.md)) are loaded and cancelled in the background, 1,000 per round; any missed
  across a restart are cancelled when paging loads them. A decided join also stops children of an
  `abandon` group.
- **The tree**: `GET /v1/tasks/{id}/children?group=rows&start=0&limit=100` lists one group's
  children in order, 1,000 at most per page, with `next` for the next page.
- **Limits**: 100 groups per execution, 1,000,000 children per group. `max_duration_ms` keeps
  counting while the parent waits: when it runs out, the parent fails and its children are
  cancelled (unless abandoned).

`wo_child_joins_total{queue,outcome}` counts decided joins; children count in the per-queue metrics of
their queues, and run in the parent's trace. The Rust SDK supports child tasks; the Go, Java and
Python SDKs do not yet. A server without this feature answers `404` to these calls.

## Sub-blocks: checkpoints, resume, fencing and idempotency

```rust
impl Handler for Orders {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        match ctx.block.as_deref() {
            Some("ship") => {
                let label: Label = ctx.sub_block("label", |key| async move {
                    carrier.create_label(&order, &key).await   // key: same on every attempt
                }).await?;
                ctx.sub_block("notify", |key| async move { notify(&order, &key).await }).await?;
                Ok(json!({"tracking": label.tracking}))
            }
            Some("validate") => validate(&ctx.task_payload).await,
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        }
    }
}
```

- `ctx.sub_block(name, f)` runs `f`, then saves its output with `POST /v1/tasks/{id}/checkpoint`. The
  call returns only after the checkpoint is committed, so a sub-block the handler has moved past is never
  repeated, whether the worker or the orchestrator crashes.
- On a retry the execution receives the checkpoints of earlier attempts; `sub_block` returns the saved
  output without running `f`. Any worker can run the retry.
- **Fencing**: every lease token is strictly larger than the previous one and never reused across
  restarts. Heartbeat, checkpoint and complete with an old token get `409 lease_lost`, so a worker that
  froze and woke up after its lease expired cannot overwrite newer work; the SDK then abandons the
  execution. `ctx.fencing_token` is the token, for downstream systems that can reject stale writers.
- **Idempotency**: a sub-block can still run twice if the worker dies after the side effect but before
  the checkpoint commits. `f` receives a key (`<execution id>:<sub-block name>`) that is the same on every
  attempt; pass it to the system you write to so it can drop the duplicate.
- Sub-blocks are not declared in the plan and work in plain tasks too. Names must be unique within an
  execution; at most 1,000 per execution. A checkpoint also extends the lease.

## Input the store cannot hold

PostgreSQL cannot store NUL characters (`\u0000`), so they are refused with `400 invalid_request` in
payloads, keys, checkpoints, results and error messages. An `idempotency_key` is at most 2,048 bytes.
If a handler returns such a value, the SDK reports the execution as failed instead of retrying it.

## Durability

Blocks are ordinary executions in `wo_tasks` (with `parent_id`, `block` and `checkpoints` columns);
the plan and per-block progress are a snapshot in `wo_task_graphs`. Both are written by the same
group-commit writer, in the same transaction as the change that caused them, so the plan and its blocks
never disagree after a crash. On start the orchestrator restores tasks waiting for their key, running
blocks with their leases, and checkpoints.

## Cost (4 vCPU, everything on one box, Postgres 17)

| Scenario | 1 caller, end-to-end p50 | 200 callers, tasks/s |
| --- | ---: | ---: |
| Plain task | 1.4 ms | 9,600 |
| Plain task, 2 sub-blocks | 2.6 ms | 6,000 |
| 3 blocks in sequence | 1.7 ms | 3,500 |
| 3 blocks, 2 sub-blocks each | 8.3 ms | 1,640 |
| Block, then 3 in parallel, then block | 2.0 ms | 2,300 |

Each block costs a lease and a durable completion; each sub-block costs one durable write. Throughput is
bound by the single store writer (about 12k durable changes per second here). Details and the crash test
in [benchmarks](benchmarks.md).

## Metrics

| Metric | Meaning |
| --- | --- |
| `wo_task_graphs_finished_total{state}` | Tasks with a plan reaching a terminal state |
| `wo_task_graph_total_seconds{state}` | Submit to terminal state for those tasks |
| `wo_checkpoints_total{queue}` | Sub-block checkpoints recorded |
| `wo_child_joins_total{queue,outcome}` | Groups of child tasks whose join was decided |

Blocks also count as executions in all the per-queue metrics. Traces: every block runs in the trace of
the submit call (`execute <queue> <block>` spans), with a `sub-block <name>` span per sub-block.

## Not built yet

- Append-only checkpoint storage: today a checkpoint rewrites the execution's row, which is fine up to
  hundreds of checkpoints per execution.
- Passing large results by reference; today every block receives all earlier results inline.
