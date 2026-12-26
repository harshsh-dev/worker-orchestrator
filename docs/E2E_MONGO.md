# End-to-end test with MongoDB

`crates/mongo-demo` is a client whose workflow has three blocks, each on its own queue:

| Block | Queue (limit) | Work |
| --- | --- | --- |
| `load-order` | `mongo-read` (50) | Read one order by id from MongoDB |
| `price-order` | `api-call` (100) | Call an HTTP API that takes 50 to 150 ms and fails 2% of the time |
| `save-order` | `mongo-write` (50) | Write the price to the same order |

After a run it checks that every order has the right price and was updated exactly once.

```sh
scripts/e2e_mongo.sh build
scripts/e2e_mongo.sh up            # Grafana :3000, Jaeger :16686, Prometheus :9090
scripts/e2e_mongo.sh load 10000
API_LIMIT=300 scripts/e2e_mongo.sh load 10000
scripts/e2e_mongo.sh down          # also deletes this test's databases
```

`WORKERS` sets the number of worker containers (default 3) and `TRACE_SHARE` the share of traces kept
(default 0.05), both for `up`. `load` picks the
share for its own workflows: all of a small run, about 5,000 of a large one (`LOAD_TRACE_SHARE` overrides it). Limits: orchestrator, PostgreSQL and MongoDB 1 CPU each, workers and API
0.5 CPU and 128 MB each, orchestrator 1 GB of memory (Docker allows it another 1 GB of swap).

To look into single workflows, open http://localhost:3000/d/workflows ([how it works](WORKFLOW_UI.md)).

## Results (2026-12-21, Docker Desktop on a 10-core Mac, 8 GB for Docker)

Every order was correct and updated exactly once in every run.

| Run | Time | Workflows/s | End to end p50 / p99 |
| --- | ---: | ---: | --- |
| 1,000 (all traces kept) | 2.0 s | 493 | 0.55 / 1.29 s |
| 10,000 | 11.4 s | 876 | 4.9 / 9.5 s |
| 10,000, one of three workers killed | 18.1 s | 552 | 4.9 / 10.8 s |
| 100,000 | 105 s | 953 | 46 / 92 s |
| 100,000 again at once; orchestrator killed for lack of memory | 126 s | 795 | 48 / 91 s |

What sets the speed, with 20,000 workflows:

| `api-call` limit | Workers (API slots) | Workflows/s |
| ---: | ---: | ---: |
| 100 | 3 (300) | 926 |
| 200 | 3 (300) | 1,479 |
| 300 | 3 (300) | 1,961 |
| 300 | 1 (100) | 885 |

- **Queueing**: the smaller of the queue limit and the workers' free slots decides. The API never saw more
  than its limit in flight, with 85,000 blocks waiting.
- **Allocation**: workers ask for as many blocks as they have free slots, so three equal workers did about
  a third each.
- **Dead worker**: its 34 running blocks went to the others when their 10 s leases expired.

### Adding workers (2026-12-26, version 0.4.0)

20,000 workflows with `API_LIMIT=300`, three runs on one stack while workers were added with
`scripts/e2e_mongo.sh compose up -d --no-build --scale mongo-worker=N mongo-worker`. Peaks are read from
Prometheus while blocks ran.

| Workers (API slots) | Time | Workflows/s | End to end p50 / p99 | Orchestrator peak CPU / memory | Each worker, peak CPU |
| ---: | ---: | ---: | --- | --- | --- |
| 1 (100) | 25.5 s | 786 | 10.4 / 20.0 s | 0.60 of 1 CPU / 266 MB | 0.50 of 0.5 (full) |
| 3 (300) | 9.4 s | 2,127 | 2.7 / 4.6 s | 0.82 of 1 CPU / 381 MB | 0.49 of 0.5 |
| 5 (500) | 8.9 s | 2,239 | 0.7 / 1.75 s | 0.91 of 1 CPU / 426 MB | 0.34 of 0.5 |

![Three runs with 1, 3 and 5 workers](img/e2e-mongo-workers.png)

![100,000 workflows](img/e2e-mongo-100k.png)

One workflow in Jaeger; nearly all of its 1.5 minutes is waiting for the API queue:

![Trace](img/e2e-mongo-trace.png)

## Limits found

- **Orchestrator memory (fixed since).** In the runs above, 100,000 workflows filled the 1 GB and a second
  100,000 right after got the orchestrator killed. It restarted, restored 309,846 executions in 5.9 s and
  finished the run. See below.
- **Grafana's Jaeger data source** gets 404 from the current Jaeger image, which no longer has the API it
  uses. Jaeger's own UI works.

![Out of memory: the gap near the end is the restart](img/e2e-mongo-out-of-memory.png)

## After the memory fix

Even with every task gone, the orchestrator kept over 1 GB. Four changes, none of which shorten how long
finished tasks can be queried:

- The server uses the mimalloc allocator, which returns freed memory to the system.
- Payloads and results are held as JSON text; as parsed objects, even a one-field one takes over 600 bytes.
- A finished task keeps only what the API shows; the rest is in PostgreSQL.
- Tables that grew for a backlog shrink after it.

| 50,000 workflows | Peak | After all expired |
| --- | ---: | ---: |
| Before | 519 MB | 518 MB |
| Finished tasks trimmed, tables shrink | 392 MB | 380 MB |
| Same, with mimalloc | 418 MB | 74 MB |

With all four changes, two runs of 100,000 back to back (`API_LIMIT=300`, so all 600,000 executions were in
memory at once) peaked at 859 MB, without swap or restart, and fell to 124 MB after they expired. Roughly 4 KB per workflow
kept is still the limit: 1 GB does not hold much more than 200,000 workflows of this size.

![Two runs of 100,000 after the fix](img/e2e-mongo-memory-fixed.png)
