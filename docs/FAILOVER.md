# Failover

Run two or more orchestrators on the same PostgreSQL database. One leads and serves; the others wait as warm
standbys and take over by themselves when the leader dies, hangs or loses its network. Clients and workers that
know all the addresses follow the leader without being reconfigured.

```mermaid
flowchart LR
    C[Clients and workers<br/>ORCH_URL=http://a:8080,http://b:8080] --> A[Orchestrator a<br/>leader]
    C -. 503 not_leader .-> B[Orchestrator b<br/>standby]
    A -- writes, lease --> P[(PostgreSQL)]
    B -- watches the lease --> P
```

## Start a standby

Start the same binary with the same `DATABASE_URL` again, on another host or port. Nothing else is needed:

```bash
DATABASE_URL=postgres://... BIND_ADDR=0.0.0.0:8080 NODE_ID=orch-a wo-server   # leads
DATABASE_URL=postgres://... BIND_ADDR=0.0.0.0:8080 NODE_ID=orch-b wo-server   # waits
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `LEADER_LEASE_MS` | 5000 (at least 500) | How long leadership lasts without renewal. The leader renews every third of it. A hung leader is replaced after about this long |
| `NODE_ID` | host name and process id | Name of this orchestrator in logs and in the `wo_owner` table |
| `EXIT_WHEN_REPLACED` | `true` | A leader that finds it was replaced, or whose background task failed, exits with code 3, so that its supervisor restarts it as a standby. With `false` it stays up, serving nothing, and answers `503` |

A standby answers:

| Path | Leader | Standby |
| --- | --- | --- |
| `GET /healthz` | `200` | `200 standby` |
| `GET /readyz` | `200 leader` | `503 not leader` |
| `/v1/...` | the API | `503 {"error":{"code":"not_leader"}}`, safe to send again elsewhere |

Use `/readyz` for a load balancer or a Kubernetes readiness probe, and `/healthz` for liveness. The gauge
`wo_leader` is 1 on the leader.

A leader stops leading if one of its background tasks (the store writer, the pager, key lookup or a
purge) panics: carrying on without it would accept work it cannot persist. `/healthz` and `/readyz`
then answer `503` with the task's name (`background task failed: store writer`), it stops renewing its
lease so a standby takes over, and it exits as above.

## Point clients at all orchestrators

Either give every client the addresses of all orchestrators, separated by commas:

```bash
ORCH_URL=http://orch-a:8080,http://orch-b:8080
```

or one stable address: a load balancer or a Kubernetes Service that only routes to pods whose `/readyz` is `200`.

With several addresses, all SDKs (Rust, Java, Python, Go) send a request to the address that answered last. When
it cannot be reached or answers `503 not_leader`, they send the same request to the next one; both are safe to
resend, since nothing was done. Submits keep retrying for 15 s, longer than a failover takes. Workers keep polling
until a leader answers, and finish the tasks they hold: heartbeats and completions go to the new leader, which
knows those leases.

## How it works

- **Election.** Leadership is the row in `wo_owner`: an `epoch`, the `holder` and `leader_until`. A standby
  takes over when the lease has run out, by raising the epoch with a compare-and-set, so that of several
  standbys exactly one wins.
- **Fast detection of a dead leader.** The leader also holds a PostgreSQL advisory lock on a connection of its
  own. When its process dies, PostgreSQL drops the lock at once and a standby, which tries for it every 250 ms,
  takes over without waiting for the lease. TCP keepalives on that connection (5 s, then 3 probes 2 s apart)
  catch a host that vanished without closing it.
- **A hung or cut-off leader.** If the lease runs out while the leader's connections are still open, the standby
  ends that leader's sessions (`pg_terminate_backend`, which needs the same database user or
  `pg_signal_backend`) and takes over.
- **Fencing.** Every write checks the epoch in the same transaction. A replaced leader can no longer commit
  anything, even if it wakes up in the middle of a write.
- **Self-fencing.** A leader serves only until `lease - lease/10` after its last successful renewal, timed from
  when it asked. If it cannot renew in time (PostgreSQL unreachable, process paused), it stops handing out tasks
  and answers `503` before any standby can take over, so two orchestrators never serve at once.
- **Clean stop.** On `SIGTERM` the leader stops taking requests, flushes, and gives up its lease; a standby takes
  over within about 250 ms.

## Recovery objectives

- **RPO = 0.** A `2xx` answer means the change is committed in PostgreSQL, and the new leader loads everything
  committed. No acknowledged task, result, checkpoint or lease is lost.
- **RTO**, with the default lease of 5 s, plus the time to load unfinished tasks (8.8 s for 1.12 million, a few ms
  for thousands):

| What happens to the leader | Standby serves after |
| --- | --- |
| Clean stop (`SIGTERM`, rolling deploy) | about 0.1 to 0.25 s |
| Process dies (crash, `kill -9`, out of memory) | about 0.1 to 0.25 s |
| Process hangs, or loses PostgreSQL or the network | lease to lease + 1/3 lease: 5 to about 7 s |
| Host disappears without closing its connections | about 11 s (TCP keepalive), or the lease, whichever ends first: 5 to 7 s |

Measured with `LEADER_LEASE_MS=2000` in `crates/wo-server/tests/failover.rs`, which runs two real
orchestrators under load: killed leader, standby ready after 0.11 to 0.14 s and the first submit acknowledged
after 0.12 to 0.2 s; hung leader (`SIGSTOP`), standby ready after 1.7 to 2.7 s, and the hung leader exited with
code 3 as soon as it ran again; no acknowledged task lost. A shorter lease fails over faster from hangs, but a
leader that pauses longer than the lease (a long GC-like stall, an overloaded database) loses leadership.

While nobody leads, requests get `503 not_leader` or cannot connect, and the SDKs retry. Running tasks continue
in their workers; their leases are restored by the new leader, so a task whose lease ends during the failover is
retried, as after any worker failure.

## Run it locally

```bash
docker compose -f deploy/docker-compose.yml up --build
docker compose -f deploy/docker-compose.yml kill orchestrator    # the standby takes over
curl localhost:8081/readyz                                       # leader
docker compose -f deploy/docker-compose.yml start orchestrator   # back, as a standby
```

The demo client knows both addresses and keeps going.
