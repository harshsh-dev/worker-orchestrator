# Lien management: two services on the orchestrator

A demo with a real ordering problem. A lien blocks an amount on a bank account.

- **LMS** (lien management system): API and workers. MongoDB collections `liens` (one document per lien, types 1 to 10) and `aggregated_liens` (one per account, with the sum).
- **CBS** (central banking system): balance and one lien total per account. Slow (50 to 150 ms); 2% of its requests fail, half of them *after* the change was applied.

Code: `crates/lien-demo`.

## The workflow

Each create, modify or delete starts one workflow and answers `202` at once:

| Block | Queue | What it does |
|---|---|---|
| `prepare` | `lien-prepare` | Locks the account in `aggregated_liens`, reads its liens, works out the new total |
| `apply-cbs` | `lien-cbs` | Sets that total in the CBS |
| `commit` | `lien-commit` | Changes `liens` and `aggregated_liens` and frees the lock, in one transaction |

The account number is the workflow's `concurrency_key`. The orchestrator holds the key from the first block to the end of the last one, so operations of one account run one by one in arrival order, and different accounts run in parallel. Nothing polls or spins on a lock.

## Run it

```bash
scripts/e2e_lien.sh build
scripts/e2e_lien.sh up
curl -XPOST localhost:8091/accounts -H 'content-type: application/json' -d '{"ids":["acc-1"],"balance":100000}'
curl -XPOST localhost:8090/accounts/acc-1/liens -H 'content-type: application/json' -d '{"type":3,"amount":100}'
curl localhost:8090/accounts/acc-1/aggregate
scripts/e2e_lien.sh load 20000 2000   # operations, accounts; checks every account
scripts/e2e_lien.sh latency 60        # one at a time
scripts/e2e_lien.sh down              # deletes all test data of the project
```

| LMS (port 8090) | |
|---|---|
| `POST /accounts/{account}/liens` | `{"type": 1-10, "amount": n}` |
| `PUT /accounts/{account}/liens/{lien}` | `{"type"?, "amount"?}` |
| `DELETE /accounts/{account}/liens/{lien}` | |
| `GET /accounts/{account}/liens`, `GET /accounts/{account}/aggregate` | The two collections |
| `GET /operations/{id}` | State of one operation |

Changes accept `?wait=true` (answer when finished) and an `Idempotency-Key` header. Dashboard: <http://localhost:3000/d/liens>. An operation's id is its workflow id on the Workflows dashboard.

## What keeps the money right

- **Repeats:** every block can run twice. The CBS answers a repeated request with its first answer; `commit` sees that its operation is already the last one.
- **Late workers:** each operation gets a higher `seq` for its account. The CBS refuses an older one, and `commit` needs the lock and the same `seq`.
- **Outages:** a block is tried again until the CBS or MongoDB answers; that account waits, others go on. Only a definite "no" (lien does not exist, more than the balance) fails an operation, and that frees the lock.
- **The CBS gets the total, not a difference**, so one change can never be added twice.

## Results

Limits: orchestrator 1 CPU, MongoDB 1 CPU (shared by LMS and CBS), three workers with 0.5 CPU each, at most 200 CBS calls at once. The load sends each account's operations without waiting for the earlier ones, and many depend on them (modify or delete a lien still being created). Afterwards every lien, sum and CBS total is compared.

| Run | Operations/s | Accounts correct | Overlapping CBS calls on one account |
|---|---|---|---|
| 20,000 on 2,000 accounts | 946 | 2,000 of 2,000 | 0 |
| 100,000 on 10,000 accounts | 886 | 10,000 of 10,000 | 0 |
| 40,000 on 10,000 accounts, MongoDB with 4 CPUs | 1,693 | 10,000 of 10,000 | 0 |
| 150 on 1 account | 7 | 1 of 1 | 0 |
| 20,000 on 2,000, two workers, orchestrator and CBS killed | 643 to 686 | 2,000 of 2,000 | not measured: the CBS's counters restart with it |

- **Cost of the workflow:** one operation on an idle system takes 130 ms, 12 ms of it outside the CBS (orchestrator, MongoDB and network).
- **One account** is limited by the CBS: 134 ms per operation, 112 ms of it in the CBS. More workers do not help.
- **Many accounts** are limited by MongoDB's CPU here (100%; the orchestrator used about 28%). With 4 CPUs for MongoDB the workers reach their CPU limit next, with the orchestrator at about 70%.

![100,000 operations](img/liens-100k.png)

## Know before using this for real

- **Abandoned transactions.** A worker killed inside a MongoDB transaction leaves the account blocked until MongoDB ends the transaction, after 60 s by default. In the first crash run three accounts stood still for about 100 s. `transactionLifetimeLimitSeconds=5`, below the 10 s lease, solves it.
- **Idempotency keys last as long as finished tasks** (`RETENTION_SECS`, 120 s here). A create sent again later makes a second lien. `GET /operations/{id}` forgets at the same time.
- **Retries pause longer each time, up to 60 s.** After a long outage an account can take that long to go on.
- **Cancelling a workflow** between `apply-cbs` and `commit` leaves the CBS ahead until the account's next operation. The LMS offers no cancel.
