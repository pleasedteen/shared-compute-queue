# Persistent Compute Queue

A durable, persisted computation queue that lets an artifact-validation
platform distribute validation work across many **independent worker
processes**. Built with TypeScript + Node.js (no third-party dependencies) and
the built-in `node:sqlite` storage engine.

## What it does

- The platform submits validation requests, queries their status/results,
  cancels unfinished ones, and pages through full history.
- Within a batch, requests with the **same key share one in-flight computation**
  and reuse an already-successful committed result.
- A worker can either submit a final result, or **atomically declare a whole
  group of sub-computations** and pause; sub-computations may derive further
  children. The parent is only re-leasable once every child has succeeded, and
  the resumed lease carries the complete set of child results.
- A declaration that would introduce a dependency **cycle fails the originating
  computation immediately**, every top-level request that depends on it fails
  with the reason visible on query, and the capacity slots are released.
- Multi-layer derivation runs to completion even with a **single worker**.
- Cancelling a request never stops computations that other requests still
  need. A computation with no remaining request is invalidated at once; the
  same key later starts a fresh computation.
- Leases have a TTL: after timeout another process may take over, and only the
  currently valid lease may commit new progress.
- **SIGTERM handoff grace.** A worker process has a unique per-boot `instanceId`
  in addition to its logical `WORKER_ID` name. On SIGTERM it asks the service to
  persist one shutdown confirmation per instance with a first-confirmed deadline
  (`confirmedAt + graceMs`). From that confirmation on, the service grants no new
  leases to that exact process instance, while a **same-named replacement**
  (same `WORKER_ID`, new `instanceId`) keeps leasing normally. Already-granted
  leases stay committable during the grace; a lease becomes takeover-able at
  `min(lease.expiresAt, drain.deadlineAt)`, at which point the old token is
  rejected. The worker keeps driving in-flight claims/reports and exits early
  once they settle (with a grace+slack backstop). Repeated SIGTERMs and a
  service restart both reuse the first deadline (the drain row is durable), and
  the confirmation writes one `worker_drains` row plus one idempotent `ops` row
  per process — never one record per lease. Committed progress, opId receipt
  replay and shared-dependency behavior are unchanged.
- Every mutation is serialized and stamped with a monotonic `seq`, so all
  receipts and query results are explainable by one real commit order.
- Progress is durable: restart restores it, and retrying an operation with the
  same `opId` after a lost response returns the original receipt and applies
  exactly once.
- The number of active top-level requests has a configurable cap; over-capacity
  batches are rejected while already-accepted work keeps deriving. A request
  that can be answered immediately from an already-terminal active node
  (committed success or failure) consumes no capacity slot, so it is still
  accepted when the cap is full; only genuinely new/ongoing work is turned
  away, and a batch is always accepted or rejected as one atomic unit.
- While the active dependency graph is unchanged, lease and cancel work touches
  only active-graph rows/indexes — it does not grow with historical volume.

## Layout

```
src/store.ts    SQLite-backed state machine (graph, leases, retainers, receipts)
src/server.ts   HTTP queue service (single owner of the database)
src/worker.ts   independent worker process; drives everything over HTTP
fixtures/*.json declarative computation behaviors used by the tests
           (handoff-old.json / handoff-new.json drive the SIGTERM replacement
            and restart-handoff scenarios)
test/harness.ts end-to-end scenarios (normal, concurrency, failure recovery)
test/seed-history.ts  fills a database with finished historical requests
bin/run-ts.js   launches a TS entry with the SQLite flag enabled
```

## Requirements

Node.js >= 22.5 (uses built-in TypeScript type stripping and `node:sqlite`).
No `npm install` is needed — there are zero runtime dependencies.

## Starting the service

```bash
# queue service (creates the data directory if missing)
QUEUE_DB=./data/queue.sqlite \
PORT=8080 HOST=127.0.0.1 \
MAX_ACTIVE_REQUESTS=64 \
LEASE_TTL_MS=10000 \
  node bin/run-ts.js src/server.ts
# or: npm run server

# one or more independent worker processes (any machine that can reach the URL)
QUEUE_URL=http://127.0.0.1:8080 \
WORKER_ID=worker-1 \
FIXTURE_PATH=./fixtures/main.json \
POLL_MS=100 LEASE_TTL_MS=10000 \
  node bin/run-ts.js src/worker.ts
# or: npm run worker
```

Environment variables:

| variable               | default                 | meaning                                        |
| ---------------------- | ----------------------- | ---------------------------------------------- |
| `QUEUE_DB`             | `./data/queue.sqlite`   | SQLite file (WAL mode, `synchronous=FULL`)     |
| `PORT` / `HOST`        | `8080` / `127.0.0.1`    | listen address                                 |
| `MAX_ACTIVE_REQUESTS`  | `64`                    | cap on non-terminal top-level requests         |
| `LEASE_TTL_MS`         | `10000`                 | lease time-to-live; also the default worker TTL|
| `QUEUE_URL` (worker)   | `http://127.0.0.1:8080` | queue base URL                                 |
| `WORKER_ID` (worker)   | `worker-<pid>`          | identity shown on leased rows                  |
| `FIXTURE_PATH` (worker)| none (default behavior) | JSON map of key -> computation behavior        |
| `POLL_MS` (worker)     | `100`                   | idle poll interval                             |
| `WORKER_CONCURRENCY`   | `1`                      | parallel leases handled by one worker process |
| `WORKER_INSTANCE_ID` (worker) | generated `WORKER_ID-<pid>-<random>` | stable identity of one process boot; drain gating keys on it, not on `WORKER_ID` |
| `WORKER_DRAIN_GRACE_MS` (worker) | `10000`       | handoff grace requested at SIGTERM (also accepted as `SHUTDOWN_GRACE_MS`); the service stores the first-confirmed deadline |

### Worker fixture behaviors

```jsonc
{ "type": "value",  "result": <json> }
{ "type": "fail",   "code": "X", "message": "m" }
{ "type": "fanout", "childKeys": ["a","b"], "aggregate": "sum" | "object" }
{ "type": "flaky",  "failFirst": 2, "result": <json> }   // abandons for attempts <= N
{ "type": "sleep",  "ms": 300, "result": <json> }
{ "type": "crashOnce", "result": <json> }                // hard exit on first attempt
```
A `"*"` entry is the fallback for keys without an explicit entry.

## HTTP interface

All mutating requests take an **`opId`** (client-generated idempotency key).
Repeating the same `opId` returns the original receipt with `"replay": true`
and the same `seq`, and never applies twice. Every receipt envelope is
`{ seq, opId, kind, replay, receipt }`.

### Platform endpoints

**Submit a batch** — `POST /requests`
```jsonc
{ "opId": "op-1", "keys": ["artifact-a", "artifact-a", "artifact-b"] }
// 200 -> { seq, opId, kind:"submit", replay:false,
//          receipt:{ items:[ {key, requestId, state, result, error, duplicateInBatch}, ... ] } }
// 503 CAPACITY_FULL when active + batch size would exceed the cap (whole batch rejected)
```

**Get one request** — `GET /requests/:requestId`
```jsonc
{ requestId, opId, key, state: "queued|running|succeeded|failed|cancelled",
  result, error: {code,message,detail}|null, createdAt, finishedAt, seq }
```

**History (newest first)** — `GET /requests?limit=50&cursorSeq=<seq>&cursorRequestId=<id>`

Keyset pagination on the unique tuple `(seq, requestId)` — requests in one batch
share a `seq`, so a plain seq cursor would skip the rest of the batch.
```jsonc
{ requests: [ ...RequestView ],
  nextCursor: { "seq": 12, "requestId": "req_..." } | null }
```
Pass the tuple back as `cursorSeq` and `cursorRequestId` to fetch the next page.

**Cancel** — `POST /cancel`
```jsonc
{ "opId": "op-2", "requestId": "req_..." }
// cancels when active; returns the terminal state unchanged if already finished
```

**Fetch a raw operation receipt** — `GET /ops?opId=op-1` (404 `UNKNOWN_OP` if unknown)

**Health / counters** — `GET /health` -> `{ ok, requests, activeRequests, activeNodes, ops }`

### Worker endpoints

**Lease** — `POST /worker/lease`
```jsonc
{ "workerId": "w1", "instanceId": "w1-4821-9f3a2c", "ttlMs": 10000 }
// 204 when nothing is runnable (or when this exact instance has confirmed
// shutdown and is inside its drain), otherwise:
// 200 { seq, lease: { leaseId, nodeKey, payload, attempt, childResults,
//                     expiresAt, instanceId } }
```
`instanceId` is the per-process identity (the worker sends one automatically;
calls without it behave as before and are not drain-gated). Expired leases and
leases of drain-deadline-elapsed instances are reclaimed to `runnable` first
(also by a periodic sweep), so a timed-out or grace-expired lease can be
stolen. `attempt` increments on each lease.

**Confirm shutdown / handoff drain** — `POST /worker/shutdown`
```jsonc
{ "opId": "shutdown-w1-4821-9f3a2c",
  "workerId": "w1", "instanceId": "w1-4821-9f3a2c", "graceMs": 10000 }
// 200 -> { seq, opId, kind:"shutdown", replay:false,
//          receipt: { instanceId, workerId, confirmedAt, graceMs, deadlineAt, confirmSeq } }
```
The first confirmation for an `instanceId` persists one `worker_drains` row and
the receipt's `deadlineAt = confirmedAt + graceMs`. Repeating the same `opId`
replays the original envelope; re-confirming the same instance with a fresh
`opId` also returns the first deadline as a replay and writes no new drain row.
A service restart reads the same row and keeps the deadline. While
`deadlineAt` is in the future the instance's existing leases remain valid
(their own TTL is the other bound); once `min(leaseExpiresAt, deadlineAt)`
passes the leases are reclaimed and old tokens get `409 LEASE_OBSOLETE`.

**Complete** — `POST /worker/complete`
```jsonc
{ "opId": "op-3", "leaseId": 7, "nodeKey": "k",
  "outcome": { "ok": true,  "result": <json> } }
// or     { "ok": false, "error": { "code", "message" } }
// 409 LEASE_OBSOLETE if the token is unknown, no longer current, expired,
// or its owning instance's drain grace deadline has passed
```
A success finalizes requests rooted at the node and resumes waiting parents;
a failure propagates up the graph, failing every dependent top-level request.
A completion already committed under an opId still replays its original receipt
even if the lease has since been taken over.

**Declare sub-computations (atomic)** — `POST /worker/declare`
```jsonc
{ "opId": "op-4", "leaseId": 7, "nodeKey": "parent", "childKeys": ["c1","c2"] }
// parent becomes "waiting"; all children become runnable in one transaction.
// A cycle -> 200 receipt with state "failed" and receipt.cycle {code:"CYCLE",...};
// dependent requests fail and their slots are released.
```

**Abandon (transient retry)** — `POST /worker/abandon`
```jsonc
{ "opId": "op-5", "leaseId": 7, "nodeKey": "k", "reason": "transient" }
// node returns to "runnable" without being marked failed; next lease retries it.
```

**Active graph (observability)** — `GET /debug/active`
```jsonc
{ nodes: [{nodeKey,state,retain,attempt,result,error,leaseId,workerId,instanceId,leaseExpiresAt}],
  edges: [{parent, child}] }
```

**Drain confirmations (observability)** — `GET /debug/drains`
```jsonc
{ drains: [{ instanceId, workerId, confirmedAt, graceMs, deadlineAt, confirmSeq }] }
```

## How the active graph stays small and fast

- `nodes` holds only computations currently needed; `edges` only active edges;
  `request_roots` links live requests to their roots. Finished history lives in
  `requests` / `ops` and is never read by the hot path.
- Each node has a `retain` counter = live requests rooted at it + incoming
  edges from active parents. When it reaches zero the node is deleted and the
  release cascades through the graph (cancellation, failure, and success all
  flow through this one mechanism), so orphans cannot accumulate.
- Leasing uses `idx_nodes_state`; retainer/edge lookups use covering indexes.
  With the dependency graph unchanged, lease and cancel work is independent of
  the number of historical rows (verified by `EXPLAIN QUERY PLAN` and a 20k-row
  history scenario in the test suite).

## Concurrency and ordering model

The service is one process and the sole database writer. Every mutation runs in
`BEGIN IMMEDIATE` behind an in-process mutex and gets the next monotonic `seq`
from the `meta` table. The resulting total order is exactly the order in which
clients observe commits; receipts carry the `seq` so any interleaving can be
reconstructed. Idempotent replays return the stored `seq` rather than taking a
new one.

## Test command

```bash
npm test            # node bin/run-ts.js test/harness.ts
```

Spawns real queue servers and real independent worker processes (including
hard-killed and replacement workers), and prints readable PASS/FAIL output for
thirteen scenarios covering the happy path with one worker, same-key sharing,
cycles, cancellation, lease takeover and stale-token rejection, idempotency and
concurrency, restart durability, crash/flaky recovery, capacity plus
history-independent performance, and the SIGTERM handoff grace trio: delayed
late replies settling inside the grace with early clean exit, same-name
replacement takeover at `min(lease TTL, grace deadline)` on both orderings, and
protocol edge cases plus restart handoff with the first-confirmed deadline
preserved and per-instance record-count bounds. It finishes in about 30 seconds
on Node 22.

Seed a large finished history on demand:

```bash
node bin/run-ts.js test/seed-history.ts ./data/big.sqlite 20000
```
