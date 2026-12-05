// Independent worker process. It polls the queue for leases and executes
// computations according to a JSON fixture file. A worker never touches the
// SQLite database directly - everything goes through the HTTP API, so the
// queue service remains the single owner of committed state.
//
// Fixture behavior per node key (falling back to "*"):
//   { "type": "value",  "result": <json> }
//   { "type": "fail",   "code": "X", "message": "m" }
//   { "type": "fanout", "childKeys": ["k1","k2"], "aggregate": "sum"|"object" }
//   { "type": "flaky",  "failFirst": 2, "result": <json> }   // fail attempt<=N
//   { "type": "sleep",  "ms": 300, "result": <json> }
//   { "type": "crashOnce", "result": <json> }                // hard crash first attempt
//
// Re-leased "fanout" nodes arrive with childResults already populated; the
// worker then aggregates and completes the parent.

import { readFile, writeFile, access } from "node:fs/promises";
import path from "node:path";

interface Lease {
  leaseId: number;
  nodeKey: string;
  payload: unknown;
  attempt: number;
  childResults: Record<string, unknown>;
  expiresAt: number;
}

type Behavior =
  | { type: "value"; result: unknown }
  | { type: "fail"; code: string; message: string }
  | { type: "fanout"; childKeys: string[]; aggregate?: "sum" | "object" }
  | { type: "flaky"; failFirst: number; result: unknown }
  | { type: "sleep"; ms: number; result: unknown }
  | { type: "crashOnce"; result: unknown };

const baseUrl = process.env.QUEUE_URL || "http://127.0.0.1:8080";
const workerId = process.env.WORKER_ID || `worker-${process.pid}`;
const pollMs = Number(process.env.POLL_MS || 100);
const concurrency = Number(process.env.WORKER_CONCURRENCY || 1);
const fixturePath = process.env.FIXTURE_PATH || "";
const crashMarkerDir = process.env.CRASH_MARKER_DIR || "";

let fixture: Record<string, Behavior> = {};

function markerPath(nodeKey: string): string {
  return path.join(crashMarkerDir || ".", `${nodeKey.replace(/[^A-Za-z0-9_.-]/g, "_")}.crashed`);
}

async function hasCrashedBefore(nodeKey: string): Promise<boolean> {
  if (!crashMarkerDir) return false;
  try {
    await access(markerPath(nodeKey));
    return true;
  } catch {
    return false;
  }
}

async function loadFixture(): Promise<void> {
  if (!fixturePath) return;
  try {
    fixture = JSON.parse(await readFile(fixturePath, "utf8"));
  } catch (err) {
    console.error(`[${workerId}] failed to load fixture ${fixturePath}:`, err);
    process.exit(2);
  }
}

function behaviorFor(key: string): Behavior {
  return fixture[key] || fixture["*"] || { type: "value", result: { key, computed: true } };
}

function log(event: string, detail: Record<string, unknown>): void {
  console.log(JSON.stringify({ worker: workerId, event, ...detail }));
}

async function api(path: string, body: unknown, retry = 2): Promise<{ status: number; body: any }> {
  let lastErr: unknown;
  for (let attempt = 0; attempt <= retry; attempt++) {
    try {
      const res = await fetch(`${baseUrl}${path}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      const text = await res.text();
      let parsed: any = {};
      if (text) {
        try {
          parsed = JSON.parse(text);
        } catch {
          parsed = { raw: text };
        }
      }
      return { status: res.status, body: parsed };
    } catch (err) {
      lastErr = err;
      await new Promise((r) => setTimeout(r, 50 * (attempt + 1)));
    }
  }
  throw lastErr instanceof Error ? lastErr : new Error(String(lastErr));
}

function opIdFor(lease: Lease, action: string): string {
  // Deterministic per (lease, action): a retried POST after a lost response
  // returns the original receipt and never double-applies.
  return `op_${workerId}_${lease.nodeKey}_${lease.leaseId}_${action}`;
}

let leaseOpCounter = 0;
function newLeaseOpId(): string {
  return `op_${workerId}_lease_${Date.now()}_${leaseOpCounter++}`;
}

async function handleLease(lease: Lease): Promise<void> {
  const b = behaviorFor(lease.nodeKey);
  log("leased", { node: lease.nodeKey, attempt: lease.attempt, behavior: b.type });

  if (b.type === "fanout" && Object.keys(lease.childResults).length === 0) {
    // First visit: declare the whole sub-group atomically and pause.
    const { status, body } = await api("/worker/declare", {
      opId: opIdFor(lease, "declare"),
      leaseId: lease.leaseId,
      nodeKey: lease.nodeKey,
      childKeys: b.childKeys,
    });
    log("declared", { node: lease.nodeKey, status, error: body?.error?.code });
    return;
  }

  if (b.type === "crashOnce" && !(await hasCrashedBefore(lease.nodeKey))) {
    if (crashMarkerDir) {
      // Marker lets tests prove a crash really happened on this node, and
      // also makes "crash once" survive worker replacement: a replacement
      // process sees the marker and completes the work instead of crashing
      // again forever.
      await writeFile(markerPath(lease.nodeKey), String(process.pid));
    }
    log("crash", { node: lease.nodeKey });
    process.exit(7);
  }

  if (b.type === "sleep") {
    await new Promise((r) => setTimeout(r, b.ms));
  }

  if (b.type === "fail") {
    const { status, body } = await api("/worker/complete", {
      opId: opIdFor(lease, "complete"),
      leaseId: lease.leaseId,
      nodeKey: lease.nodeKey,
      outcome: { ok: false, error: { code: b.code, message: b.message } },
    });
    log("failed", { node: lease.nodeKey, status, error: body?.error?.code });
    return;
  }

  if (b.type === "flaky" && lease.attempt <= b.failFirst) {
    // Transient failure: release the lease so the node is re-leased with a
    // higher attempt number instead of being marked permanently failed.
    const { status, body } = await api("/worker/abandon", {
      opId: opIdFor(lease, `abandon_a${lease.attempt}`),
      leaseId: lease.leaseId,
      nodeKey: lease.nodeKey,
      reason: `flaky transient failure on attempt ${lease.attempt}`,
    });
    log("flaky-abandon", { node: lease.nodeKey, attempt: lease.attempt, status, error: body?.error?.code });
    return;
  }

  let result: unknown;
  if (b.type === "fanout") {
    result = b.aggregate === "sum"
      ? Object.values(lease.childResults).reduce((acc: number, v) => acc + Number(v), 0)
      : { node: lease.nodeKey, children: lease.childResults };
  } else {
    result = b.result;
  }

  const { status, body } = await api("/worker/complete", {
    opId: opIdFor(lease, "complete"),
    leaseId: lease.leaseId,
    nodeKey: lease.nodeKey,
    outcome: { ok: true, result },
  });
  log("completed", { node: lease.nodeKey, status, error: body?.error?.code });
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main(): Promise<void> {
  await loadFixture();
  let inFlight = 0;
  let stopping = false;

  const shutdown = (signal: string) => {
    stopping = true;
    log("stopping", { signal, inFlight });
    if (inFlight === 0) process.exit(0);
    setTimeout(() => process.exit(0), 5000).unref();
  };
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  log("started", { baseUrl, concurrency, pollMs, fixture: fixturePath || "<default>" });

  // The lease call is itself an idempotent operation. One opId is minted per
  // lease attempt and reused on every transport-level retry until a definitive
  // response arrives, so a lost response can never make the server hand out a
  // second lease. After a definitive answer the opId is retired: the next poll
  // (and any poll whose replayed receipt is already stale) uses a fresh one.
  let leaseOpId = newLeaseOpId();

  while (!stopping) {
    if (inFlight >= concurrency) {
      await new Promise((r) => setTimeout(r, pollMs));
      continue;
    }
    let res;
    try {
      res = await api("/worker/lease", {
        opId: leaseOpId,
        workerId,
        ttlMs: Number(process.env.LEASE_TTL_MS || 10_000),
      });
    } catch (err) {
      // The response may have been lost after the server committed. Keep the
      // same opId so the next poll replays the original lease instead of
      // acquiring new work.
      log("lease-error", { message: err instanceof Error ? err.message : String(err) });
      await new Promise((r) => setTimeout(r, pollMs * 5));
      continue;
    }

    if (res.status === 204 || !res.body?.receipt?.lease) {
      // Definitive empty answer for this opId. Its receipt is durable: reusing
      // the opId would replay "no work" even after work appears, so retire it.
      leaseOpId = newLeaseOpId();
      await sleep(pollMs);
      continue;
    }

    const lease = res.body.receipt.lease as Lease;
    const isReplay = res.body.replay === true;
    if (isReplay && lease.expiresAt <= Date.now()) {
      // A replayed receipt for a lease that has since expired: the token can
      // no longer commit anything. Retire the old opId and poll with a new one
      // so the current runnable work can be acquired under a fresh lease.
      log("stale-replay", { node: lease.nodeKey, leaseId: lease.leaseId });
      leaseOpId = newLeaseOpId();
      continue;
    }

    // Definitive grant (original or a still-valid replay after a lost
    // response). This opId's job is done; the next poll starts a new one.
    leaseOpId = newLeaseOpId();
    inFlight++;
    void handleLease(lease)
      .catch((err) => log("handler-error", { message: err instanceof Error ? err.message : String(err) }))
      .finally(() => {
        inFlight--;
      });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
