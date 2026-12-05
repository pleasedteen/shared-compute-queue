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
import { randomBytes } from "node:crypto";
import path from "node:path";

interface Lease {
  leaseId: number;
  nodeKey: string;
  payload: unknown;
  attempt: number;
  childResults: Record<string, unknown>;
  expiresAt: number;
  instanceId?: string | null;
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
const leaseTtlMs = Number(process.env.LEASE_TTL_MS || 10_000);

// Stable identity of THIS process boot. WORKER_ID is a logical name that a
// replacement process may reuse ("same-name replacement"); instanceId is unique
// per process and is the key the service uses for the shutdown-drain gate.
// Tests may pin it via WORKER_INSTANCE_ID for deterministic assertions.
const instanceId =
  process.env.WORKER_INSTANCE_ID ||
  `${workerId}-${process.pid}-${randomBytes(6).toString("hex")}`;

// Hand-off grace requested at SIGTERM: the service records the first-confirmed
// deadline (confirmation time + this value). Already-granted leases stay valid
// until min(their own TTL, that deadline); the worker finishes in-flight work
// and exits as soon as claims/reports settle, or at the safety backstop.
const drainGraceMs = (() => {
  const v = Number(process.env.WORKER_DRAIN_GRACE_MS || process.env.SHUTDOWN_GRACE_MS || 10_000);
  return Number.isFinite(v) && v >= 100 ? v : 10_000;
})();

const shutdownOpId = `shutdown-${instanceId}`;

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

async function api(path: string, body: unknown, retry = 4): Promise<{ status: number; body: any }> {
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
      // Bounded backoff so a service restart (or a lost connection) is ridden
      // out while the opId keeps every retry idempotent.
      await new Promise((r) => setTimeout(r, Math.min(500, 100 * (attempt + 1))));
    }
  }
  throw lastErr instanceof Error ? lastErr : new Error(String(lastErr));
}

function opIdFor(lease: Lease, action: string): string {
  // Deterministic per (lease, action): a retried POST after a lost response
  // returns the original receipt and never double-applies.
  return `op_${workerId}_${lease.nodeKey}_${lease.leaseId}_${action}`;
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

// ------------------------------------------------------------- graceful drain
//
// On SIGTERM the worker (1) stops polling for new leases, (2) asks the service
// to persist its handoff confirmation (one durable record keyed by this
// process instance, first deadline wins), and (3) keeps driving every lease
// it already holds until its progress receipt settles. It exits early as soon
// as both in-flight lease claims and task handlers are结清; a backstop timer
// guarantees exit at the grace window plus slack even if a call is stuck.

let stopping = false;
let claimsInFlight = 0;
let handlersInFlight = 0;
let shutdownSettled = false;
let shutdownAck: { deadlineAt: number; graceMs: number } | null = null;
let exitBackstop: NodeJS.Timeout | null = null;

function maybeExitAfterDrain(): void {
  if (!stopping) return;
  // Wait for the confirmation round-trip too: the service must have recorded
  // the drain before we disappear (the POST is idempotent and retried).
  if (!shutdownSettled || claimsInFlight > 0 || handlersInFlight > 0) return;
  if (exitBackstop) clearTimeout(exitBackstop);
  log("drain-complete", {
    claims: claimsInFlight,
    handlers: handlersInFlight,
    deadlineAt: shutdownAck?.deadlineAt ?? null,
  });
  log("worker-exit", { code: 0, reason: "settled", instanceId });
  process.exit(0);
}

async function confirmShutdown(signal: string): Promise<void> {
  try {
    const { status, body } = await api(
      "/worker/shutdown",
      { opId: shutdownOpId, workerId, instanceId, graceMs: drainGraceMs },
      6,
    );
    if (status === 200 && body?.receipt?.deadlineAt) {
      shutdownAck = {
        deadlineAt: Number(body.receipt.deadlineAt),
        graceMs: Number(body.receipt.graceMs ?? drainGraceMs),
      };
      log("shutdown-confirmed", {
        signal,
        opId: shutdownOpId,
        seq: body.seq,
        replay: body.replay === true,
        instanceId,
        deadlineAt: shutdownAck.deadlineAt,
        graceMs: shutdownAck.graceMs,
      });
    } else {
      log("shutdown-confirm-rejected", { status, error: body?.error ?? body });
    }
  } catch (err) {
    log("shutdown-confirm-error", { message: err instanceof Error ? err.message : String(err) });
  } finally {
    shutdownSettled = true;
    maybeExitAfterDrain();
  }
}

function onSignal(signal: string): void {
  if (stopping) {
    // Repeated SIGTERM (or SIGINT while draining) must not move the deadline
    // or start a second confirmation flow; the first confirmation stands.
    log("shutdown-signal-again", { signal, instanceId, claims: claimsInFlight, handlers: handlersInFlight });
    return;
  }
  stopping = true;
  log("stopping", {
    signal,
    pid: process.pid,
    instanceId,
    graceMs: drainGraceMs,
    claims: claimsInFlight,
    handlers: handlersInFlight,
  });
  // Safety net: the service retires this instance's tokens at the confirmed
  // deadline regardless; the process must not outlive the window by more than
  // slack for a final in-flight report attempt.
  exitBackstop = setTimeout(() => {
    log("worker-exit", {
      code: 0,
      reason: "grace-backstop",
      instanceId,
      claims: claimsInFlight,
      handlers: handlersInFlight,
    });
    process.exit(0);
  }, drainGraceMs + 2000);
  // The timer is intentionally ref'd (default): a wedged request must not keep
  // the process alive past the handoff window.
  void confirmShutdown(signal);
  maybeExitAfterDrain();
}

async function main(): Promise<void> {
  await loadFixture();

  process.on("SIGINT", () => onSignal("SIGINT"));
  process.on("SIGTERM", () => onSignal("SIGTERM"));

  log("started", {
    baseUrl,
    concurrency,
    pollMs,
    fixture: fixturePath || "<default>",
    pid: process.pid,
    instanceId,
    leaseTtlMs,
    drainGraceMs,
  });

  while (!stopping || claimsInFlight > 0) {
    if (handlersInFlight >= concurrency) {
      await sleep(pollMs);
      continue;
    }

    // Count the lease claim itself: a SIGTERM arriving while the lease POST is
    // in flight must let that claim settle. If it yields a lease, the claim
    // count is transferred to the handler count synchronously below so an
    // already-granted task is never abandoned by an early exit.
    let res: { status: number; body: any };
    claimsInFlight++;
    try {
      res = await api("/worker/lease", { workerId, instanceId, ttlMs: leaseTtlMs });
    } catch (err) {
      log("lease-error", { message: err instanceof Error ? err.message : String(err) });
      claimsInFlight--;
      maybeExitAfterDrain();
      await sleep(pollMs * 5);
      continue;
    }
    claimsInFlight--;

    if (res.status === 204 || !res.body?.lease) {
      maybeExitAfterDrain();
      await sleep(stopping ? 0 : pollMs);
      continue;
    }

    // A lease granted to a claim that was already in flight at SIGTERM is an
    // already-issued task: keep processing it inside the grace window.
    const lease = res.body.lease as Lease;
    handlersInFlight++;
    void handleLease(lease)
      .catch((err) => log("handler-error", { message: err instanceof Error ? err.message : String(err) }))
      .finally(() => {
        handlersInFlight--;
        maybeExitAfterDrain();
      });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
