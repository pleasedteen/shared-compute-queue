// End-to-end test harness: normal flow, concurrency and failure recovery.
// Spawns the real queue server and real independent worker processes.
//
// Run:  node bin/run-ts.js test/harness.ts
// Target: readable PASS/FAIL output within 80 seconds.

import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, mkdir, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const RUN_TS = path.join(ROOT, "bin", "run-ts.js");
const FIX = path.join(ROOT, "fixtures");

// ----------------------------------------------------------- output helpers

const C = {
  green: (s: string) => `\x1b[32m${s}\x1b[0m`,
  red: (s: string) => `\x1b[31m${s}\x1b[0m`,
  cyan: (s: string) => `\x1b[36m${s}\x1b[0m`,
  yellow: (s: string) => `\x1b[33m${s}\x1b[0m`,
  dim: (s: string) => `\x1b[2m${s}\x1b[0m`,
};
let failures = 0;
let scenarioCount = 0;

function header(title: string): void {
  console.log("\n" + C.cyan("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"));
  console.log(C.cyan(`  SCENARIO ${++scenarioCount}: ${title}`));
  console.log(C.cyan("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"));
}

function check(name: string, cond: boolean, detail?: unknown): void {
  if (cond) {
    console.log("  " + C.green("✓") + " " + name);
  } else {
    failures++;
    console.log("  " + C.red("✗") + " " + name);
    if (detail !== undefined) console.log("      " + C.dim(typeof detail === "string" ? detail : JSON.stringify(detail)));
  }
}

function eq(a: unknown, b: unknown): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

let opCounter = 0;
function newOpId(prefix: string): string {
  return `${prefix}-${process.pid}-${Date.now()}-${opCounter++}`;
}

// ------------------------------------------------------------ process helpers

interface ProcHandle {
  proc: ChildProcess;
  logs: string[];
  stop: (signal?: NodeJS.Signals) => Promise<void>;
}

function spawnNode(args: string[], env: Record<string, string>, label: string): ProcHandle {
  const proc = spawn(process.execPath, [RUN_TS, ...args], {
    cwd: ROOT,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
    detached: true,
  });
  const logs: string[] = [];
  proc.stdout!.on("data", (d) => {
    for (const line of d.toString().split("\n").filter(Boolean)) logs.push(line);
  });
  proc.stderr!.on("data", (d) => {
    for (const line of d.toString().split("\n").filter(Boolean)) logs.push(`[stderr] ${line}`);
  });
  proc.on("exit", (code, signal) => logs.push(`[${label} exited code=${code} signal=${signal}]`));
  const stop = (signal: NodeJS.Signals = "SIGTERM") =>
    new Promise<void>((resolve) => {
      // Already gone (e.g. an earlier SIGKILL in the same test): resolve at
      // once. Attaching "exit" after the event would otherwise hang forever.
      if (proc.exitCode !== null || proc.signalCode !== null) {
        resolve();
        return;
      }
      proc.once("exit", () => resolve());
      // Kill the whole process group (spawned node + its run-ts.js parent).
      try {
        process.kill(-proc.pid!, signal);
      } catch {
        proc.kill(signal);
      }
      setTimeout(() => {
        if (proc.exitCode === null && proc.signalCode === null) {
          try {
            process.kill(-proc.pid!, "SIGKILL");
          } catch {
            proc.kill("SIGKILL");
          }
        }
      }, 3000).unref();
    });
  return { proc, logs, stop };
}

async function startServer(dir: string, overrides: Record<string, string> = {}): Promise<{
  handle: ProcHandle;
  url: string;
  dbPath: string;
}> {
  await mkdir(dir, { recursive: true });
  const dbPath = path.join(dir, "queue.sqlite");

  // Retry on random-port collisions (EADDRINUSE) instead of failing the run.
  for (let attempt = 0; attempt < 6; attempt++) {
    const port = String(40000 + Math.floor(Math.random() * 20000));
    const handle = spawnNode(["src/server.ts"], {
      QUEUE_DB: dbPath,
      PORT: port,
      HOST: "127.0.0.1",
      MAX_ACTIVE_REQUESTS: "8",
      LEASE_TTL_MS: "2500",
      ...overrides,
    }, "server");
    const url = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 8000;
    while (Date.now() < deadline) {
      if (handle.logs.some((l) => l.includes("EADDRINUSE"))) break;
      try {
        const res = await fetch(`${url}/health`);
        if (res.ok) return { handle, url, dbPath };
      } catch {
        // not up yet
      }
      await new Promise((r) => setTimeout(r, 60));
    }
    await handle.stop().catch(() => {});
  }
  throw new Error("server did not start after port-collision retries");
}

function startWorker(url: string, fixtureName: string, id: string, extra: Record<string, string> = {}): ProcHandle {
  return spawnNode(["src/worker.ts"], {
    QUEUE_URL: url,
    WORKER_ID: id,
    FIXTURE_PATH: path.join(FIX, fixtureName),
    POLL_MS: "60",
    LEASE_TTL_MS: "2500",
    CRASH_MARKER_DIR: extra.CRASH_MARKER_DIR || "",
    ...extra,
  }, id);
}

// --------------------------------------------------------------- http client

async function call(url: string, path: string, body: unknown): Promise<{ status: number; body: any }> {
  const res = await fetch(`${url}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await res.text();
  return { status: res.status, body: text ? JSON.parse(text) : {} };
}

async function get(url: string, path: string): Promise<{ status: number; body: any }> {
  const res = await fetch(`${url}${path}`);
  const text = await res.text();
  return { status: res.status, body: text ? JSON.parse(text) : {} };
}

async function submit(url: string, keys: string[], opId = newOpId("op")) {
  return call(url, "/requests", { opId, keys });
}

async function waitForRequest(url: string, requestId: string, timeoutMs = 15000): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  let last: any;
  while (Date.now() < deadline) {
    const { body } = await get(url, `/requests/${requestId}`);
    last = body;
    if (["succeeded", "failed", "cancelled"].includes(body.state)) return body;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`request ${requestId} did not finish; last=${JSON.stringify(last)}`);
}

async function waitForEmpty(url: string, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { body } = await get(url, "/debug/active");
    if (body.nodes.length === 0) return;
    await sleep(80);
  }
  const { body } = await get(url, "/debug/active");
  throw new Error(`active graph did not drain: ${JSON.stringify(body.nodes.map((n: any) => [n.nodeKey, n.state]))}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

// ---------------------------------------------------------------- scenarios

async function scenario1_HappyPathSingleWorker(url: string): Promise<void> {
  header("normal flow: multi-layer derivation with ONE worker");
  const worker = startWorker(url, "main.json", "w-solo");
  try {
    const { body, status } = await submit(url, ["root"]);
    check("submit accepted", status === 200, body);
    const reqId = body.receipt.items[0].requestId;
    const finalView = await waitForRequest(url, reqId, 20000);
    check("request succeeded", finalView.state === "succeeded", finalView);
    const expected = { node: "root", children: { "layer-a": 3, "layer-b": 40 } };
    check("aggregated result reflects all derived layers", eq(finalView.result, expected), finalView.result);

    // A fresh same-key request reuses the still-active successful computation
    // (the prior request's slot is released at completion, but within the
    // window before GC the node may already have been deactivated; therefore
    // verify the documented semantics by submitting while work is in flight
    // in the next scenarios). Here we verify history + completion instead.
    const hist = await get(url, "/requests?limit=10");
    check("history lists the finished request", hist.body.requests.some((r: any) => r.requestId === reqId));
  } finally {
    await worker.stop();
  }
}

async function scenario2_SharingAndReuse(url: string): Promise<void> {
  header("same-key sharing: in-flight reuse and successful-result reuse");
  const worker = startWorker(url, "main.json", "w-share");
  try {
    // Two requests sharing the same root key, submitted before completion.
    const opA = newOpId("shareA");
    const opB = newOpId("shareB");
    const [r1, r2] = await Promise.all([submit(url, ["parent-one"], opA), submit(url, ["parent-two", "shared-child"], opB)]);
    const oneId = r1.body.receipt.items[0].requestId;
    const twoId = r2.body.receipt.items[0].requestId;
    const sharedReqId = r2.body.receipt.items[1].requestId;

    const [v1, v2, v3] = await Promise.all([
      waitForRequest(url, oneId),
      waitForRequest(url, twoId),
      waitForRequest(url, sharedReqId),
    ]);
    check("parent-one succeeded via shared child", v1.state === "succeeded" && v1.result === 7, v1);
    check("parent-two succeeded via same shared child", v2.state === "succeeded" && v2.result === 7, v2);
    check("direct shared-child request got the shared result", v3.state === "succeeded" && v3.result === 7, v3);

    const active = await get(url, "/debug/active");
    check("active graph drained after all requests finished", active.body.nodes.length === 0, active.body.nodes);

    // Re-submit after GC: same key is recomputed from scratch, not 404.
    const again = await submit(url, ["shared-child"], newOpId("recompute"));
    check("same key accepted again after deactivation", again.status === 200);
    const againView = await waitForRequest(url, again.body.receipt.items[0].requestId);
    check("recomputed result equals 7", againView.state === "succeeded" && againView.result === 7, againView);
  } finally {
    await worker.stop();
  }
}

async function scenario2b_ReuseActiveSucceeded(url: string): Promise<void> {
  header("result reuse: a request for an still-active succeeded node resolves at once");
  const worker = startWorker(url, "cancel.json", "w-reuse");
  try {
    // cancel-root waits on cancel-shared and cancel-slow; cancel-shared finishes
    // quickly but stays active because the waiting parent still retains it.
    const r = await submit(url, ["cancel-root"], newOpId("reuse-root"));
    const rootId = r.body.receipt.items[0].requestId;
    // Wait until the shared child is succeeded while the parent is still waiting.
    const deadline = Date.now() + 8000;
    let ready = false;
    while (Date.now() < deadline) {
      const { body } = await get(url, "/debug/active");
      const child = body.nodes.find((n: any) => n.nodeKey === "cancel-shared");
      const parent = body.nodes.find((n: any) => n.nodeKey === "cancel-root");
      if (child?.state === "succeeded" && parent?.state === "waiting") {
        ready = true;
        break;
      }
      await sleep(60);
    }
    check("shared child succeeded while parent still waiting", ready);

    const before = (await get(url, "/health")).body.activeRequests;
    const reused = await submit(url, ["cancel-shared"], newOpId("reuse-direct"));
    const item = reused.body.receipt.items[0];
    check("new request for active succeeded node resolves immediately", item.state === "succeeded" && item.result === 99, item);
    const view = await waitForRequest(url, item.requestId, 3000);
    check("query returns the reused committed result", view.state === "succeeded" && view.result === 99, view);
    const after = (await get(url, "/health")).body.activeRequests;
    check("immediately-satisfied request consumed no active slot", after === before, { before, after });

    // Cancel the root; the whole subtree (including the succeeded shared node)
    // is then invalidated once nobody needs it.
    await call(url, "/cancel", { opId: newOpId("reuse-cancel"), requestId: rootId });
    await waitForEmpty(url);
    const active = await get(url, "/debug/active");
    check("subtree invalidated after last request cancelled", active.body.nodes.length === 0, active.body);
  } finally {
    await worker.stop();
  }
}

async function scenario3_Cycle(url: string): Promise<void> {
  header("cycle detection: failing op, dependents fail, slots release");
  const worker = startWorker(url, "cycle.json", "w-cycle");
  try {
    const before = (await get(url, "/health")).body.activeRequests;
    const { body, status } = await submit(url, ["alpha", "gamma"], newOpId("cycle"));
    check("cycle batch accepted initially", status === 200, body);
    const ids = body.receipt.items.map((i: any) => i.requestId);
    const views = await Promise.all(ids.map((id: string) => waitForRequest(url, id, 8000)));
    check("all dependent top-level requests failed", views.every((v) => v.state === "failed"), views);
    check("failure reason is CYCLE", views.every((v) => v.error?.code === "CYCLE"), views.map((v) => v.error));
    const after = (await get(url, "/health")).body.activeRequests;
    check("capacity slots released after cycle failure", after === before, { before, after });
    await waitForEmpty(url);
    const active = await get(url, "/debug/active");
    check("cyclic nodes removed from active graph", active.body.nodes.length === 0, active.body);
  } finally {
    await worker.stop();
  }
}

async function waitForLeased(url: string, nodeKey: string, timeoutMs = 5000): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { body } = await get(url, "/debug/active");
    const node = body.nodes.find((n: any) => n.nodeKey === nodeKey && n.state === "leased");
    if (node) return node;
    await sleep(60);
  }
  throw new Error(`node ${nodeKey} never reached leased state`);
}

// ------------------------------------------------------- drain/handoff helpers

function jsonLogs(handle: ProcHandle): any[] {
  const out: any[] = [];
  for (const line of handle.logs) {
    const stripped = line.startsWith("[stderr] ") ? line.slice("[stderr] ".length) : line;
    try {
      out.push(JSON.parse(stripped));
    } catch {
      // non-JSON lifecycle line (exit marker etc.)
    }
  }
  return out;
}

async function waitForLog(
  handle: ProcHandle,
  pred: (event: any) => boolean,
  timeoutMs = 10000,
): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const hit = jsonLogs(handle).find(pred);
    if (hit) return hit;
    await sleep(25);
  }
  throw new Error(
    `expected worker log event not seen within ${timeoutMs}ms; recent logs:\n${handle.logs.slice(-25).join("\n")}`,
  );
}

async function workerPid(handle: ProcHandle): Promise<number> {
  const ev = await waitForLog(handle, (e) => e.event === "started" && typeof e.pid === "number", 8000);
  return ev.pid as number;
}

function killPid(pid: number, signal: NodeJS.Signals): void {
  try {
    process.kill(pid, signal);
  } catch {
    // already exited
  }
}

async function waitForPidGone(pid: number, timeoutMs = 8000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      process.kill(pid, 0);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ESRCH") return;
      throw err;
    }
    await sleep(30);
  }
  throw new Error(`worker pid ${pid} still alive after ${timeoutMs}ms`);
}

async function waitForHandleExit(handle: ProcHandle, timeoutMs = 15000): Promise<void> {
  if (handle.proc.exitCode !== null || handle.proc.signalCode !== null) return;
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("worker launcher did not exit in time")), timeoutMs);
    handle.proc.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

/** Directly signal the real worker process (not the run-ts launcher group). */
async function signalWorker(handle: ProcHandle, signal: NodeJS.Signals = "SIGTERM"): Promise<number> {
  const pid = await workerPid(handle);
  killPid(pid, signal);
  return pid;
}

/** Force-clean a worker: SIGKILL the tracked pid and its process group. */
async function reapWorker(handle: ProcHandle, pid?: number): Promise<void> {
  if (pid !== undefined) {
    killPid(pid, "SIGKILL");
    await waitForPidGone(pid, 3000).catch(() => {});
  }
  await handle.stop("SIGKILL").catch(() => {});
}

async function waitForNodeInstance(
  url: string,
  nodeKey: string,
  instanceId: string,
  timeoutMs = 10000,
): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  let last: any = null;
  while (Date.now() < deadline) {
    const { body } = await get(url, "/debug/active");
    const node = body.nodes.find((n: any) => n.nodeKey === nodeKey);
    last = node;
    if (node && node.state === "leased" && node.instanceId === instanceId) return node;
    await sleep(50);
  }
  throw new Error(`node ${nodeKey} never leased by instance ${instanceId}; last=${JSON.stringify(last)}`);
}

async function waitForServerDown(url: string, timeoutMs = 6000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${url}/health`);
      if (!res.ok) {
        await sleep(50);
        continue;
      }
    } catch {
      return; // connection refused / reset: service is down
    }
    await sleep(50);
  }
  throw new Error(`server at ${url} still reachable after ${timeoutMs}ms`);
}

async function startServerAtPort(
  dir: string,
  port: number,
  overrides: Record<string, string> = {},
): Promise<ProcHandle> {
  await mkdir(dir, { recursive: true });
  const dbPath = path.join(dir, "queue.sqlite");
  for (let attempt = 0; attempt < 8; attempt++) {
    const handle = spawnNode(
      ["src/server.ts"],
      {
        QUEUE_DB: dbPath,
        PORT: String(port),
        HOST: "127.0.0.1",
        MAX_ACTIVE_REQUESTS: "8",
        LEASE_TTL_MS: "2500",
        ...overrides,
      },
      "server",
    );
    const url = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 8000;
    while (Date.now() < deadline) {
      if (handle.logs.some((l) => l.includes("EADDRINUSE"))) break;
      try {
        const res = await fetch(`${url}/health`);
        if (res.ok) return handle;
      } catch {
        // not up yet
      }
      await sleep(60);
    }
    await handle.stop().catch(() => {});
    await sleep(400);
  }
  throw new Error(`server on fixed port ${port} did not start`);
}

async function sqliteScalar(dbPath: string, sql: string, ...params: unknown[]): Promise<number> {
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const row = db.prepare(sql).get(...params) as { n: number };
    return Number(row.n);
  } finally {
    db.close();
  }
}

async function scenario4_Cancel(url: string, dir: string): Promise<void> {
  header("cancellation: needed computations survive, unneeded ones invalidate");
  const worker = startWorker(url, "cancel.json", "w-cancel", { CRASH_MARKER_DIR: dir });
  try {
    const r1 = await submit(url, ["cancel-root"], newOpId("cancel1"));
    const rootReq = r1.body.receipt.items[0].requestId;
    // Wait until the slow child is actually being computed, then cancel the
    // top-level request while work is genuinely in flight.
    await waitForLeased(url, "cancel-slow");
    const cancel = await call(url, "/cancel", { opId: newOpId("cancel-op"), requestId: rootReq });
    check("cancel receipt returned while in flight", cancel.status === 200 && cancel.body.receipt.state === "cancelled", cancel.body);
    const view = await waitForRequest(url, rootReq);
    check("request shows cancelled", view.state === "cancelled");

    // Another request still needs cancel-shared: it keeps running and succeeds.
    const r2 = await submit(url, ["other-root"], newOpId("cancel2"));
    const otherId = r2.body.receipt.items[0].requestId;
    const otherView = await waitForRequest(url, otherId, 10000);
    check("independent request using shared child still succeeds", otherView.state === "succeeded" && otherView.result === 99, otherView);

    await waitForEmpty(url);
    const active = await get(url, "/debug/active");
    check("cancel-only subtree invalidated (no orphan nodes)", active.body.nodes.length === 0, active.body);

    // Same key after cancellation starts a brand new computation.
    const r3 = await submit(url, ["cancel-slow"], newOpId("cancel3"));
    const slowView = await waitForRequest(url, r3.body.receipt.items[0].requestId, 10000);
    check("previously cancelled computation key recomputes on demand", slowView.state === "succeeded", slowView);
  } finally {
    await worker.stop();
  }
}

async function scenario5_LeaseTakeoverAndStaleToken(url: string): Promise<void> {
  header("lease takeover: timeout reassigns; stale lease cannot commit");
  // No worker running here: submit a request, then drive leases by hand.
  const r = await submit(url, ["slow-node"], newOpId("takeover-setup"));
  const reqId = r.body.receipt.items[0].requestId;
  const lease1 = await call(url, "/worker/lease", { workerId: "stale-worker", ttlMs: 400 });
  check("first lease acquired", lease1.status === 200 && lease1.body.lease?.nodeKey === "slow-node", lease1.body);
  const { leaseId, nodeKey } = lease1.body.lease;

  // Trying to complete with a wrong lease id is rejected immediately.
  const bad = await call(url, "/worker/complete", {
    opId: newOpId("bad-lease"),
    leaseId: leaseId + 9999,
    nodeKey,
    outcome: { ok: true, result: "fraud" },
  });
  check("unknown lease token rejected", bad.status === 409 && bad.body.error.code === "LEASE_OBSOLETE", bad.body);

  // Let the lease expire; then another worker takes over.
  await sleep(700);
  const lease2 = await call(url, "/worker/lease", { workerId: "takeover-worker", ttlMs: 4000 });
  check("expired lease is stolen by another worker", lease2.body.lease?.nodeKey === nodeKey, lease2.body);
  check("new lease has a new token", lease2.body.lease.leaseId !== leaseId);

  // The old token must now be refused.
  const stale = await call(url, "/worker/complete", {
    opId: newOpId("stale-lease"),
    leaseId,
    nodeKey,
    outcome: { ok: true, result: "late" },
  });
  check("expired token cannot commit new progress", stale.status === 409 && stale.body.error.code === "LEASE_OBSOLETE", stale.body);

  // New valid lease completes the work.
  const ok = await call(url, "/worker/complete", {
    opId: newOpId("valid-complete"),
    leaseId: lease2.body.lease.leaseId,
    nodeKey,
    outcome: { ok: true, result: { takenOver: true } },
  });
  check("current valid lease commits successfully", ok.status === 200, ok.body);
  await waitForEmpty(url);
}

async function scenario6_IdempotencyAndConcurrency(url: string): Promise<void> {
  header("idempotency and concurrency: one op applies once, receipts replay");
  const workers = [
    startWorker(url, "main.json", "w-c1"),
    startWorker(url, "main.json", "w-c2"),
    startWorker(url, "main.json", "w-c3"),
  ];
  try {
    // Fire the SAME submit opId concurrently from many "client retries".
    const opId = newOpId("idem-submit");
    const responses = await Promise.all(
      Array.from({ length: 6 }, () => call(url, "/requests", { opId, keys: ["leaf-1", "leaf-2"] })),
    );
    const receipts = responses.map((r) => r.body);
    const first = receipts.find((r) => r.replay === false);
    const replays = receipts.filter((r) => r.replay === true);
    check("exactly one original receipt", !!first && receipts.filter((r) => r.replay === false).length === 1);
    check("all retries return the same original receipt", replays.length === 5 && replays.every((r) => eq(r.receipt, first.receipt)));
    check("same seq on every replay", new Set(receipts.map((r) => r.seq)).size === 1);

    const ids = first.receipt.items.map((i: any) => i.requestId);
    const views = await Promise.all(ids.map((id: string) => waitForRequest(url, id)));
    check("batch items each executed once and succeeded", views.every((v) => v.state === "succeeded"), views);

    // Idempotent cancel retry.
    const cancelOp = newOpId("idem-cancel");
    const fresh = await submit(url, ["layer-b"], newOpId("pre-cancel"));
    const target = fresh.body.receipt.items[0].requestId;
    const [c1, c2] = await Promise.all([
      call(url, "/cancel", { opId: cancelOp, requestId: target }),
      call(url, "/cancel", { opId: cancelOp, requestId: target }),
    ]);
    check("duplicate cancel replays same receipt", c1.body.seq === c2.body.seq && (c1.body.replay || c2.body.replay));

    // Concurrent distinct batches: all accepted up to capacity; seqs are a
    // total order consistent across every response.
    const batch = await Promise.all(
      Array.from({ length: 8 }, (_, i) => submit(url, [`concurrent-key-${i}`], newOpId(`conc-${i}`))),
    );
    const statuses = batch.map((r) => r.status);
    check("concurrent batches handled (accepted or explicit capacity error)", statuses.every((s) => s === 200 || s === 503), statuses);
    const seqs = batch.filter((r) => r.status === 200).map((r) => r.body.seq);
    check("commit seqs are unique and ordered", new Set(seqs).size === seqs.length);
    if (statuses.includes(503)) check("capacity rejection carries CAPACITY_FULL", batch.some((r) => r.body?.error?.code === "CAPACITY_FULL"));

    await waitForEmpty(url, 20000);
  } finally {
    await Promise.all(workers.map((w) => w.stop()));
  }
}

async function scenario7_RestartDurability(dir: string): Promise<void> {
  header("restart recovery: durable progress, replay after lost response");
  // Dedicated database for isolation from the other scenarios.
  const { handle: srv, url } = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8" });
  const worker = startWorker(url, "main.json", "w-restart");
  try {
    const submitOp = newOpId("restart-submit");
    const r = await call(url, "/requests", { opId: submitOp, keys: ["root"] });
    const reqId = r.body.receipt.items[0].requestId;
    // Let derivation get underway, then hard-kill the server.
    await sleep(500);
    await worker.stop("SIGKILL");
    await srv.stop("SIGKILL");

    // Restart against the same database file.
    const restarted = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8" });
    const worker2 = startWorker(restarted.url, "main.json", "w-restart2");
    try {
      const view = await waitForRequest(restarted.url, reqId, 20000);
      check("in-flight request recovered and completed after restart", view.state === "succeeded", view);
      check("recovered result matches fixture", eq(view.result, { node: "root", children: { "layer-a": 3, "layer-b": 40 } }), view.result);

      // The lost submit response is retried with the same opId: original
      // receipt comes back, no duplicate request is created.
      const replay = await call(restarted.url, "/requests", { opId: submitOp, keys: ["root"] });
      check("retried op after restart returns stored receipt", replay.body.replay === true);
      check("replayed receipt names the same request", replay.body.receipt.items[0].requestId === reqId);
      const count = (await get(restarted.url, "/health")).body.requests;
      const again = await call(restarted.url, "/requests", { opId: submitOp, keys: ["root"] });
      check("repeated replay creates nothing new", (await get(restarted.url, "/health")).body.requests === count && again.body.replay);
      await waitForEmpty(restarted.url);
    } finally {
      await worker2.stop();
      await restarted.handle.stop();
    }
  } finally {
    // best effort cleanup of first handles
    await worker.stop().catch(() => {});
    await srv.stop().catch(() => {});
  }
}

async function scenario8_CapacityAndHistory(): Promise<void> {
  header("capacity limit, history pagination and history-independent access");
  // Seed a large finished history into a NEW database, then run a server on it.
  const histDir = await mkdtemp(path.join(tmpdir(), "queue-hist-"));
  const histDb = path.join(histDir, "queue.sqlite");
  const seeder = spawnNode(["test/seed-history.ts", histDb, "20000"], {}, "seeder");
  await new Promise<void>((resolve, reject) => {
    seeder.proc.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(seeder.logs.join("\n")))));
    setTimeout(() => reject(new Error("seeder timeout")), 30000).unref();
  });
  const hist = await startServer(histDir, { MAX_ACTIVE_REQUESTS: "3", LEASE_TTL_MS: "2500" });
  const worker = startWorker(hist.url, "main.json", "w-hist");
  try {
    // Capacity: limit 3, a batch of 4 is rejected wholesale.
    const full = await call(hist.url, "/requests", { opId: newOpId("full"), keys: ["a", "b", "c", "d"] });
    check("over-capacity batch rejected with CAPACITY_FULL", full.status === 503 && full.body.error.code === "CAPACITY_FULL", full.body);
    const stillZero = (await get(hist.url, "/health")).body.activeRequests;
    check("rejected batch consumed no slots", stillZero === 0);

    // Accepted requests can still derive and progress under the cap.
    const ok = await call(hist.url, "/requests", { opId: newOpId("under-cap"), keys: ["layer-a"] });
    check("batch within capacity accepted", ok.status === 200, ok.body);
    const view = await waitForRequest(hist.url, ok.body.receipt.items[0].requestId, 15000);
    check("derived work progressed while at the cap", view.state === "succeeded" && view.result === 3, view);

    // While nothing active, new requests again accepted after slot release.
    const after = await call(hist.url, "/requests", { opId: newOpId("after"), keys: ["x", "y", "z"] });
    check("slots released allow new requests", after.status === 200);
    await Promise.all(after.body.receipt.items.map((i: any) => waitForRequest(hist.url, i.requestId)));

    // History pagination over 20k seeded + our own rows.
    const page1 = await get(hist.url, "/requests?limit=100");
    check("history page size respected", page1.body.requests.length === 100);
    check("tuple cursor returned for further pages",
      page1.body.nextCursor && typeof page1.body.nextCursor.seq === "number"
        && typeof page1.body.nextCursor.requestId === "string", page1.body.nextCursor);
    const c = page1.body.nextCursor;
    const page2 = await get(hist.url, `/requests?limit=100&cursorSeq=${c.seq}&cursorRequestId=${encodeURIComponent(c.requestId)}`);
    check("pagination walks backwards with no overlap", !page2.body.requests.some((r: any) => r.requestId === page1.body.requests[0].requestId));
    const seqs1 = page1.body.requests.map((r: any) => r.seq);
    check("pages are seq ordered", seqs1.every((s: number, i: number) => i === 0 || seqs1[i - 1] >= s));

    // Walk every page: no duplicates and no lost rows despite shared seqs.
    const total = (await get(hist.url, "/health")).body.requests;
    const seenIds = new Set<string>();
    let cursor: any = null;
    let pages = 0;
    do {
      const q = cursor === null
        ? "/requests?limit=100"
        : `/requests?limit=100&cursorSeq=${cursor.seq}&cursorRequestId=${encodeURIComponent(cursor.requestId)}`;
      const page = await get(hist.url, q);
      for (const r of page.body.requests) {
        if (seenIds.has(r.requestId)) check("pagination never repeats a request", false, r.requestId);
        seenIds.add(r.requestId);
      }
      cursor = page.body.nextCursor;
      pages++;
    } while (cursor !== null && pages < total + 5);
    check(`pagination covers every history row exactly once (${seenIds.size}/${total})`, seenIds.size === total);

    // Performance proof: query plans must not scan the large requests/ops
    // tables when leasing or cancelling; only active-graph indexes are used.
    // Inspect via sqlite directly on the same file (server is in WAL mode).
    const { DatabaseSync } = await import("node:sqlite");
    const db = new DatabaseSync(histDb, { readOnly: true });
    const plans = db.prepare(
      "EXPLAIN QUERY PLAN SELECT node_key FROM nodes WHERE state='runnable' ORDER BY created_at, node_key LIMIT 1",
    ).all();
    const usesIndex = JSON.stringify(plans).includes("idx_nodes_state");
    check("lease lookup uses active-graph index, not history scan", usesIndex, plans);
    const cancelPlan = db.prepare(
      "EXPLAIN QUERY PLAN SELECT request_id FROM request_roots WHERE node_key='layer-a'",
    ).all();
    check("cancel retainer lookup uses request_roots index", JSON.stringify(cancelPlan).includes("idx_roots_node"), cancelPlan);
    db.close();

    // Timing: a lease round-trip against 20k+ history stays fast.
    const t0 = Date.now();
    await call(hist.url, "/worker/lease", { workerId: "perf", ttlMs: 1000 });
    const elapsed = Date.now() - t0;
    check(`lease round-trip fast despite 20k history (${elapsed}ms)`, elapsed < 400);
    await waitForEmpty(hist.url);
  } finally {
    await worker.stop();
    await hist.handle.stop();
    await rm(histDir, { recursive: true, force: true });
  }
}

async function scenario9_WorkerCrashAndFlaky(url: string, dir: string): Promise<void> {
  header("failure recovery: hard worker crash and flaky retries");
  const w1 = startWorker(url, "main.json", "w-crash", { CRASH_MARKER_DIR: dir });
  try {
    const r = await submit(url, ["crash-node", "flaky-node"], newOpId("crash-flaky"));
    const [crashReq, flakyReq] = r.body.receipt.items.map((i: any) => i.requestId);

    // Wait for the crash marker proving the worker died mid-computation.
    const deadline = Date.now() + 8000;
    let crashed = false;
    while (Date.now() < deadline) {
      const files = await readdir(dir).catch(() => []);
      if (files.some((f) => f.includes("crash-node"))) {
        crashed = true;
        break;
      }
      await sleep(80);
    }
    check("worker process crashed while holding the lease", crashed);
    await w1.stop().catch(() => {});

    // A replacement worker picks the expired lease and finishes it.
    const w2 = startWorker(url, "main.json", "w-replacement", { CRASH_MARKER_DIR: dir });
    try {
      const crashView = await waitForRequest(url, crashReq, 20000);
      check("crashed computation retried by replacement worker", crashView.state === "succeeded", crashView);
      check("crash result delivered", eq(crashView.result, { ok: "after-crash" }), crashView.result);

      const flakyView = await waitForRequest(url, flakyReq, 20000);
      check("flaky node eventually succeeds after transient failures", flakyView.state === "succeeded", flakyView);
      check("flaky final result correct", eq(flakyView.result, { ok: "eventually" }), flakyView.result);
      await waitForEmpty(url);
    } finally {
      await w2.stop();
    }
  } finally {
    await w1.stop().catch(() => {});
  }
}

// ------------------------------------------- SIGTERM handoff grace scenarios

async function scenario10_DrainGraceLateReply(url: string, dbPath: string): Promise<void> {
  header("SIGTERM handoff grace (1/3): confirmed drain gates new leases, late reply settles, early clean exit");
  const worker = startWorker(url, "handoff-old.json", "w-drain-late", {
    LEASE_TTL_MS: "10000",
    WORKER_DRAIN_GRACE_MS: "4000",
  });
  let pid: number | undefined;
  try {
    const started = await waitForLog(worker, (e) => e.event === "started", 8000);
    pid = started.pid as number;
    const instanceId = started.instanceId as string;
    check("worker has a unique per-process instance id distinct from the worker name",
      typeof instanceId === "string" && instanceId.startsWith("w-drain-late-"), started);

    // Let this process hold several leases BEFORE the shutdown confirmation, so
    // the durable record count can be checked against growing lease activity.
    const multi = await submit(url, ["drain-multi-1", "drain-multi-2", "drain-multi-3"], newOpId("drain-multi"));
    const multiIds = multi.body.receipt.items.map((i: any) => i.requestId) as string[];
    const multiViews = await Promise.all(multiIds.map((id) => waitForRequest(url, id, 15000)));
    check("three pre-shutdown leases completed by the process", multiViews.every((v) => v.state === "succeeded"), multiViews);

    // A longer task is in flight when SIGTERM arrives.
    const late = await submit(url, ["grace-late"], newOpId("drain-late-sub"));
    const lateReqId = late.body.receipt.items[0].requestId as string;
    const lateNode = await waitForLeased(url, "grace-late", 8000);
    check("late-reply task is leased to this exact instance", lateNode.instanceId === instanceId, lateNode);

    const sigAt = Date.now();
    killPid(pid, "SIGTERM");
    const confirmed = await waitForLog(
      worker,
      (e) => e.event === "shutdown-confirmed" && e.instanceId === instanceId,
      8000,
    );
    const shutOpId = confirmed.opId as string;
    const deadlineAt = confirmed.deadlineAt as number;
    check("service confirmed the shutdown and returned the first deadline",
      confirmed.replay === false && confirmed.graceMs === 4000 && typeof deadlineAt === "number", confirmed);

    // A second SIGTERM must be absorbed by the worker and must not write a new
    // confirmation or move the deadline.
    killPid(pid, "SIGTERM");
    await sleep(250);
    check("repeated SIGTERM produced exactly one confirmation",
      jsonLogs(worker).filter((e) => e.event === "shutdown-confirmed").length === 1);
    check("repeated SIGTERM logged as duplicate",
      jsonLogs(worker).some((e) => e.event === "shutdown-signal-again"));

    // After confirmation the service must refuse NEW leases to THIS process...
    const gateProof = await submit(url, ["drain-gate-proof"], newOpId("drain-gate-sub"));
    const gateReqId = gateProof.body.receipt.items[0].requestId as string;
    const gated = await call(url, "/worker/lease", { workerId: "w-drain-late", instanceId, ttlMs: 1000 });
    check("new lease to the confirmed-draining instance is refused (204)", gated.status === 204, gated.status);
    const activeSnap = await get(url, "/debug/active");
    check("the runnable proof key stays available for other processes",
      activeSnap.body.nodes.some((n: any) => n.nodeKey === "drain-gate-proof" && n.state === "runnable"));

    // ...while replaying the same confirmation op returns the original receipt.
    const replayShut = await call(url, "/worker/shutdown", {
      opId: shutOpId, workerId: "w-drain-late", instanceId, graceMs: 4000,
    });
    check("shutdown opId replay returns the original seq and deadline",
      replayShut.body.replay === true
        && replayShut.body.seq === confirmed.seq
        && replayShut.body.receipt.deadlineAt === deadlineAt,
      replayShut.body);

    const drains = (await get(url, "/debug/drains")).body.drains as any[];
    const drainRow = drains.find((d) => d.instanceId === instanceId);
    check("durable drain record is observable with the confirmed deadline",
      !!drainRow && drainRow.deadlineAt === deadlineAt && drainRow.graceMs === 4000, drainRow);

    // Remove the gate-proof request so it does not linger in the active graph.
    const gateCancel = await call(url, "/cancel", { opId: newOpId("drain-gate-cancel"), requestId: gateReqId });
    check("gate-proof request cancelled for graph hygiene",
      gateCancel.status === 200 && gateCancel.body.receipt.state === "cancelled", gateCancel.body);

    // The already-granted task's delayed report (1.5s fixture sleep) is still
    // accepted inside the grace window and the request succeeds.
    const lateView = await waitForRequest(url, lateReqId, 15000);
    check("already-granted task with a late reply completes during grace",
      lateView.state === "succeeded" && eq(lateView.result, { late: true, by: "draining-old" }), lateView);
    await waitForLog(
      worker,
      (e) => e.event === "completed" && e.node === "grace-late" && e.status === 200,
      8000,
    );

    // The worker settles its receipts and exits on its own, well before the
    // grace backstop (grace 4000 + 2000 safety = 6000ms after SIGTERM).
    await waitForHandleExit(worker, 12000);
    await waitForPidGone(pid, 5000).catch(() => {});
    const exitEv = jsonLogs(worker).filter((e) => e.event === "worker-exit").pop();
    const exitDelay = Date.now() - sigAt;
    check("worker exited code 0 with reason settled after flushing work",
      exitEv?.code === 0 && exitEv?.reason === "settled", exitEv);
    check(`early exit before the grace backstop (${exitDelay}ms < 6000ms)`, exitDelay < 6000, { exitDelay });

    // Persistent record count is per process instance, not per lease: four
    // completed lease actions produced four complete ops but exactly one drain
    // row and one shutdown op row.
    const drainRows = await sqliteScalar(dbPath, "SELECT COUNT(*) AS n FROM worker_drains WHERE instance_id=?", instanceId);
    const shutOps = await sqliteScalar(dbPath, "SELECT COUNT(*) AS n FROM ops WHERE kind='shutdown' AND op_id=?", shutOpId);
    const completeOps = await sqliteScalar(dbPath, "SELECT COUNT(*) AS n FROM ops WHERE op_id LIKE ?", "op_w-drain-late_%_complete");
    check("exactly one durable drain record for the process", drainRows === 1, { drainRows });
    check("exactly one shutdown op record despite repeated signals/replays", shutOps === 1, { shutOps });
    check("lease progress records grow with leases (4) while shutdown records do not", completeOps === 4, { completeOps });
  } finally {
    await reapWorker(worker, pid);
  }
}

async function scenario11_SameNameReplacement(url: string): Promise<void> {
  header("SIGTERM handoff grace (2/3): same-name replacement claims work; takeover at min(grace, lease TTL); old token invalid");

  // ---- 11a: the ORIGINAL LEASE TTL (3s) expires before the 7s grace --------
  {
    const oldW = startWorker(url, "handoff-old.json", "w-samename", {
      WORKER_INSTANCE_ID: "inst-samename-old",
      LEASE_TTL_MS: "3000",
      WORKER_DRAIN_GRACE_MS: "7000",
    });
    let oldPid: number | undefined;
    let repW: ProcHandle | null = null;
    let repPid: number | undefined;
    try {
      oldPid = (await waitForLog(
        oldW, (e) => e.event === "started" && e.instanceId === "inst-samename-old", 8000,
      )).pid as number;

      const sub = await submit(url, ["takeover-lease-first"], newOpId("same-name-lease-first"));
      const reqId = sub.body.receipt.items[0].requestId as string;
      const oldNode = await waitForLeased(url, "takeover-lease-first", 8000);
      check("old process holds the lease under the shared WORKER_ID name",
        oldNode.workerId === "w-samename" && oldNode.instanceId === "inst-samename-old", oldNode);
      const oldLeaseId = oldNode.leaseId as number;

      killPid(oldPid, "SIGTERM");
      const conf = await waitForLog(
        oldW, (e) => e.event === "shutdown-confirmed" && e.instanceId === "inst-samename-old", 8000,
      );
      const oldDeadline = conf.deadlineAt as number;

      // Replacement process: SAME worker name, NEW instance identity.
      repW = startWorker(url, "handoff-new.json", "w-samename", {
        WORKER_INSTANCE_ID: "inst-samename-new",
        LEASE_TTL_MS: "3000",
        WORKER_DRAIN_GRACE_MS: "3000",
      });
      repPid = (await waitForLog(
        repW, (e) => e.event === "started" && e.instanceId === "inst-samename-new", 8000,
      )).pid as number;

      // It must claim and finish brand-new work normally while the old instance
      // is still inside its (longer) grace.
      const quick = await submit(url, ["same-quick"], newOpId("same-name-quick"));
      const quickView = await waitForRequest(url, quick.body.receipt.items[0].requestId, 10000);
      check("same-named replacement claims and completes fresh work during old grace",
        quickView.state === "succeeded" && eq(quickView.result, { quick: true }), quickView);

      // The old lease TTL fires first (~3s); the replacement steals the node.
      const taken = await waitForNodeInstance(url, "takeover-lease-first", "inst-samename-new", 12000);
      check("remaining task taken over by the same-name replacement with a new token",
        taken.leaseId !== oldLeaseId && taken.workerId === "w-samename", { oldLeaseId, taken });
      check("takeover is driven by lease TTL, before the longer grace deadline",
        Date.now() < oldDeadline + 1500, { now: Date.now(), oldDeadline });

      const view = await waitForRequest(url, reqId, 20000);
      check("taken-over task succeeds with the replacement fixture result",
        view.state === "succeeded" && eq(view.result, { by: "same-name-replacement" }), view);

      const rejected = await waitForLog(
        oldW,
        (e) => e.event === "completed" && e.node === "takeover-lease-first" && e.status === 409,
        12000,
      );
      check("old process late report is rejected LEASE_OBSOLETE after TTL takeover",
        rejected?.error === "LEASE_OBSOLETE", rejected);
      await waitForHandleExit(oldW, 12000);
      const exitEv = jsonLogs(oldW).filter((e) => e.event === "worker-exit").pop();
      check("old draining process exits cleanly (reason settled)", exitEv?.code === 0 && exitEv?.reason === "settled", exitEv);
    } finally {
      await reapWorker(oldW, oldPid);
      if (repW) await reapWorker(repW, repPid);
    }
  }

  // ---- 11b: the SHORT GRACE (1.5s) expires before the 20s lease TTL --------
  {
    const oldGf = startWorker(url, "handoff-old.json", "w-gracefirst", {
      WORKER_INSTANCE_ID: "inst-gf-old",
      LEASE_TTL_MS: "20000",
      WORKER_DRAIN_GRACE_MS: "1500",
    });
    let oldPid: number | undefined;
    let repGf: ProcHandle | null = null;
    let repPid: number | undefined;
    try {
      oldPid = (await waitForLog(
        oldGf, (e) => e.event === "started" && e.instanceId === "inst-gf-old", 8000,
      )).pid as number;

      const sub = await submit(url, ["takeover-grace-first"], newOpId("same-name-grace"));
      const reqId = sub.body.receipt.items[0].requestId as string;
      const oldNode = await waitForLeased(url, "takeover-grace-first", 8000);
      check("grace-first old process holds a lease whose TTL is far beyond grace",
        oldNode.instanceId === "inst-gf-old" && typeof oldNode.leaseExpiresAt === "number"
          && oldNode.leaseExpiresAt - Date.now() > 15000, oldNode);
      const oldLeaseId = oldNode.leaseId as number;

      killPid(oldPid, "SIGTERM");
      const conf = await waitForLog(
        oldGf, (e) => e.event === "shutdown-confirmed" && e.instanceId === "inst-gf-old", 8000,
      );
      const gfDeadline = conf.deadlineAt as number;

      repGf = startWorker(url, "handoff-new.json", "w-gracefirst", {
        WORKER_INSTANCE_ID: "inst-gf-new",
        LEASE_TTL_MS: "20000",
      });
      repPid = (await waitForLog(
        repGf, (e) => e.event === "started" && e.instanceId === "inst-gf-new", 8000,
      )).pid as number;

      const taken = await waitForNodeInstance(url, "takeover-grace-first", "inst-gf-new", 10000);
      check("grace deadline reclaims the long-TTL lease for the same-name replacement",
        taken.leaseId !== oldLeaseId && taken.workerId === "w-gracefirst", { oldLeaseId, taken });
      check("replacement observes the takeover at/after the first-confirmed grace deadline",
        Date.now() >= gfDeadline - 500, { now: Date.now(), gfDeadline });

      const view = await waitForRequest(url, reqId, 15000);
      check("grace-first task completes with the replacement result",
        view.state === "succeeded" && eq(view.result, { by: "grace-deadline-replacement" }), view);

      const rejected = await waitForLog(
        oldGf,
        (e) => e.event === "completed" && e.node === "takeover-grace-first" && e.status === 409,
        10000,
      );
      check("old token is invalid immediately at the grace deadline (LEASE_OBSOLETE)",
        rejected?.error === "LEASE_OBSOLETE", rejected);
      await waitForHandleExit(oldGf, 10000);
      const exitEv = jsonLogs(oldGf).filter((e) => e.event === "worker-exit").pop();
      check("grace-first old process exits settled", exitEv?.code === 0 && exitEv?.reason === "settled", exitEv);
    } finally {
      await reapWorker(oldGf, oldPid);
      if (repGf) await reapWorker(repGf, repPid);
    }
  }
}

async function scenario12_DrainProtocolAndRestartHandoff(root: string): Promise<void> {
  header("SIGTERM handoff grace (3/3): protocol edge cases, replay, and restart handoff with first deadline preserved");
  const dir = path.join(root, "drain-restart");
  const first = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8", LEASE_TTL_MS: "2500" });
  const url = first.url;
  const port = Number(new URL(url).port);
  let srv2: ProcHandle | null = null;
  // The restart-handoff worker is started only AFTER the deterministic
  // protocol section: it is a global poller and would otherwise steal the
  // hand-driven leases below via its fixture fallback.
  let rh: ProcHandle | null = null;
  let rhPid: number | undefined;
  try {
    // ---- protocol: confirmation shape, idempotency, first deadline wins ----
    const op1 = newOpId("drain-confirm-1");
    const c1 = await call(url, "/worker/shutdown", {
      opId: op1, workerId: "proto-w", instanceId: "inst-proto-1", graceMs: 1200,
    });
    check("shutdown confirmation returns a non-replay envelope",
      c1.status === 200 && c1.body.kind === "shutdown" && c1.body.replay === false, c1.body);
    const d1 = c1.body.receipt.deadlineAt as number;
    check("deadline is exactly confirmedAt + graceMs",
      d1 - c1.body.receipt.confirmedAt === 1200 && c1.body.receipt.graceMs === 1200, c1.body.receipt);

    const c1b = await call(url, "/worker/shutdown", {
      opId: op1, workerId: "proto-w", instanceId: "inst-proto-1", graceMs: 99999,
    });
    check("same opId replays the original receipt and deadline",
      c1b.body.replay === true && c1b.body.seq === c1.body.seq && c1b.body.receipt.deadlineAt === d1, c1b.body);
    const c1c = await call(url, "/worker/shutdown", {
      opId: newOpId("drain-confirm-1b"), workerId: "proto-w", instanceId: "inst-proto-1", graceMs: 99999,
    });
    check("re-confirmation with a fresh op keeps the first deadline",
      c1c.body.receipt.deadlineAt === d1 && c1c.body.replay === true, c1c.body);
    const badGrace = await call(url, "/worker/shutdown", {
      opId: newOpId("bad-grace"), workerId: "proto-w", instanceId: "inst-bad", graceMs: 5,
    });
    check("invalid graceMs rejected with BAD_REQUEST and writes no record",
      badGrace.status === 400 && badGrace.body.error.code === "BAD_REQUEST", badGrace.body);

    // ---- gate vs same-name-different-instance -----------------------------
    await submit(url, ["proto-key-a"], newOpId("proto-sub-a"));
    const gated = await call(url, "/worker/lease", { workerId: "proto-w", instanceId: "inst-proto-1", ttlMs: 5000 });
    check("draining instance gets 204 even with runnable work", gated.status === 204, gated.status);
    const other = await call(url, "/worker/lease", { workerId: "proto-w", instanceId: "inst-proto-2", ttlMs: 5000 });
    check("same worker name with a new instance leases normally",
      other.status === 200 && other.body.lease?.nodeKey === "proto-key-a" && other.body.lease.instanceId === "inst-proto-2",
      other.body);
    const doneOp = newOpId("proto-done-a");
    const done = await call(url, "/worker/complete", {
      opId: doneOp, leaseId: other.body.lease.leaseId, nodeKey: "proto-key-a",
      outcome: { ok: true, result: { proto: "a" } },
    });
    check("fresh-instance lease commits", done.status === 200, done.body);
    const doneReplay = await call(url, "/worker/complete", {
      opId: doneOp, leaseId: other.body.lease.leaseId, nodeKey: "proto-key-a",
      outcome: { ok: true, result: { proto: "a" } },
    });
    check("completed progress receipt replays identically (replay=true, same seq)",
      doneReplay.body.replay === true && doneReplay.body.seq === done.body.seq, doneReplay.body);

    // ---- grace-first deterministic takeover (grace 500 < TTL 20000) -------
    const gfSub = await submit(url, ["proto-grace-first"], newOpId("proto-sub-gf"));
    const gfReqId = gfSub.body.receipt.items[0].requestId as string;
    const lf = await call(url, "/worker/lease", { workerId: "proto-w2", instanceId: "inst-proto-3", ttlMs: 20000 });
    const gfToken = lf.body.lease.leaseId as number;
    const gfLeaseExp = lf.body.lease.expiresAt as number;
    const sc = await call(url, "/worker/shutdown", {
      opId: newOpId("proto-sh-gf"), workerId: "proto-w2", instanceId: "inst-proto-3", graceMs: 500,
    });
    const gfDeadline = sc.body.receipt.deadlineAt as number;
    check("grace deadline precedes the original lease expiry", gfDeadline < gfLeaseExp, { gfDeadline, gfLeaseExp });
    await sleep(Math.max(120, gfDeadline - Date.now()) + 250);
    const oldLate = await call(url, "/worker/complete", {
      opId: newOpId("proto-old-gf"), leaseId: gfToken, nodeKey: "proto-grace-first",
      outcome: { ok: true, result: "too-late" },
    });
    check("old token rejected once the grace deadline passed",
      oldLate.status === 409 && oldLate.body.error.code === "LEASE_OBSOLETE", oldLate.body);
    const takeGf = await call(url, "/worker/lease", { workerId: "proto-w2", instanceId: "inst-proto-4", ttlMs: 5000 });
    check("node released at grace deadline is re-leasable by a new instance",
      takeGf.status === 200 && takeGf.body.lease.nodeKey === "proto-grace-first"
        && takeGf.body.lease.leaseId !== gfToken && takeGf.body.lease.instanceId === "inst-proto-4",
      takeGf.body);
    const gfDoneOp = newOpId("proto-gf-done");
    const gfDone = await call(url, "/worker/complete", {
      opId: gfDoneOp, leaseId: takeGf.body.lease.leaseId, nodeKey: "proto-grace-first",
      outcome: { ok: true, result: { takeover: "grace" } },
    });
    check("new token commits the grace-takeover work", gfDone.status === 200, gfDone.body);
    const gfView = await waitForRequest(url, gfReqId, 8000);
    check("grace-takeover request succeeded with committed progress",
      gfView.state === "succeeded" && eq(gfView.result, { takeover: "grace" }), gfView);
    const gfReplay = await call(url, "/worker/complete", {
      opId: gfDoneOp, leaseId: takeGf.body.lease.leaseId, nodeKey: "proto-grace-first",
      outcome: { ok: true, result: { takeover: "grace" } },
    });
    check("grace-takeover completion replays the stored receipt",
      gfReplay.body.replay === true && gfReplay.body.seq === gfDone.body.seq, gfReplay.body);

    // ---- lease-TTL-first deterministic takeover (TTL 400 < grace 5000) -----
    const lfSub = await submit(url, ["proto-lease-first"], newOpId("proto-sub-lf"));
    const lfReqId = lfSub.body.receipt.items[0].requestId as string;
    const l1 = await call(url, "/worker/lease", { workerId: "proto-w3", instanceId: "inst-proto-5", ttlMs: 400 });
    const lfToken2 = l1.body.lease.leaseId as number;
    const lfExp2 = l1.body.lease.expiresAt as number;
    const sc2 = await call(url, "/worker/shutdown", {
      opId: newOpId("proto-sh-lf"), workerId: "proto-w3", instanceId: "inst-proto-5", graceMs: 5000,
    });
    check("lease expiry precedes the longer grace deadline", lfExp2 < sc2.body.receipt.deadlineAt, {
      lfExp2, deadline: sc2.body.receipt.deadlineAt,
    });
    await sleep(700);
    const staleTtl = await call(url, "/worker/complete", {
      opId: newOpId("proto-old-lf"), leaseId: lfToken2, nodeKey: "proto-lease-first",
      outcome: { ok: true, result: "stale" },
    });
    check("expired lease token rejected while grace still active",
      staleTtl.status === 409 && staleTtl.body.error.code === "LEASE_OBSOLETE", staleTtl.body);
    const takeLf = await call(url, "/worker/lease", { workerId: "proto-w3", instanceId: "inst-proto-6", ttlMs: 5000 });
    check("TTL-expired node stolen by a new instance",
      takeLf.status === 200 && takeLf.body.lease.nodeKey === "proto-lease-first"
        && takeLf.body.lease.leaseId !== lfToken2, takeLf.body);
    await call(url, "/worker/complete", {
      opId: newOpId("proto-lf-done"), leaseId: takeLf.body.lease.leaseId, nodeKey: "proto-lease-first",
      outcome: { ok: true, result: { takeover: "lease-ttl" } },
    });
    const lfView = await waitForRequest(url, lfReqId, 8000);
    check("lease-TTL takeover request succeeded", lfView.state === "succeeded" && eq(lfView.result, { takeover: "lease-ttl" }), lfView);

    // ---- restart handoff: the real draining worker crosses a service restart
    const rhWorker = startWorker(url, "handoff-old.json", "w-rh", {
      WORKER_INSTANCE_ID: "inst-rh-old",
      LEASE_TTL_MS: "20000",
      WORKER_DRAIN_GRACE_MS: "20000",
    });
    rh = rhWorker;
    rhPid = await workerPid(rhWorker);
    const rhSub = await submit(url, ["rh-task"], newOpId("rh-sub"));
    const rhReqId = rhSub.body.receipt.items[0].requestId as string;
    await waitForLeased(url, "rh-task", 8000);
    killPid(rhPid, "SIGTERM");
    const rhConf = await waitForLog(
      rhWorker, (e) => e.event === "shutdown-confirmed" && e.instanceId === "inst-rh-old", 8000,
    );
    const rhDeadline = rhConf.deadlineAt as number;
    const preDrains = (await get(url, "/debug/drains")).body.drains as any[];
    check("restart scenario drain recorded before service restart",
      preDrains.some((d) => d.instanceId === "inst-rh-old" && d.deadlineAt === rhDeadline));

    // Hard-kill the service and bring it back on the SAME port and database.
    await first.handle.stop("SIGKILL");
    await waitForServerDown(url);
    srv2 = await startServerAtPort(dir, port, { MAX_ACTIVE_REQUESTS: "8", LEASE_TTL_MS: "2500" });

    const postDrains = (await get(url, "/debug/drains")).body.drains as any[];
    const rhRow = postDrains.find((d) => d.instanceId === "inst-rh-old");
    const protoRow = postDrains.find((d) => d.instanceId === "inst-proto-1");
    check("first-confirmed deadline for the live worker survives service restart",
      !!rhRow && rhRow.deadlineAt === rhDeadline, rhRow);
    check("earlier drain records also survive restart", !!protoRow && protoRow.deadlineAt === d1, protoRow);

    const rhReplay = await call(url, "/worker/shutdown", {
      opId: `shutdown-inst-rh-old`, workerId: "w-rh", instanceId: "inst-rh-old", graceMs: 20000,
    });
    check("shutdown receipt replays after restart with the same seq and deadline",
      rhReplay.body.replay === true
        && rhReplay.body.seq === rhConf.seq
        && rhReplay.body.receipt.deadlineAt === rhDeadline, rhReplay.body);

    const rhGated = await call(url, "/worker/lease", {
      workerId: "w-rh", instanceId: "inst-rh-old", ttlMs: 1000,
    });
    check("drain gate remains enforced after restart", rhGated.status === 204, rhGated.status);

    // The old worker is still alive across the restart; its delayed completion
    // (3s fixture sleep) lands once the service is back and commits progress.
    const rhView = await waitForRequest(url, rhReqId, 20000);
    check("draining worker late reply commits across a service restart",
      rhView.state === "succeeded" && eq(rhView.result, { restartHandoff: true }), rhView);
    await waitForLog(
      rhWorker, (e) => e.event === "completed" && e.node === "rh-task" && e.status === 200, 12000,
    );
    await waitForHandleExit(rhWorker, 12000);
    const rhExit = jsonLogs(rhWorker).filter((e) => e.event === "worker-exit").pop();
    check("restart-handoff worker exits cleanly after its receipt settled",
      rhExit?.code === 0 && rhExit?.reason === "settled", rhExit);

    // The invalid-grace attempt wrote no drain row.
    const badRows = await sqliteScalar(first.dbPath, "SELECT COUNT(*) AS n FROM worker_drains WHERE instance_id=?", "inst-bad");
    check("rejected shutdown wrote no persistent record", badRows === 0, { badRows });
  } finally {
    if (rh) await reapWorker(rh, rhPid);
    if (srv2) await srv2.stop().catch(() => {});
    await first.handle.stop().catch(() => {});
  }
}

// --------------------------------------------------------------------- main

async function main(): Promise<void> {
  const startedAt = Date.now();
  const root = await mkdtemp(path.join(tmpdir(), "compute-queue-"));
  console.log(C.yellow(`Persistent compute queue — integration tests`));
  console.log(C.dim(`workspace: ${root}`));

  let server: { handle: ProcHandle; url: string; dbPath: string } | null = null;
  try {
    const mainDir = path.join(root, "main");
    const crashDir = path.join(root, "crash-markers");
    await mkdir(mainDir, { recursive: true });
    await mkdir(crashDir, { recursive: true });
    server = await startServer(mainDir, { MAX_ACTIVE_REQUESTS: "8" });

    await scenario1_HappyPathSingleWorker(server.url);
    await scenario2_SharingAndReuse(server.url);
    await scenario2b_ReuseActiveSucceeded(server.url);
    await scenario3_Cycle(server.url);
    await scenario4_Cancel(server.url, mainDir);
    await scenario5_LeaseTakeoverAndStaleToken(server.url);
    await scenario6_IdempotencyAndConcurrency(server.url);

    await server.handle.stop();
    server = null;
    const restartDir = await mkdtemp(path.join(tmpdir(), "compute-queue-restart-"));
    await scenario7_RestartDurability(restartDir);

    const main2Dir = path.join(root, "main2");
    await mkdir(main2Dir, { recursive: true });
    server = await startServer(main2Dir, { MAX_ACTIVE_REQUESTS: "8" });
    await scenario9_WorkerCrashAndFlaky(server.url, crashDir);
    await scenario10_DrainGraceLateReply(server.url, server.dbPath);
    await scenario11_SameNameReplacement(server.url);
    await scenario12_DrainProtocolAndRestartHandoff(root);
    await scenario8_CapacityAndHistory();
  } catch (err) {
    failures++;
    console.log(C.red("\nFATAL: " + (err instanceof Error ? err.stack : String(err))));
  } finally {
    if (server) await server.handle.stop().catch(() => {});
  }

  const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
  console.log("\n" + C.cyan("────────────────────────────────────────────────────"));
  if (failures === 0) {
    console.log(C.green(`ALL SCENARIOS PASSED in ${elapsed}s`));
  } else {
    console.log(C.red(`${failures} CHECK(S) FAILED in ${elapsed}s`));
  }
  console.log(C.cyan("────────────────────────────────────────────────────"));
  process.exit(failures === 0 ? 0 : 1);
}

main();
