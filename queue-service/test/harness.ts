// End-to-end test harness: normal flow, concurrency and failure recovery.
// Spawns the real queue server and real independent worker processes.
//
// Run:  node bin/run-ts.js test/harness.ts
// Target: readable PASS/FAIL output within 80 seconds.

import { spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:http";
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

/**
 * Proxy that can drop the response of the next N matching requests after the
 * server has already committed the mutation. This is the "lost HTTP response"
 * case: the server wrote the receipt, but the client never saw it and retries.
 */
interface LossyProxy {
  url: string;
  dropNext: (pathname: string, count?: number) => void;
  close: () => Promise<void>;
}

async function startLossyProxy(target: string): Promise<LossyProxy> {
  let drops: { pathname: string; count: number }[] = [];
  const server = createServer(async (req, res) => {
    const body: Buffer[] = [];
    for await (const chunk of req) body.push(chunk as Buffer);
    const pathname = (req.url || "/").split("?")[0];
    const hit = drops.find((d) => d.pathname === pathname && d.count > 0);
    const upstream = await fetch(`${target}${req.url}`, {
      method: req.method,
      headers: { "content-type": req.headers["content-type"] || "application/json" },
      body: req.method === "GET" || req.method === "HEAD" ? undefined : Buffer.concat(body),
    });
    const text = await upstream.text();
    if (hit) {
      // Response already produced by the server; pretend the network lost it.
      hit.count--;
      await new Promise<void>((r) => setTimeout(r, 120));
      req.socket.destroy();
      return;
    }
    res.writeHead(upstream.status, { "content-type": "application/json" });
    res.end(text);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as { port: number }).port;
  return {
    url: `http://127.0.0.1:${port}`,
    dropNext: (pathname, count = 1) => drops.push({ pathname, count }),
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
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

/**
 * Client-side view of a lost response: the transport error is swallowed and
 * the identical request (same opId, same body) is retried. Mirrors the
 * worker's own API retry loop.
 */
async function callRetry(
  url: string,
  path: string,
  body: unknown,
  attempts = 4,
): Promise<{ status: number; body: any }> {
  let lastErr: unknown;
  for (let i = 0; i < attempts; i++) {
    try {
      return await call(url, path, body);
    } catch (err) {
      lastErr = err;
      await sleep(120);
    }
  }
  throw lastErr instanceof Error ? lastErr : new Error(String(lastErr));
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

async function waitForLeased(url: string, nodeKey: string, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { body } = await get(url, "/debug/active");
    if (body.nodes.some((n: any) => n.nodeKey === nodeKey && n.state === "leased")) return;
    await sleep(60);
  }
  throw new Error(`node ${nodeKey} never reached leased state`);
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

/**
 * Lost-response recovery. The server commits the mutation, the network drops
 * the response, and the worker retries with the same opId. Every retried
 * lease must restore the SAME allocation (one token, one attempt, one
 * deadline) and still be usable to complete the work; the "same op" can
 * never allocate twice.
 */
async function scenario10_LostLeaseResponse(url: string): Promise<void> {
  header("lost responses: one opId allocates one lease, retries restore it verbatim");
  const proxy = await startLossyProxy(url);
  try {
    // Concurrent duplicates of one acquisition opId (e.g. a client-side retry
    // racing the original): exactly one allocation exists, every response
    // names the same token, and the node is leased exactly once.
    const r0 = await submit(url, ["concurrent-lease-node"], newOpId("lost-conc-submit"));
    const concOp = newOpId("lost-conc-lease");
    const dup = await Promise.all(
      Array.from({ length: 4 }, () =>
        call(url, "/worker/lease", { opId: concOp, workerId: "w-lost", ttlMs: 3000 })),
    );
    check("concurrent duplicate lease requests yield one allocation",
      dup.every((d) => eq(d.body.lease, dup[0].body.lease)) && new Set(dup.map((d) => d.body.seq)).size === 1,
      dup.map((d) => d.body));
    check("exactly one original, rest are replays",
      dup.filter((d) => d.body.replay === false).length === 1, dup.map((d) => d.body.replay));
    await call(url, "/worker/complete", {
      opId: newOpId("lost-conc-complete"),
      leaseId: dup[0].body.lease.leaseId,
      nodeKey: dup[0].body.lease.nodeKey,
      outcome: { ok: true, result: "concurrent" },
    });

    // Lease response dropped, worker retries: same token/attempt/expiresAt.
    const leaseOp = newOpId("lost-lease");
    const r = await submit(url, ["slow-node"], newOpId("lost-lease-submit"));
    const nodeKey = r.body.receipt.items[0].key;
    const leaseBody = { opId: leaseOp, workerId: "w-lost", ttlMs: 3000 };
    proxy.dropNext("/worker/lease", 1);
    const first = await callRetry(proxy.url, "/worker/lease", leaseBody);
    const retry = await call(proxy.url, "/worker/lease", leaseBody);
    check("retried lease returns the original allocation", retry.status === 200 && retry.body.replay === true, retry.body);
    check("allocation token/attempt/deadline/seq restored identically",
      eq(retry.body.lease, first.body.lease) && retry.body.seq === first.body.seq,
      { first: first.body, retry: retry.body });

    // The restored token is still the valid one and may commit.
    const status = await call(url, "/worker/lease-status", { nodeKey, leaseId: retry.body.lease.leaseId });
    check("restored allocation is still live", status.body.valid === true, status.body);
    const completeOp = newOpId("lost-complete");
    proxy.dropNext("/worker/complete");
    const completeBody = {
      opId: completeOp,
      leaseId: retry.body.lease.leaseId,
      nodeKey,
      outcome: { ok: true, result: { viaLostResponse: true } },
    };
    const done = await callRetry(proxy.url, "/worker/complete", completeBody);
    check("dropped completion was applied", done.status === 200, done.body);
    // Retry the same complete opId: original receipt, no second application.
    const replay = await call(url, "/worker/complete", {
      opId: completeOp,
      leaseId: retry.body.lease.leaseId,
      nodeKey,
      outcome: { ok: true, result: { viaLostResponse: true } },
    });
    check("retried completion replays the original receipt", replay.body.replay === true && replay.body.seq === done.body.seq, replay.body);
    const view = await waitForRequest(url, r.body.receipt.items[0].requestId);
    check("work completed exactly once with the restored token", view.state === "succeeded" && eq(view.result, { viaLostResponse: true }), view);
    // A second opId cannot reuse the allocation either: the node is done and
    // no fresh token exists for it.
    const again = await call(url, "/worker/lease", { opId: newOpId("after-done"), workerId: "w-lost", ttlMs: 3000 });
    check("empty poll after completion returns 204 and writes nothing",
      again.status === 204 && again.body && Object.keys(again.body).length === 0, again.body);
    const probe = await call(url, "/worker/lease-status", { nodeKey, leaseId: retry.body.lease.leaseId });
    check("completed allocation is reported obsolete", probe.body.valid === false, probe.body);
    // Confirm no durable receipt was written by the empty poll.
    const opsBefore = (await get(url, "/health")).body.ops;
    await call(url, "/worker/lease", { opId: newOpId("empty-a"), workerId: "w-lost", ttlMs: 3000 });
    check("204 poll did not grow the op count", (await get(url, "/health")).body.ops === opsBefore, opsBefore);
  } finally {
    await proxy.close();
    await waitForEmpty(url);
  }
}

/**
 * Durability of allocations and resume inputs across a hard restart, plus
 * takeover and active-graph cleanup. Uses a dedicated database.
 */
async function scenario11_AllocationDurability(dir: string): Promise<void> {
  header("durable allocations: restart, takeover and graph cleanup preserve resume input");
  const { handle: srv, url } = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8", LEASE_TTL_MS: "4000" });
  const dbPath = path.join(dir, "queue.sqlite");
  try {
    const parentOp = newOpId("dur-submit");
    const r = await call(url, "/requests", { opId: parentOp, keys: ["parent-one"] });
    const reqId = r.body.receipt.items[0].requestId;
    // Parent hands out the child group; compute the child so the parent has
    // a non-empty resume input when it is re-leased.
    const l1 = await call(url, "/worker/lease", { opId: newOpId("dur-parent"), workerId: "w-dur", ttlMs: 1000 });
    check("parent leased for declaration", l1.body.lease?.nodeKey === "parent-one", l1.body);
    await call(url, "/worker/declare", {
      opId: newOpId("dur-declare"),
      leaseId: l1.body.lease.leaseId,
      nodeKey: "parent-one",
      childKeys: ["shared-child"],
    });
    const lc = await call(url, "/worker/lease", { opId: newOpId("dur-child"), workerId: "w-dur", ttlMs: 2000 });
    check("child leased", lc.body.lease?.nodeKey === "shared-child", lc.body);
    await call(url, "/worker/complete", {
      opId: newOpId("dur-child-done"),
      leaseId: lc.body.lease.leaseId,
      nodeKey: "shared-child",
      outcome: { ok: true, result: 7 },
    });

    // Parent now runnable with childResults {shared-child:7}; take it once.
    const lpOp = newOpId("dur-parent-1");
    const lp = await call(url, "/worker/lease", { opId: lpOp, workerId: "w-dur", ttlMs: 1000 });
    check("resumed parent leased with full child result", lp.body.lease?.nodeKey === "parent-one"
      && eq(lp.body.lease.childResults, { "shared-child": 7 }), lp.body.lease);
    const savedLease = lp.body.lease;

    // Let it expire and be taken over by another worker.
    await sleep(1300);
    const takeoverOp = newOpId("dur-parent-2");
    const takeover = await call(url, "/worker/lease", { opId: takeoverOp, workerId: "w-taker", ttlMs: 4000 });
    check("expired allocation taken over by another worker", takeover.body.lease?.nodeKey === "parent-one", takeover.body);
    check("takeover carries the same resume input", eq(takeover.body.lease.childResults, savedLease.childResults), takeover.body.lease);
    check("takeover has a fresh token", takeover.body.lease.leaseId !== savedLease.leaseId);

    // Hard-kill the service, restart on the same file: both allocations can
    // be replayed verbatim, including the obstinate first token's inputs.
    await srv.stop("SIGKILL");
    const restarted = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8", LEASE_TTL_MS: "4000" });
    try {
      const firstAgain = await call(restarted.url, "/worker/lease", {
        opId: lpOp, workerId: "w-dur", ttlMs: 1000,
      });
      check("allocation replayed verbatim after restart (same token, attempt, deadline, inputs)",
        firstAgain.body.replay === true && eq(firstAgain.body.lease, savedLease), firstAgain.body);
      const takeoverAgain = await call(restarted.url, "/worker/lease", {
        opId: takeoverOp, workerId: "w-taker", ttlMs: 4000,
      });
      check("later allocation also replayed after restart", eq(takeoverAgain.body.lease, takeover.body.lease), takeoverAgain.body);

      // The superseded token cannot commit; the takeover token can.
      const stale = await call(restarted.url, "/worker/complete", {
        opId: newOpId("dur-stale"),
        leaseId: savedLease.leaseId,
        nodeKey: "parent-one",
        outcome: { ok: true, result: "stale" },
      });
      check("old token refused after takeover", stale.status === 409 && stale.body.error.code === "LEASE_OBSOLETE", stale.body);
      const valid = await call(restarted.url, "/worker/complete", {
        opId: newOpId("dur-valid"),
        leaseId: takeover.body.lease.leaseId,
        nodeKey: "parent-one",
        outcome: { ok: true, result: 7 },
      });
      check("current token completes", valid.status === 200, valid.body);
      const finalView = await waitForRequest(restarted.url, reqId, 10000).catch(() => null);
      check("request resolved through durable resume", finalView?.state === "succeeded" && finalView.result === 7, finalView);

      // Active graph is cleaned up; replaying the allocation still works from
      // the receipt alone.
      await waitForEmpty(restarted.url);
      const afterGc = await call(restarted.url, "/worker/lease", {
        opId: lpOp, workerId: "w-dur", ttlMs: 1000,
      });
      check("allocation still restorable after active graph cleanup", eq(afterGc.body.lease, savedLease), afterGc.body);
    } finally {
      await restarted.handle.stop();
    }
  } finally {
    await srv.stop().catch(() => {});
  }
}

/**
 * One snapshot per unchanged child-result group: re-leasing the same parent
 * again and again (takeover after takeover) must not grow storage per
 * delivery. Verified on the real database file.
 */
async function scenario12_ResumeInputDedup(): Promise<void> {
  header("resume-input dedup: repeated handoffs of one group store one snapshot");
  const dir = await mkdtemp(path.join(tmpdir(), "queue-dedup-"));
  const { handle, url } = await startServer(dir, { MAX_ACTIVE_REQUESTS: "8", LEASE_TTL_MS: "4000" });
  try {
    const r = await call(url, "/requests", { opId: newOpId("dedup-submit"), keys: ["parent-one"] });
    const reqId = r.body.receipt.items[0].requestId;
    // Parent declares its child group, then the child completes.
    const lp0 = await call(url, "/worker/lease", { opId: newOpId("dedup-p0"), workerId: "w-dedup", ttlMs: 4000 });
    check("parent declared its child group", lp0.body.lease?.nodeKey === "parent-one", lp0.body);
    await call(url, "/worker/declare", {
      opId: newOpId("dedup-d0"), leaseId: lp0.body.lease.leaseId, nodeKey: "parent-one", childKeys: ["shared-child"],
    });
    const lc = await call(url, "/worker/lease", { opId: newOpId("dedup-c0"), workerId: "w-dedup", ttlMs: 4000 });
    check("child leased", lc.body.lease?.nodeKey === "shared-child", lc.body);
    await call(url, "/worker/complete", {
      opId: newOpId("dedup-cc0"), leaseId: lc.body.lease.leaseId, nodeKey: "shared-child", outcome: { ok: true, result: 7 },
    });

    // Hand the resumed parent out several times with unchanged inputs. Each
    // allocation is a distinct opId; the resume input never changes.
    let handedOff = 0;
    for (let i = 0; i < 5; i++) {
      const lp = await call(url, "/worker/lease", { opId: newOpId(`dedup-hand-${i}`), workerId: "w-dedup", ttlMs: 4000 });
      if (!lp.body.lease || lp.body.lease.nodeKey !== "parent-one") break;
      check(`handoff ${i + 1} carries the full child result`, eq(lp.body.lease.childResults, { "shared-child": 7 }), lp.body.lease);
      await call(url, "/worker/abandon", {
        opId: newOpId(`dedup-ab-${i}`), leaseId: lp.body.lease.leaseId, nodeKey: "parent-one", reason: "handoff",
      });
      handedOff++;
    }
    check("parent handed off repeatedly with the same resume input", handedOff === 5, handedOff);

    // Complete it: the request resolves as normal.
    const last = await call(url, "/worker/lease", { opId: newOpId("dedup-final"), workerId: "w-dedup", ttlMs: 4000 });
    await call(url, "/worker/complete", {
      opId: newOpId("dedup-final-c"), leaseId: last.body.lease.leaseId, nodeKey: "parent-one", outcome: { ok: true, result: 7 },
    });
    const view = await waitForRequest(url, reqId, 10000);
    check("request succeeded after repeated handoffs", view.state === "succeeded" && view.result === 7, view);
    await waitForEmpty(url);

    const { DatabaseSync } = await import("node:sqlite");
    const db = new DatabaseSync(path.join(dir, "queue.sqlite"), { readOnly: true });
    const rows = db.prepare("SELECT data_hash, payload FROM child_snapshots").all() as { data_hash: string; payload: string }[];
    db.close();
    check("exactly one stored copy for the unchanged child-result group", rows.length === 1, rows);
    check("stored copy is the full resume input", rows[0]?.payload === JSON.stringify({ "shared-child": 7 }), rows);
  } finally {
    await handle.stop();
    await rm(dir, { recursive: true, force: true });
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
    await scenario10_LostLeaseResponse(server.url);

    await server.handle.stop();
    server = null;
    const restartDir = await mkdtemp(path.join(tmpdir(), "compute-queue-restart-"));
    await scenario7_RestartDurability(restartDir);
    const allocationDir = await mkdtemp(path.join(tmpdir(), "compute-queue-alloc-"));
    await scenario11_AllocationDurability(allocationDir);

    const main2Dir = path.join(root, "main2");
    await mkdir(main2Dir, { recursive: true });
    server = await startServer(main2Dir, { MAX_ACTIVE_REQUESTS: "8" });
    await scenario12_ResumeInputDedup();
    await scenario9_WorkerCrashAndFlaky(server.url, crashDir);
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
