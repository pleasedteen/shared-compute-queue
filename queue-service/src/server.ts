// Queue HTTP service. All state changes go through Store, which serializes
// them and stamps each receipt with a monotonic seq.

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { mkdirSync } from "node:fs";
import path from "node:path";
import { Store, StoreError } from "./store.ts";
import { ErrorCodes } from "./types.ts";

export interface ServerConfig {
  dbPath: string;
  port: number;
  host: string;
  maxActiveRequests: number;
  leaseTtlMs: number;
}

export function readConfig(env: NodeJS.ProcessEnv): ServerConfig {
  return {
    dbPath: env.QUEUE_DB || "./data/queue.sqlite",
    port: Number(env.PORT || 8080),
    host: env.HOST || "127.0.0.1",
    maxActiveRequests: Number(env.MAX_ACTIVE_REQUESTS || 64),
    leaseTtlMs: Number(env.LEASE_TTL_MS || 10_000),
  };
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(text),
  });
  res.end(text);
}

function readBody(req: IncomingMessage, limitBytes = 4 * 1024 * 1024): Promise<any> {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > limitBytes) {
        reject(new StoreError(ErrorCodes.BAD_REQUEST, "request body too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
      } catch {
        reject(new StoreError(ErrorCodes.BAD_REQUEST, "invalid JSON body"));
      }
    });
    req.on("error", reject);
  });
}

const HTTP_STATUS: Record<string, number> = {
  [ErrorCodes.CAPACITY_FULL]: 503,
  [ErrorCodes.NOT_FOUND]: 404,
  [ErrorCodes.UNKNOWN_OP]: 404,
  [ErrorCodes.LEASE_OBSOLETE]: 409,
  [ErrorCodes.CYCLE]: 422,
  [ErrorCodes.BAD_REQUEST]: 400,
  [ErrorCodes.ALREADY_CANCELLED]: 409,
};

export function createApp(store: Store, leaseTtlMs: number): Server {
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", "http://localhost");
      const path = url.pathname;
      const now = Date.now();

      if (req.method === "GET" && path === "/health") {
        return sendJson(res, 200, { ok: true, now, ...(await store.counts()) });
      }

      const body = await readBody(req);

      // ---- platform-facing endpoints ------------------------------------
      if (req.method === "POST" && path === "/requests") {
        const opId = String(body.opId ?? "");
        const keys: unknown = body.keys;
        if (!opId) throw new StoreError(ErrorCodes.BAD_REQUEST, "opId is required");
        if (!Array.isArray(keys) || keys.some((k) => typeof k !== "string" || k.length === 0)) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "keys must be a non-empty array of strings");
        }
        const env = await store.submit(opId, keys as string[], now);
        return sendJson(res, 200, env);
      }

      if (req.method === "GET" && path.startsWith("/requests/")) {
        const requestId = decodeURIComponent(path.slice("/requests/".length));
        const view = await store.getRequest(requestId);
        if (!view) throw new StoreError(ErrorCodes.NOT_FOUND, `unknown request ${requestId}`);
        return sendJson(res, 200, view);
      }

      if (req.method === "GET" && path === "/requests") {
        const limit = Number(url.searchParams.get("limit") || 50);
        const seqParam = url.searchParams.get("cursorSeq");
        const requestIdParam = url.searchParams.get("cursorRequestId");
        let cursor: { seq: number; requestId: string } | null = null;
        if (seqParam !== null || requestIdParam !== null) {
          if (!Number.isInteger(Number(seqParam)) || !requestIdParam) {
            throw new StoreError(
              ErrorCodes.BAD_REQUEST,
              "pagination requires both cursorSeq (integer) and cursorRequestId",
            );
          }
          cursor = { seq: Number(seqParam), requestId: requestIdParam };
        }
        return sendJson(res, 200, await store.history(limit, cursor));
      }

      if (req.method === "POST" && path === "/cancel") {
        const opId = String(body.opId ?? "");
        const requestId = String(body.requestId ?? "");
        if (!opId || !requestId) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "opId and requestId are required");
        }
        return sendJson(res, 200, await store.cancel(opId, requestId, now));
      }

      if (req.method === "GET" && path === "/ops") {
        const opId = url.searchParams.get("opId");
        if (!opId) throw new StoreError(ErrorCodes.BAD_REQUEST, "opId query parameter is required");
        const env = await store.getOp(opId);
        if (!env) throw new StoreError(ErrorCodes.UNKNOWN_OP, `unknown opId ${opId}`);
        return sendJson(res, 200, env);
      }

      // ---- worker-facing endpoints ---------------------------------------
      if (req.method === "POST" && path === "/worker/lease") {
        const workerId = String(body.workerId ?? "");
        const instanceId = body.instanceId === undefined || body.instanceId === null
          ? undefined
          : String(body.instanceId);
        const ttl = Number(body.ttlMs ?? leaseTtlMs);
        if (!workerId) throw new StoreError(ErrorCodes.BAD_REQUEST, "workerId is required");
        if (instanceId !== undefined && instanceId.length === 0) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "instanceId must be a non-empty string");
        }
        if (!Number.isFinite(ttl) || ttl < 100) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "ttlMs must be a number >= 100");
        }
        const out = await store.lease(workerId, ttl, now, instanceId);
        if (!out) return sendJson(res, 204, {});
        return sendJson(res, 200, out);
      }

      if (req.method === "POST" && path === "/worker/shutdown") {
        const opId = String(body.opId ?? "");
        const workerId = String(body.workerId ?? "");
        const instanceId = String(body.instanceId ?? "");
        const graceMs = Number(body.graceMs ?? 10_000);
        if (!opId || !workerId || !instanceId) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "opId, workerId and instanceId are required");
        }
        if (!Number.isFinite(graceMs) || graceMs < 100 || graceMs > 600_000) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "graceMs must be a number between 100 and 600000");
        }
        return sendJson(res, 200, await store.confirmShutdown(opId, workerId, instanceId, graceMs, now));
      }

      if (req.method === "POST" && path === "/worker/complete") {
        const opId = String(body.opId ?? "");
        const leaseId = Number(body.leaseId);
        const nodeKey = String(body.nodeKey ?? "");
        const outcome = body.outcome;
        if (!opId || !Number.isInteger(leaseId) || !nodeKey || !outcome || typeof outcome.ok !== "boolean") {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "opId, leaseId, nodeKey and outcome{ok,...} are required");
        }
        if (outcome.ok) {
          return sendJson(res, 200, await store.complete(opId, leaseId, nodeKey, { ok: true, result: outcome.result ?? null }, now));
        }
        const err = outcome.error || { code: "COMPUTATION_FAILED", message: "worker reported failure" };
        return sendJson(res, 200, await store.complete(opId, leaseId, nodeKey, {
          ok: false,
          error: { code: String(err.code ?? "COMPUTATION_FAILED"), message: String(err.message ?? "failed") },
        }, now));
      }

      if (req.method === "POST" && path === "/worker/abandon") {
        const opId = String(body.opId ?? "");
        const leaseId = Number(body.leaseId);
        const nodeKey = String(body.nodeKey ?? "");
        const reason = String(body.reason ?? "transient");
        if (!opId || !Number.isInteger(leaseId) || !nodeKey) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "opId, leaseId and nodeKey are required");
        }
        return sendJson(res, 200, await store.abandon(opId, leaseId, nodeKey, reason, now));
      }

      if (req.method === "POST" && path === "/worker/declare") {
        const opId = String(body.opId ?? "");
        const leaseId = Number(body.leaseId);
        const nodeKey = String(body.nodeKey ?? "");
        const childKeys = body.childKeys;
        if (!opId || !Number.isInteger(leaseId) || !nodeKey || !Array.isArray(childKeys)
            || childKeys.some((k) => typeof k !== "string")) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "opId, leaseId, nodeKey and string[] childKeys are required");
        }
        return sendJson(res, 200, await store.declare(opId, leaseId, nodeKey, childKeys, now));
      }

      if (req.method === "GET" && path === "/debug/active") {
        return sendJson(res, 200, await store.debugActive());
      }

      if (req.method === "GET" && path === "/debug/drains") {
        return sendJson(res, 200, await store.debugDrains());
      }

      sendJson(res, 404, { error: { code: "NOT_FOUND", message: `no route for ${req.method} ${path}` } });
    } catch (err) {
      if (err instanceof StoreError) {
        const status = HTTP_STATUS[err.code] ?? 500;
        return sendJson(res, status, { error: { code: err.code, message: err.message, detail: err.detail } });
      }
      const message = err instanceof Error ? err.message : String(err);
      sendJson(res, 500, { error: { code: "INTERNAL", message } });
    }
  });
  return server;
}

function start(): void {
  const cfg = readConfig(process.env);
  // Ensure the SQLite file's parent directory exists before opening it.
  const parent = path.dirname(path.resolve(cfg.dbPath));
  mkdirSync(parent, { recursive: true });
  const store = new Store({ dbPath: cfg.dbPath, maxActiveRequests: cfg.maxActiveRequests });
  const app = createApp(store, cfg.leaseTtlMs);

  // Periodic sweep so expired leases become stealable even when no lease
  // request happens to arrive at the exact expiry moment. The sweep only
  // reclaims timed-out rows; it never acquires work itself. The UPDATE only
  // touches leased rows in the active graph.
  const sweep = setInterval(() => {
    store.expireLeases(Date.now()).catch(() => {});
  }, Math.max(100, Math.floor(cfg.leaseTtlMs / 4)));
  sweep.unref();

  const server: Server = app.listen(cfg.port, cfg.host, () => {
    const addr = server.address();
    const port = typeof addr === "object" && addr ? addr.port : cfg.port;
    console.log(JSON.stringify({
      event: "queue-started",
      port,
      host: cfg.host,
      dbPath: cfg.dbPath,
      maxActiveRequests: cfg.maxActiveRequests,
      leaseTtlMs: cfg.leaseTtlMs,
    }));
  });

  const shutdown = (signal: string) => {
    console.log(JSON.stringify({ event: "shutdown", signal }));
    server.close(() => {
      store.close();
      process.exit(0);
    });
    setTimeout(() => process.exit(1), 2000).unref();
  };
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

if (import.meta.url === `file://${process.argv[1]}`) {
  start();
}
