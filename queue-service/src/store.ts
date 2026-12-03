// Persistent queue state machine backed by SQLite.
//
// Concurrency model: the queue service is a single process and every mutation
// runs inside `BEGIN IMMEDIATE` while holding an in-process mutex, so the
// observable history is exactly one serial commit order. Each committed
// mutation gets a monotonic `seq`; receipts carry that seq so clients can
// reconstruct the real order of operations.
//
// Active dependency graph:
//   nodes      - one row per currently needed computation, keyed by node_key
//   edges      - parent_key -> child_key, created atomically by declare()
//   request_roots - which top-level request retains which root node
// A node's `retain` counter = number of non-terminal requests rooted at it
// plus number of incoming edges from active parents. When retain reaches zero
// the node is deactivated immediately and the release cascades through the
// graph. Finished computations therefore disappear from the active graph as
// soon as nobody needs them, and a later same-key request starts fresh.

import { DatabaseSync } from "node:sqlite";
import { createHash } from "node:crypto";
import { ErrorCodes } from "./types.ts";
import type {
  DiagEvent,
  LeaseView,
  NodeState,
  ReceiptEnvelope,
  RequestDiagView,
  RequestState,
  RequestView,
  Result,
  SubmitItemResult,
} from "./types.ts";

export class StoreError extends Error {
  code: string;
  detail?: Result;
  constructor(code: string, message: string, detail?: Result) {
    super(message);
    this.name = "StoreError";
    this.code = code;
    this.detail = detail;
  }
}

interface NodeRow {
  node_key: string;
  state: NodeState;
  retain: number;
  payload: string | null;
  result: string | null;
  error: string | null;
  lease_id: number | null;
  worker_id: string | null;
  lease_expires_at: number | null;
  attempt: number;
  /** Computation instance id; bumped every time the same key is rebuilt. */
  epoch: number;
  created_at: number;
  updated_at: number;
}

type Row = Record<string, unknown>;

const TERMINAL_REQUEST_STATES: RequestState[] = ["succeeded", "failed", "cancelled"];
const ACTIVE_REQUEST_STATES: RequestState[] = ["queued", "running"];
const ACTIVE_REQUEST_STATES_SQL = ACTIVE_REQUEST_STATES.map(() => "?").join(",");

function sha16(input: string): string {
  return createHash("sha256").update(input).digest("hex").slice(0, 16);
}

function parseJson<T>(text: string | null): T | null {
  if (text === null || text === undefined) return null;
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

export interface StoreConfig {
  dbPath: string;
  maxActiveRequests: number;
}

export class Store {
  readonly db: DatabaseSync;
  readonly maxActiveRequests: number;
  private mutex = Promise.resolve();
  private stmts = new Map<string, ReturnType<DatabaseSync["prepare"]>>();

  constructor(cfg: StoreConfig) {
    this.maxActiveRequests = cfg.maxActiveRequests;
    this.db = new DatabaseSync(cfg.dbPath);
    this.db.exec("PRAGMA journal_mode=WAL");
    this.db.exec("PRAGMA synchronous=FULL");
    this.db.exec("PRAGMA foreign_keys=ON");
    this.db.exec("PRAGMA busy_timeout=5000");
    this.migrate();
  }

  close(): void {
    this.db.close();
  }

  // ---------------------------------------------------------------- schema

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS ops (
        op_id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        seq INTEGER NOT NULL,
        receipt TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS requests (
        request_id TEXT PRIMARY KEY,
        op_id TEXT NOT NULL,
        key TEXT NOT NULL,
        state TEXT NOT NULL,
        result TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        finished_at INTEGER,
        seq INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_requests_state ON requests(state, created_at);
      CREATE INDEX IF NOT EXISTS idx_requests_op ON requests(op_id);
      CREATE TABLE IF NOT EXISTS nodes (
        node_key TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        retain INTEGER NOT NULL,
        payload TEXT,
        result TEXT,
        error TEXT,
        lease_id INTEGER,
        worker_id TEXT,
        lease_expires_at INTEGER,
        attempt INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_nodes_state ON nodes(state, lease_expires_at);
      CREATE TABLE IF NOT EXISTS edges (
        parent_key TEXT NOT NULL,
        child_key TEXT NOT NULL,
        PRIMARY KEY (parent_key, child_key)
      );
      CREATE INDEX IF NOT EXISTS idx_edges_child ON edges(child_key);
      CREATE TABLE IF NOT EXISTS request_roots (
        request_id TEXT NOT NULL,
        node_key TEXT NOT NULL,
        PRIMARY KEY (request_id, node_key)
      );
      CREATE INDEX IF NOT EXISTS idx_roots_node ON request_roots(node_key);
      -- Diagnostics: lease-lifecycle events are recorded once per computation
      -- instance (epoch), never per sharing request. A request's visibility is
      -- a [from_id, to_id] window over its epoch's events, so one registration
      -- is O(1) rows no matter how many requests share the computation, and a
      -- per-request query reads only its own window via the indexes below.
      CREATE TABLE IF NOT EXISTS diag_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        epoch INTEGER NOT NULL,
        node_key TEXT NOT NULL,
        seq INTEGER,
        kind TEXT NOT NULL,
        lease_id INTEGER,
        worker_id TEXT,
        attempt INTEGER,
        reason TEXT,
        detail TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_diag_epoch ON diag_events(epoch, id);
      CREATE TABLE IF NOT EXISTS request_windows (
        request_id TEXT NOT NULL,
        epoch INTEGER NOT NULL,
        from_id INTEGER NOT NULL,
        to_id INTEGER,
        PRIMARY KEY (request_id, epoch)
      );
    `);
    const meta = this.db.prepare("SELECT value FROM meta WHERE key='schema_version'").get() as
      | { value: string }
      | undefined;
    if (!meta) {
      this.db.prepare("INSERT INTO meta(key, value) VALUES('schema_version', '1')").run();
      this.db.prepare("INSERT INTO meta(key, value) VALUES('seq', '0')").run();
      this.db.prepare("INSERT INTO meta(key, value) VALUES('lease_seq', '0')").run();
    }
    this.db.prepare("INSERT OR IGNORE INTO meta(key, value) VALUES('epoch_seq', '0')").run();
    // Upgrade path for databases created before diagnostics existed.
    const nodeCols = this.db.prepare("PRAGMA table_info(nodes)").all() as { name: string }[];
    if (!nodeCols.some((c) => c.name === "epoch")) {
      this.db.exec("ALTER TABLE nodes ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0");
    }
  }

  private prep(sql: string) {
    let s = this.stmts.get(sql);
    if (!s) {
      s = this.db.prepare(sql);
      this.stmts.set(sql, s);
    }
    return s;
  }

  // Serialize all async entry points so even overlapping event-loop tasks
  // commit in a well-defined order.
  private async locked<T>(fn: () => T): Promise<T> {
    const prev = this.mutex;
    let release: () => void;
    this.mutex = new Promise<void>((r) => {
      release = r;
    });
    await prev;
    try {
      return fn();
    } finally {
      release!();
    }
  }

  private tx<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const out = fn();
      this.db.exec("COMMIT");
      return out;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // ignore secondary rollback failure
      }
      throw err;
    }
  }

  private nextSeq(): number {
    this.prep("UPDATE meta SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT) WHERE key='seq'").run();
    const row = this.prep("SELECT value FROM meta WHERE key='seq'").get() as { value: string };
    return Number(row.value);
  }

  private nextLeaseId(): number {
    this.prep("UPDATE meta SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT) WHERE key='lease_seq'").run();
    const row = this.prep("SELECT value FROM meta WHERE key='lease_seq'").get() as { value: string };
    return Number(row.value);
  }

  private nextEpochId(): number {
    this.prep("UPDATE meta SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT) WHERE key='epoch_seq'").run();
    const row = this.prep("SELECT value FROM meta WHERE key='epoch_seq'").get() as { value: string };
    return Number(row.value);
  }

  // ---------------------------------------------------------- diagnostics
  //
  // Lease-lifecycle facts (lease granted, work-start confirmed, lease ended
  // and why) are appended once per computation instance. Requests see the
  // slice of their epoch's log that became effective while they depended on
  // it; the log itself is plain history and survives cancellation, node
  // reclamation and restarts.

  private recordDiag(
    epoch: number,
    nodeKey: string,
    seq: number | null,
    kind: "lease" | "start" | "lease_end",
    leaseId: number | null,
    workerId: string | null,
    attempt: number | null,
    reason: string | null,
    detail: unknown,
    now: number,
  ): void {
    this.prep(
      `INSERT INTO diag_events(epoch, node_key, seq, kind, lease_id, worker_id, attempt, reason, detail, created_at)
       VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run(
      epoch,
      nodeKey,
      seq,
      kind,
      leaseId,
      workerId,
      attempt,
      reason,
      detail === null || detail === undefined ? null : JSON.stringify(detail),
      now,
    );
  }

  /** Open the request's visibility window on its root computation: events
   *  already committed before the request attached stay invisible to it. */
  private openRequestWindow(requestId: string, epoch: number): void {
    const max = this.prep("SELECT COALESCE(MAX(id), 0) AS m FROM diag_events WHERE epoch=?").get(epoch) as {
      m: number;
    };
    this.prep(
      "INSERT OR IGNORE INTO request_windows(request_id, epoch, from_id, to_id) VALUES(?, ?, ?, NULL)",
    ).run(requestId, epoch, max.m + 1);
  }

  /** Close the window when the request stops depending on the computation
   *  (succeeded, failed or cancelled): later events of the epoch — including
   *  cascade effects of this very detach — stay invisible to the request. */
  private closeRequestWindow(requestId: string): void {
    this.prep(
      `UPDATE request_windows SET to_id = (
         SELECT COALESCE(MAX(id), request_windows.from_id - 1) FROM diag_events
          WHERE epoch = request_windows.epoch
       ) WHERE request_id=? AND to_id IS NULL`,
    ).run(requestId);
  }

  /** Reclaim every lease whose TTL has elapsed, recording one lease_end
   *  ("expired") event per reclaimed lease. Bounded by active leased rows. */
  private reclaimExpiredLeases(now: number): void {
    const expired = this.prep(
      "SELECT node_key, epoch, lease_id, worker_id, attempt, lease_expires_at FROM nodes " +
        "WHERE state='leased' AND lease_expires_at <= ?",
    ).all(now) as {
      node_key: string;
      epoch: number;
      lease_id: number | null;
      worker_id: string | null;
      attempt: number;
      lease_expires_at: number | null;
    }[];
    if (expired.length === 0) return;
    this.prep(
      "UPDATE nodes SET state='runnable', lease_id=NULL, worker_id=NULL, lease_expires_at=NULL, updated_at=? " +
        "WHERE state='leased' AND lease_expires_at <= ?",
    ).run(now, now);
    for (const e of expired) {
      this.recordDiag(e.epoch, e.node_key, null, "lease_end", e.lease_id, e.worker_id, e.attempt, "expired",
        { expiredAt: e.lease_expires_at }, now);
    }
  }

  // ------------------------------------------------------------- operations

  /**
   * Submit one batch of validation requests. The whole batch is one atomic
   * operation: capacity rejection rejects every item and writes nothing.
   */
  async submit(
    opId: string,
    keys: string[],
    now: number,
  ): Promise<ReceiptEnvelope<{ items: SubmitItemResult[] }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);

        if (keys.length === 0) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "batch must contain at least one key");
        }

        // Plan the batch without writing anything. A request that can be
        // answered from an already-terminal active node (succeeded/failed)
        // consumes no capacity slot; only genuinely new/ongoing work does.
        const seen = new Set<string>();
        const plan = keys.map((key, index) => {
          const duplicateInBatch = seen.has(key);
          seen.add(key);
          const requestId = "req_" + sha16(`${opId}|${key}|${index}`);
          const node = this.getNode(key);
          const needsSlot = !node || (node.state !== "succeeded" && node.state !== "failed");
          return { key, requestId, duplicateInBatch, node, needsSlot };
        });
        const slotsNeeded = plan.filter((p) => p.needsSlot).length;
        const activeCount = this.prep(
          `SELECT COUNT(*) AS n FROM requests WHERE state IN (${ACTIVE_REQUEST_STATES_SQL})`,
        ).get(...ACTIVE_REQUEST_STATES) as { n: number };
        if (activeCount.n + slotsNeeded > this.maxActiveRequests) {
          throw new StoreError(
            ErrorCodes.CAPACITY_FULL,
            `active request limit is ${this.maxActiveRequests}; currently ${activeCount.n} active, batch needs ${slotsNeeded} new slot(s)`,
            { limit: this.maxActiveRequests, active: activeCount.n, requested: keys.length, slotsNeeded },
          );
        }

        const seq = this.nextSeq();
        const items: SubmitItemResult[] = [];
        for (const p of plan) {
          const { key, requestId, duplicateInBatch } = p;
          let node = p.node;
          if (!node) {
            this.insertNode(key, null, now);
            node = this.getNode(key)!;
          }
          this.prep(
            `INSERT INTO requests(request_id, op_id, key, state, result, error, created_at, finished_at, seq)
             VALUES(?, ?, ?, 'queued', NULL, NULL, ?, NULL, ?)`,
          ).run(requestId, opId, key, now, seq);

          // A still-active node that already reached a terminal state can be
          // answered immediately: reuse the committed success, or inherit the
          // failure reason. Only live (runnable/leased/waiting) nodes need a
          // request_roots link and a retainer.
          if (node.state === "succeeded") {
            const result = parseJson(node.result);
            this.finalizeRequest(requestId, "succeeded", now, result, null);
            items.push({ key, requestId, state: "succeeded", result, error: null, duplicateInBatch });
            continue;
          }
          if (node.state === "failed") {
            const error = parseJson(node.error) as { code: string; message: string; detail?: Result } | null;
            this.finalizeRequest(requestId, "failed", now, null, error);
            items.push({ key, requestId, state: "failed", result: null, error, duplicateInBatch });
            continue;
          }

          this.prep("INSERT INTO request_roots(request_id, node_key) VALUES(?, ?)").run(requestId, key);
          this.changeRetain(key, +1, now);
          node = this.getNode(key)!;
          this.openRequestWindow(requestId, node.epoch);
          const state: RequestState = node.state === "runnable" || node.state === "leased" ? "running" : "queued";
          if (state === "running") {
            this.prep("UPDATE requests SET state='running' WHERE request_id=?").run(requestId);
          }
          items.push({
            key,
            requestId,
            state,
            result: parseJson(node.result),
            error: parseJson(node.error),
            duplicateInBatch,
          });
        }
        return this.writeOp(opId, "submit", seq, now, { items });
      }),
    );
  }

  /** Cancel one request. Computations still needed by other requests survive. */
  async cancel(
    opId: string,
    requestId: string,
    now: number,
  ): Promise<ReceiptEnvelope<{ requestId: string; state: RequestState }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);

        const req = this.getRequestRow(requestId);
        if (!req) throw new StoreError(ErrorCodes.NOT_FOUND, `unknown request ${requestId}`);

        const seq = this.nextSeq();
        let state = req.state as RequestState;
        if (!TERMINAL_REQUEST_STATES.includes(state)) {
          state = "cancelled";
          this.prep(
            "UPDATE requests SET state='cancelled', finished_at=?, seq=? WHERE request_id=?",
          ).run(now, seq, requestId);
          // The request's diagnostic window closes here: the cascade below
          // (and anything the computation does afterwards) is no longer part
          // of this request's timeline.
          this.closeRequestWindow(requestId);
          // The request stops retaining its root; cascade may deactivate
          // computations that nobody else needs.
          this.prep("DELETE FROM request_roots WHERE request_id=?").run(requestId);
          this.changeRetain(req.key, -1, now);
        }
        return this.writeOp(opId, "cancel", seq, now, { requestId, state });
      }),
    );
  }

  /**
   * Reclaim leases whose TTL has elapsed. This never acquires work itself;
   * it only makes timed-out nodes runnable again so another worker can take
   * over. Touches leased rows in the active graph only.
   */
  async expireLeases(now: number): Promise<number> {
    return this.locked(() =>
      this.tx(() => {
        const before = this.prep(
          "SELECT COUNT(*) AS n FROM nodes WHERE state='leased' AND lease_expires_at <= ?",
        ).get(now) as { n: number };
        this.reclaimExpiredLeases(now);
        return before.n;
      }),
    );
  }

  /**
   * Lease the next runnable computation. Expired leases are reclaimed first.
   * Returns null when the active graph currently has nothing runnable.
   */
  async lease(
    workerId: string,
    ttlMs: number,
    now: number,
  ): Promise<{ seq: number; lease: LeaseView } | null> {
    return this.locked(() =>
      this.tx(() => {
        // Opportunistic expiry: bounded by leased rows only, independent of
        // historical request/op volume.
        this.reclaimExpiredLeases(now);

        const pick = this.prep(
          "SELECT node_key FROM nodes WHERE state='runnable' ORDER BY created_at, node_key LIMIT 1",
        ).get() as { node_key: string } | undefined;
        if (!pick) return null;

        const seq = this.nextSeq();
        const leaseId = this.nextLeaseId();
        const expiresAt = now + ttlMs;
        this.prep(
          "UPDATE nodes SET state='leased', lease_id=?, worker_id=?, lease_expires_at=?, attempt=attempt+1, updated_at=? " +
            "WHERE node_key=? AND state='runnable'",
        ).run(leaseId, workerId, expiresAt, now, pick.node_key);
        this.prep(
          "UPDATE requests SET state='running' WHERE state='queued' AND request_id IN " +
            "(SELECT request_id FROM request_roots WHERE node_key=?)",
        ).run(pick.node_key);

        const node = this.getNode(pick.node_key)!;
        this.recordDiag(node.epoch, node.node_key, seq, "lease", leaseId, workerId, node.attempt, null,
          { expiresAt }, now);
        const childRows = this.prep(
          `SELECT c.node_key AS k, c.result AS r FROM edges e
             JOIN nodes c ON c.node_key = e.child_key
            WHERE e.parent_key = ? AND c.state = 'succeeded'`,
        ).all(pick.node_key) as { k: string; r: string | null }[];
        const childResults: Record<string, Result> = {};
        for (const row of childRows) childResults[row.k] = parseJson(row.r);

        return {
          seq,
          lease: {
            leaseId,
            nodeKey: node.node_key,
            payload: parseJson(node.payload),
            attempt: node.attempt,
            childResults,
            expiresAt,
          },
        };
      }),
    );
  }

  /**
   * Register that the lease holder actually started executing. The worker
   * must wait for this receipt before doing any work. Retrying with the same
   * opId after a lost response replays the original receipt, and even a
   * fresh opId cannot record a second confirmation for the same lease — one
   * lease gets exactly one work-start event, regardless of how many requests
   * share the computation.
   */
  async start(
    opId: string,
    leaseId: number,
    nodeKey: string,
    now: number,
  ): Promise<ReceiptEnvelope<{ nodeKey: string; leaseId: number; state: NodeState; recorded: boolean }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);
        this.assertValidLease(nodeKey, leaseId, now);

        const seq = this.nextSeq();
        const node = this.getNode(nodeKey)!;
        const prior = this.prep(
          "SELECT id FROM diag_events WHERE epoch=? AND kind='start' AND lease_id=? LIMIT 1",
        ).get(node.epoch, leaseId);
        let recorded = false;
        if (!prior) {
          this.recordDiag(node.epoch, nodeKey, seq, "start", leaseId, node.worker_id, node.attempt, null, null, now);
          recorded = true;
        }
        return this.writeOp(opId, "start", seq, now, {
          nodeKey,
          leaseId,
          state: "leased" as NodeState,
          recorded,
        });
      }),
    );
  }

  /** Complete a leased computation, either successfully or with a failure. */
  async complete(
    opId: string,
    leaseId: number,
    nodeKey: string,
    outcome: { ok: true; result: Result } | { ok: false; error: { code: string; message: string } },
    now: number,
  ): Promise<ReceiptEnvelope<{ nodeKey: string; state: NodeState }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);
        this.assertValidLease(nodeKey, leaseId, now);

        const seq = this.nextSeq();
        // Record the lease end before finalizing dependents, so their
        // diagnostic windows close with this event included.
        const leased = this.getNode(nodeKey)!;
        this.recordDiag(
          leased.epoch,
          nodeKey,
          seq,
          "lease_end",
          leaseId,
          leased.worker_id,
          leased.attempt,
          outcome.ok ? "completed" : "failed",
          outcome.ok ? null : { code: outcome.error.code, message: outcome.error.message },
          now,
        );
        if (outcome.ok) {
          this.succeedNode(nodeKey, outcome.result, now);
        } else {
          this.failNode(
            nodeKey,
            { code: outcome.error.code, message: outcome.error.message },
            now,
          );
        }
        const after = this.getNode(nodeKey);
        return this.writeOp(
          opId,
          "complete",
          seq,
          now,
          { nodeKey, state: after ? after.state : "succeeded" },
        );
      }),
    );
  }

  /**
   * Voluntarily give up a lease because of a *transient* problem. The node
   * becomes runnable again (no failure is recorded) and keeps its attempt
   * count, so the next lease hands the retry back to a worker.
   */
  async abandon(
    opId: string,
    leaseId: number,
    nodeKey: string,
    reason: string,
    now: number,
  ): Promise<ReceiptEnvelope<{ nodeKey: string; state: NodeState }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);
        this.assertValidLease(nodeKey, leaseId, now);
        const seq = this.nextSeq();
        const node = this.getNode(nodeKey)!;
        this.recordDiag(node.epoch, nodeKey, seq, "lease_end", leaseId, node.worker_id, node.attempt,
          "abandoned", { reason }, now);
        this.prep(
          "UPDATE nodes SET state='runnable', lease_id=NULL, worker_id=NULL, lease_expires_at=NULL, updated_at=? WHERE node_key=?",
        ).run(now, nodeKey);
        return this.writeOp(opId, "abandon", seq, now, { nodeKey, state: "runnable" as NodeState, reason });
      }),
    );
  }

  /**
   * Atomically declare a whole group of sub-computations and pause the parent.
   * A cycle makes the declaring computation (and every dependent top-level
   * request) fail immediately, releasing their capacity slots.
   */
  async declare(
    opId: string,
    leaseId: number,
    parentKey: string,
    childKeysInput: string[],
    now: number,
  ): Promise<ReceiptEnvelope<{ nodeKey: string; state: NodeState; children: string[] }>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);
        this.assertValidLease(parentKey, leaseId, now);

        const childKeys = [...new Set(childKeysInput)];
        if (childKeys.length === 0) {
          throw new StoreError(ErrorCodes.BAD_REQUEST, "declare requires at least one child key");
        }

        // Cycle detection, purely against the current active graph:
        // a new edge parent->child creates a cycle iff child can already
        // reach parent (including child === parent).
        const reachesParent = new Set<string>();
        for (const child of childKeys) {
          if (child === parentKey || this.canReach(child, parentKey)) {
            reachesParent.add(child);
          }
        }
        if (reachesParent.size > 0) {
          const seq = this.nextSeq();
          const error = {
            code: ErrorCodes.CYCLE,
            message: `declaring children ${[...reachesParent].join(", ")} would create a dependency cycle through ${parentKey}`,
            detail: { parent: parentKey, cyclicChildren: [...reachesParent] },
          };
          const leased = this.getNode(parentKey)!;
          this.recordDiag(leased.epoch, parentKey, seq, "lease_end", leaseId, leased.worker_id,
            leased.attempt, "failed", error, now);
          this.failNode(parentKey, error, now);
          return this.writeOp(opId, "declare", seq, now, {
            nodeKey: parentKey,
            state: "failed" as NodeState,
            children: childKeys,
            cycle: error,
          });
        }

        const seq = this.nextSeq();
        for (const child of childKeys) {
          if (!this.getNode(child)) this.insertNode(child, null, now);
          const inserted = this.prep(
            "INSERT OR IGNORE INTO edges(parent_key, child_key) VALUES(?, ?)",
          ).run(parentKey, child);
          if (inserted.changes > 0) this.changeRetain(child, +1, now);
        }
        const leased = this.getNode(parentKey)!;
        this.recordDiag(leased.epoch, parentKey, seq, "lease_end", leaseId, leased.worker_id,
          leased.attempt, "declared", { children: childKeys }, now);
        this.prep(
          "UPDATE nodes SET state='waiting', lease_id=NULL, worker_id=NULL, lease_expires_at=NULL, updated_at=? WHERE node_key=?",
        ).run(now, parentKey);
        // Children may already be finished (shared results): resume at once
        // when every child is already successful.
        this.tryResumeParent(parentKey, now);
        const after = this.getNode(parentKey)!;
        return this.writeOp(opId, "declare", seq, now, {
          nodeKey: parentKey,
          state: after.state,
          children: childKeys,
        });
      }),
    );
  }

  // --------------------------------------------------------------- queries

  async getRequest(requestId: string): Promise<RequestView | null> {
    return this.locked(() => {
      const row = this.getRequestRow(requestId);
      return row ? this.requestView(row) : null;
    });
  }

  /**
   * Per-request diagnostic timeline: every lease grant, work-start
   * confirmation and lease end (with its reason) that became effective while
   * this request depended on the shared computation, in real commit order.
   * Reads only the request's own window rows and the matching event range —
   * never scans unrelated history.
   */
  async getRequestDiag(requestId: string): Promise<RequestDiagView | null> {
    return this.locked(() => {
      const req = this.getRequestRow(requestId);
      if (!req) return null;
      const windows = this.prep(
        "SELECT epoch, from_id, to_id FROM request_windows WHERE request_id=? ORDER BY epoch",
      ).all(requestId) as { epoch: number; from_id: number; to_id: number | null }[];
      const events: DiagEvent[] = [];
      for (const w of windows) {
        const rows = this.prep(
          "SELECT * FROM diag_events WHERE epoch=? AND id>=? AND (? IS NULL OR id<=?) ORDER BY id",
        ).all(w.epoch, w.from_id, w.to_id, w.to_id) as Row[];
        for (const r of rows) events.push(this.diagEventView(r));
      }
      events.sort((a, b) => a.id - b.id);
      return {
        requestId,
        key: req.key as string,
        state: req.state as RequestState,
        events,
      };
    });
  }

  async getOp(opId: string) {
    return this.locked(() => {
      const row = this.getOpRow(opId);
      return row ? this.envelopeFromRow(row) : null;
    });
  }

  async history(limit: number, cursor: { seq: number; requestId: string } | null): Promise<{
    requests: RequestView[];
    nextCursor: { seq: number; requestId: string } | null;
  }> {
    return this.locked(() => {
      const take = Math.max(1, Math.min(100, Math.floor(limit) || 50));
      // Keyset pagination on the unique tuple (seq, request_id): requests in
      // one batch share a seq, so filtering by seq alone would silently skip
      // the rest of that batch when turning a page.
      const rows = cursor === null
        ? (this.prep(
            "SELECT * FROM requests ORDER BY seq DESC, request_id DESC LIMIT ?",
          ).all(take + 1) as Row[])
        : (this.prep(
            "SELECT * FROM requests WHERE (seq < ? OR (seq = ? AND request_id < ?)) " +
              "ORDER BY seq DESC, request_id DESC LIMIT ?",
          ).all(cursor.seq, cursor.seq, cursor.requestId, take + 1) as Row[]);
      const page = rows.slice(0, take);
      const last = page[page.length - 1] as Row | undefined;
      const nextCursor = rows.length > take && last
        ? { seq: last.seq as number, requestId: last.request_id as string }
        : null;
      return { requests: page.map((r) => this.requestView(r)), nextCursor };
    });
  }

  /** Snapshot of the active dependency graph (test/observability helper). */
  async debugActive() {
    return this.locked(() => {
      const nodes = (this.prep("SELECT * FROM nodes ORDER BY node_key").all() as NodeRow[]).map((n) => ({
        nodeKey: n.node_key,
        state: n.state,
        retain: n.retain,
        attempt: n.attempt,
        result: parseJson(n.result),
        error: parseJson(n.error),
        leaseId: n.lease_id,
        workerId: n.worker_id,
        leaseExpiresAt: n.lease_expires_at,
      }));
      const edges = (this.prep("SELECT * FROM edges ORDER BY parent_key, child_key").all() as {
        parent_key: string;
        child_key: string;
      }[]).map((e) => ({ parent: e.parent_key, child: e.child_key }));
      return { nodes, edges };
    });
  }

  async counts() {
    return this.locked(() => {
      const requests = this.prep("SELECT COUNT(*) AS n FROM requests").get() as { n: number };
      const activeRequests = this.prep(
        `SELECT COUNT(*) AS n FROM requests WHERE state IN (${ACTIVE_REQUEST_STATES_SQL})`,
      ).get(...ACTIVE_REQUEST_STATES) as { n: number };
      const nodes = this.prep("SELECT COUNT(*) AS n FROM nodes").get() as { n: number };
      const ops = this.prep("SELECT COUNT(*) AS n FROM ops").get() as { n: number };
      const diagEvents = this.prep("SELECT COUNT(*) AS n FROM diag_events").get() as { n: number };
      return {
        requests: requests.n,
        activeRequests: activeRequests.n,
        activeNodes: nodes.n,
        ops: ops.n,
        diagEvents: diagEvents.n,
      };
    });
  }

  // ------------------------------------------------------- graph primitives

  private getNode(key: string): NodeRow | undefined {
    return this.prep("SELECT * FROM nodes WHERE node_key=?").get(key) as NodeRow | undefined;
  }

  private insertNode(key: string, payload: Result, now: number): void {
    // Every (re)build of a key is a fresh computation instance, so events of
    // a later same-key attempt can never leak into an old request's window.
    const epoch = this.nextEpochId();
    this.prep(
      `INSERT INTO nodes(node_key, state, retain, payload, result, error, lease_id, worker_id,
         lease_expires_at, attempt, epoch, created_at, updated_at)
       VALUES(?, 'runnable', 0, ?, NULL, NULL, NULL, NULL, NULL, 0, ?, ?, ?)`,
    ).run(key, payload === null ? null : JSON.stringify(payload), epoch, now, now);
  }

  /**
   * Adjust a node's retainer count. A drop to zero deactivates the node and
   * releases everything it was connected to, iteratively, inside one tx.
   * Only active-graph rows are ever touched.
   */
  private changeRetain(key: string, delta: number, now: number): void {
    const stack: { key: string; delta: number }[] = [{ key, delta }];
    while (stack.length > 0) {
      const item = stack.pop()!;
      const node = this.getNode(item.key);
      if (!node) continue;
      const next = node.retain + item.delta;
      if (next > 0) {
        this.prep("UPDATE nodes SET retain=? WHERE node_key=?").run(next, item.key);
        continue;
      }
      if (next < 0) {
        throw new Error(`invariant: retain of ${item.key} went negative`);
      }
      // retain === 0: nobody needs this computation anymore.
      if (node.state === "leased") {
        // A worker still holds the lease: record why it ends. Dependents
        // already detached (their windows are closed), so this event is pure
        // epoch history.
        this.recordDiag(node.epoch, node.node_key, null, "lease_end", node.lease_id, node.worker_id,
          node.attempt, "invalidated", { cause: "no remaining dependent" }, now);
      }
      this.prep("DELETE FROM request_roots WHERE node_key=?").run(item.key);
      const parents = this.prep("SELECT parent_key FROM edges WHERE child_key=?").all(item.key) as {
        parent_key: string;
      }[];
      const children = this.prep("SELECT child_key FROM edges WHERE parent_key=?").all(item.key) as {
        child_key: string;
      }[];
      this.prep("DELETE FROM edges WHERE parent_key=? OR child_key=?").run(item.key, item.key);
      this.prep("DELETE FROM nodes WHERE node_key=?").run(item.key);
      for (const p of parents) stack.push({ key: p.parent_key, delta: -1 });
      for (const c of children) stack.push({ key: c.child_key, delta: -1 });
    }
  }

  /** True iff there is a directed path `from` -> ... -> `to` in active edges. */
  private canReach(from: string, to: string): boolean {
    const seen = new Set<string>();
    const stack = [from];
    while (stack.length > 0) {
      const cur = stack.pop()!;
      if (cur === to) return true;
      if (seen.has(cur)) continue;
      seen.add(cur);
      const rows = this.prep("SELECT child_key FROM edges WHERE parent_key=?").all(cur) as {
        child_key: string;
      }[];
      for (const r of rows) stack.push(r.child_key);
    }
    return false;
  }

  private assertValidLease(nodeKey: string, leaseId: number, now: number): void {
    const node = this.getNode(nodeKey);
    if (!node) {
      throw new StoreError(ErrorCodes.LEASE_OBSOLETE, `node ${nodeKey} is no longer active`);
    }
    if (node.state !== "leased" || node.lease_id !== leaseId) {
      throw new StoreError(
        ErrorCodes.LEASE_OBSOLETE,
        `lease ${leaseId} on ${nodeKey} is not the current valid lease (current lease ${node.lease_id}, state ${node.state})`,
      );
    }
    if (node.lease_expires_at !== null && node.lease_expires_at <= now) {
      throw new StoreError(
        ErrorCodes.LEASE_OBSOLETE,
        `lease ${leaseId} on ${nodeKey} expired at ${node.lease_expires_at}`,
      );
    }
  }

  /**
   * Mark a node failed and propagate the failure up the graph. Every request
   * rooted at a failed node fails with the same reason; capacity slots are
   * released by the retainer cascade once the requests become terminal.
   */
  private failNode(
    key: string,
    error: { code: string; message: string; detail?: Result },
    now: number,
  ): void {
    const failing: string[] = [key];
    const finalizedRoots: string[] = [];
    while (failing.length > 0) {
      const curKey = failing.pop()!;
      const node = this.getNode(curKey);
      if (!node || node.state === "failed") continue;
      this.prep(
        "UPDATE nodes SET state='failed', result=NULL, error=?, lease_id=NULL, worker_id=NULL, lease_expires_at=NULL, updated_at=? WHERE node_key=?",
      ).run(JSON.stringify(error), now, curKey);
      const roots = this.prep("SELECT request_id FROM request_roots WHERE node_key=?").all(curKey) as {
        request_id: string;
      }[];
      for (const r of roots) {
        this.finalizeRequest(r.request_id, "failed", now, null, error);
        finalizedRoots.push(curKey);
      }
      const parents = this.prep("SELECT DISTINCT parent_key FROM edges WHERE child_key=?").all(curKey) as {
        parent_key: string;
      }[];
      for (const p of parents) failing.push(p.parent_key);
    }
    // Terminal requests no longer retain their roots; cascade deactivation.
    for (const rootKey of finalizedRoots) this.changeRetain(rootKey, -1, now);
  }

  private succeedNode(key: string, result: Result, now: number): void {
    this.prep(
      "UPDATE nodes SET state='succeeded', result=?, error=NULL, lease_id=NULL, worker_id=NULL, lease_expires_at=NULL, updated_at=? WHERE node_key=?",
    ).run(JSON.stringify(result), now, key);
    const roots = this.prep("SELECT request_id FROM request_roots WHERE node_key=?").all(key) as {
      request_id: string;
    }[];
    for (const r of roots) this.finalizeRequest(r.request_id, "succeeded", now, result, null);
    this.tryResumeParentsOf(key, now);
    for (const r of roots) this.changeRetain(key, -1, now);
  }

  /** Resume every waiting parent whose children have all succeeded. */
  private tryResumeParentsOf(childKey: string, now: number): void {
    const parents = this.prep("SELECT DISTINCT parent_key FROM edges WHERE child_key=?").all(childKey) as {
      parent_key: string;
    }[];
    for (const p of parents) this.tryResumeParent(p.parent_key, now);
  }

  private tryResumeParent(parentKey: string, now: number): void {
    const parent = this.getNode(parentKey);
    if (!parent || parent.state !== "waiting") return;
    const pending = this.prep(
      `SELECT COUNT(*) AS n FROM edges e JOIN nodes c ON c.node_key = e.child_key
        WHERE e.parent_key = ? AND c.state <> 'succeeded'`,
    ).get(parentKey) as { n: number };
    if (pending.n === 0) {
      this.prep("UPDATE nodes SET state='runnable', updated_at=? WHERE node_key=?").run(now, parentKey);
      // A resumed parent may itself unblock grandparents once it finishes;
      // nothing else to do here - workers pick runnable nodes up.
    }
  }

  private finalizeRequest(
    requestId: string,
    state: RequestState,
    now: number,
    result: Result | null,
    error: { code: string; message: string; detail?: Result } | null,
  ): void {
    this.prep(
      "UPDATE requests SET state=?, result=?, error=?, finished_at=? WHERE request_id=? AND state IN ('queued','running')",
    ).run(
      state,
      result === null ? null : JSON.stringify(result),
      error === null ? null : JSON.stringify(error),
      now,
      requestId,
    );
    if (state !== "running" && state !== "queued") {
      this.closeRequestWindow(requestId);
      this.prep("DELETE FROM request_roots WHERE request_id=?").run(requestId);
    }
  }

  // ------------------------------------------------------------- idempotency

  private getOpRow(opId: string) {
    return this.prep("SELECT * FROM ops WHERE op_id=?").get(opId) as
      | { op_id: string; kind: string; seq: number; receipt: string; created_at: number }
      | undefined;
  }

  private writeOp<T>(
    opId: string,
    kind: string,
    seq: number,
    now: number,
    receipt: T,
  ): ReceiptEnvelope<T> {
    this.prep("INSERT INTO ops(op_id, kind, seq, receipt, created_at) VALUES(?, ?, ?, ?, ?)").run(
      opId,
      kind,
      seq,
      JSON.stringify(receipt),
      now,
    );
    return { seq, opId, kind: kind as ReceiptEnvelope<T>["kind"], replay: false, receipt };
  }

  private envelopeFromRow(row: { op_id: string; kind: string; seq: number; receipt: string }): ReceiptEnvelope<any> {
    return {
      seq: row.seq,
      opId: row.op_id,
      kind: row.kind as ReceiptEnvelope<any>["kind"],
      replay: true,
      receipt: parseJson(row.receipt),
    };
  }

  // ------------------------------------------------------------------ views

  private getRequestRow(requestId: string) {
    return this.prep("SELECT * FROM requests WHERE request_id=?").get(requestId) as Row | undefined;
  }

  private requestView(row: Row): RequestView {
    return {
      requestId: row.request_id as string,
      opId: row.op_id as string,
      key: row.key as string,
      state: row.state as RequestState,
      result: parseJson(row.result as string | null),
      error: parseJson(row.error as string | null),
      createdAt: row.created_at as number,
      finishedAt: (row.finished_at as number | null) ?? null,
      seq: row.seq as number,
    };
  }

  private diagEventView(row: Row): DiagEvent {
    return {
      id: row.id as number,
      seq: (row.seq as number | null) ?? null,
      kind: row.kind as DiagEvent["kind"],
      nodeKey: row.node_key as string,
      epoch: row.epoch as number,
      leaseId: (row.lease_id as number | null) ?? null,
      workerId: (row.worker_id as string | null) ?? null,
      attempt: (row.attempt as number | null) ?? null,
      reason: (row.reason as string | null) ?? null,
      detail: parseJson(row.detail as string | null),
      at: row.created_at as number,
    };
  }
}
