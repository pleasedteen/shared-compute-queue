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
  DrainView,
  LeaseView,
  NodeState,
  ReceiptEnvelope,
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
  instance_id: string | null;
  lease_expires_at: number | null;
  attempt: number;
  created_at: number;
  updated_at: number;
}

interface DrainRow {
  instance_id: string;
  worker_id: string;
  confirmed_at: number;
  grace_ms: number;
  deadline_at: number;
  confirm_seq: number;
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
        instance_id TEXT,
        lease_expires_at INTEGER,
        attempt INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_nodes_state ON nodes(state, lease_expires_at);
      CREATE INDEX IF NOT EXISTS idx_nodes_instance ON nodes(instance_id) WHERE state='leased';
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
      -- One durable handoff confirmation per worker *process* instance. A process
      -- that reuses WORKER_ID (a same-name replacement) gets a fresh instance_id
      -- and therefore its own row; repeating SIGTERM confirmations or restarting
      -- the service never moves deadline_at off the first confirmation. The row
      -- count is independent of how many leases that process held.
      CREATE TABLE IF NOT EXISTS worker_drains (
        instance_id TEXT PRIMARY KEY,
        worker_id TEXT NOT NULL,
        confirmed_at INTEGER NOT NULL,
        grace_ms INTEGER NOT NULL,
        deadline_at INTEGER NOT NULL,
        confirm_seq INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_drains_deadline ON worker_drains(deadline_at);
    `);
    // Upgrade databases created before instance identity existed.
    const nodeCols = this.db.prepare("PRAGMA table_info(nodes)").all() as { name: string }[];
    if (!nodeCols.some((c) => c.name === "instance_id")) {
      this.db.exec("ALTER TABLE nodes ADD COLUMN instance_id TEXT");
    }
    const meta = this.db.prepare("SELECT value FROM meta WHERE key='schema_version'").get() as
      | { value: string }
      | undefined;
    if (!meta) {
      this.db.prepare("INSERT INTO meta(key, value) VALUES('schema_version', '1')").run();
      this.db.prepare("INSERT INTO meta(key, value) VALUES('seq', '0')").run();
      this.db.prepare("INSERT INTO meta(key, value) VALUES('lease_seq', '0')").run();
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
          this.changeRetain(key, +1);
          node = this.getNode(key)!;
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
          // The request stops retaining its root; cascade may deactivate
          // computations that nobody else needs.
          this.prep("DELETE FROM request_roots WHERE request_id=?").run(requestId);
          this.changeRetain(req.key, -1);
        }
        return this.writeOp(opId, "cancel", seq, now, { requestId, state });
      }),
    );
  }

  /**
   * Reclaim leases whose TTL has elapsed, plus leases of draining process
   * instances whose first-confirmed handoff grace deadline has passed. The
   * effective takeover time for a drained process is therefore
   * min(lease_expires_at, drain.deadline_at). This never acquires work itself;
   * it only makes nodes runnable again so another worker can take over. Touches
   * leased rows in the active graph only.
   */
  async expireLeases(now: number): Promise<number> {
    return this.locked(() =>
      this.tx(() => {
        const expired = this.reclaimExpiredLeases(now);
        const drained = this.reclaimDrainedLeases(now);
        return expired + drained;
      }),
    );
  }

  /** Reclaim leases whose own TTL deadline has passed. Returns row count. */
  private reclaimExpiredLeases(now: number): number {
    return this.prep(
      "UPDATE nodes SET state='runnable', lease_id=NULL, worker_id=NULL, instance_id=NULL, " +
        "lease_expires_at=NULL, updated_at=? " +
        "WHERE state='leased' AND lease_expires_at <= ?",
    ).run(now, now).changes;
  }

  /**
   * Reclaim leases owned by a process instance whose drain grace deadline has
   * arrived. The drain row stays on disk (it is the durable first-confirmation
   * record and is what keeps the old token rejected), but the leased rows are
   * released for takeover. Returns row count.
   */
  private reclaimDrainedLeases(now: number): number {
    return this.prep(
      "UPDATE nodes SET state='runnable', lease_id=NULL, worker_id=NULL, instance_id=NULL, " +
        "lease_expires_at=NULL, updated_at=? " +
        "WHERE state='leased' AND instance_id IN " +
        "(SELECT instance_id FROM worker_drains WHERE deadline_at <= ?)",
    ).run(now, now).changes;
  }

  private getDrain(instanceId: string): DrainRow | undefined {
    return this.prep("SELECT * FROM worker_drains WHERE instance_id=?").get(instanceId) as
      | DrainRow
      | undefined;
  }

  private drainView(row: DrainRow): DrainView {
    return {
      instanceId: row.instance_id,
      workerId: row.worker_id,
      confirmedAt: row.confirmed_at,
      graceMs: row.grace_ms,
      deadlineAt: row.deadline_at,
      confirmSeq: row.confirm_seq,
    };
  }

  /**
   * Record a worker process's confirmed shutdown/handoff.
   *
   * Idempotency has two layers: the client opId replays the original receipt
   * like every other mutation, and a repeated confirmation for the same
   * instance (even with a fresh opId, e.g. a second SIGTERM) keeps the FIRST
   * deadline. The method inserts at most one worker_drains row per instance
   * and at most one ops row per confirmation op — never one per lease. The
   * row is durable, so a service restart resumes the same deadline.
   */
  async confirmShutdown(
    opId: string,
    workerId: string,
    instanceId: string,
    graceMs: number,
    now: number,
  ): Promise<ReceiptEnvelope<DrainView>> {
    return this.locked(() =>
      this.tx(() => {
        const existing = this.getOpRow(opId);
        if (existing) return this.envelopeFromRow(existing);

        const prior = this.getDrain(instanceId);
        if (prior) {
          // Repeated shutdown signal / retried confirmation after the first
          // commit: the first-confirmed deadline is authoritative. Replay the
          // original confirmation receipt when its op row is still available,
          // otherwise reconstruct the drain view. Nothing new is written, so
          // the durable record count stays bounded by process instances.
          const orig = this.prep(
            "SELECT op_id FROM ops WHERE kind='shutdown' AND seq=? ORDER BY rowid LIMIT 1",
          ).get(prior.confirm_seq) as { op_id: string } | undefined;
          if (orig) {
            const opRow = this.getOpRow(orig.op_id);
            if (opRow) return this.envelopeFromRow(opRow);
          }
          return {
            seq: prior.confirm_seq,
            opId,
            kind: "shutdown" as const,
            replay: true,
            receipt: this.drainView(prior),
          };
        }

        const seq = this.nextSeq();
        const deadlineAt = now + graceMs;
        this.prep(
          "INSERT INTO worker_drains(instance_id, worker_id, confirmed_at, grace_ms, deadline_at, confirm_seq) " +
            "VALUES(?, ?, ?, ?, ?, ?)",
        ).run(instanceId, workerId, now, graceMs, deadlineAt, seq);
        return this.writeOp(opId, "shutdown", seq, now, {
          instanceId,
          workerId,
          confirmedAt: now,
          graceMs,
          deadlineAt,
          confirmSeq: seq,
        } satisfies DrainView);
      }),
    );
  }

  /**
   * Lease the next runnable computation. Expired leases and leases of
   * deadline-elapsed draining instances are reclaimed first. A process
   * instance that has confirmed shutdown is never granted another lease: the
   * gate keys on instanceId, so a same-named replacement (new instanceId, same
   * WORKER_ID) is unaffected. Returns null when nothing is runnable or the
   * requesting instance is draining.
   */
  async lease(
    workerId: string,
    ttlMs: number,
    now: number,
    instanceId?: string,
  ): Promise<{ seq: number; lease: LeaseView } | null> {
    return this.locked(() =>
      this.tx(() => {
        // Opportunistic expiry: bounded by leased rows only, independent of
        // historical request/op volume.
        this.reclaimExpiredLeases(now);
        this.reclaimDrainedLeases(now);

        // Confirmed-draining process: no NEW leases for this exact process.
        // The row exists from the first confirmation and keeps this instance
        // gated for its whole remaining life (the worker is exiting).
        if (instanceId && this.getDrain(instanceId)) return null;

        const pick = this.prep(
          "SELECT node_key FROM nodes WHERE state='runnable' ORDER BY created_at, node_key LIMIT 1",
        ).get() as { node_key: string } | undefined;
        if (!pick) return null;

        const seq = this.nextSeq();
        const leaseId = this.nextLeaseId();
        const expiresAt = now + ttlMs;
        this.prep(
          "UPDATE nodes SET state='leased', lease_id=?, worker_id=?, instance_id=?, lease_expires_at=?, attempt=attempt+1, updated_at=? " +
            "WHERE node_key=? AND state='runnable'",
        ).run(leaseId, workerId, instanceId ?? null, expiresAt, now, pick.node_key);
        this.prep(
          "UPDATE requests SET state='running' WHERE state='queued' AND request_id IN " +
            "(SELECT request_id FROM request_roots WHERE node_key=?)",
        ).run(pick.node_key);

        const node = this.getNode(pick.node_key)!;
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
            instanceId: node.instance_id,
          },
        };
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
          if (inserted.changes > 0) this.changeRetain(child, +1);
        }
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
        instanceId: n.instance_id,
        leaseExpiresAt: n.lease_expires_at,
      }));
      const edges = (this.prep("SELECT * FROM edges ORDER BY parent_key, child_key").all() as {
        parent_key: string;
        child_key: string;
      }[]).map((e) => ({ parent: e.parent_key, child: e.child_key }));
      return { nodes, edges };
    });
  }

  /** Durable worker drain/handoff confirmations (test/observability helper). */
  async debugDrains(): Promise<{ drains: DrainView[] }> {
    return this.locked(() => ({
      drains: (this.prep("SELECT * FROM worker_drains ORDER BY confirmed_at, instance_id").all() as DrainRow[]).map(
        (r) => this.drainView(r),
      ),
    }));
  }

  async counts() {
    return this.locked(() => {
      const requests = this.prep("SELECT COUNT(*) AS n FROM requests").get() as { n: number };
      const activeRequests = this.prep(
        `SELECT COUNT(*) AS n FROM requests WHERE state IN (${ACTIVE_REQUEST_STATES_SQL})`,
      ).get(...ACTIVE_REQUEST_STATES) as { n: number };
      const nodes = this.prep("SELECT COUNT(*) AS n FROM nodes").get() as { n: number };
      const ops = this.prep("SELECT COUNT(*) AS n FROM ops").get() as { n: number };
      return {
        requests: requests.n,
        activeRequests: activeRequests.n,
        activeNodes: nodes.n,
        ops: ops.n,
      };
    });
  }

  // ------------------------------------------------------- graph primitives

  private getNode(key: string): NodeRow | undefined {
    return this.prep("SELECT * FROM nodes WHERE node_key=?").get(key) as NodeRow | undefined;
  }

  private insertNode(key: string, payload: Result, now: number): void {
    this.prep(
      `INSERT INTO nodes(node_key, state, retain, payload, result, error, lease_id, worker_id,
         lease_expires_at, attempt, created_at, updated_at)
       VALUES(?, 'runnable', 0, ?, NULL, NULL, NULL, NULL, NULL, 0, ?, ?)`,
    ).run(key, payload === null ? null : JSON.stringify(payload), now, now);
  }

  /**
   * Adjust a node's retainer count. A drop to zero deactivates the node and
   * releases everything it was connected to, iteratively, inside one tx.
   * Only active-graph rows are ever touched.
   */
  private changeRetain(key: string, delta: number): void {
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
    // Handoff grace is an independent upper bound on token validity: whichever
    // of the original lease TTL and the first-confirmed drain deadline comes
    // first retires the old token. The reclaim UPDATE normally flips the node
    // first; this check closes the gap between deadline and the next sweep.
    if (node.instance_id) {
      const drain = this.getDrain(node.instance_id);
      if (drain && drain.deadline_at <= now) {
        throw new StoreError(
          ErrorCodes.LEASE_OBSOLETE,
          `lease ${leaseId} on ${nodeKey} belongs to draining instance ${node.instance_id}; handoff deadline ${drain.deadline_at} passed`,
        );
      }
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
    for (const rootKey of finalizedRoots) this.changeRetain(rootKey, -1);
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
    for (const r of roots) this.changeRetain(key, -1);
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
}
