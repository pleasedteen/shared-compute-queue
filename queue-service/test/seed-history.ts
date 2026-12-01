// Seeds a database with finished historical requests without touching the
// active dependency graph. Used by the history/performance test to prove that
// lease and cancel work stays independent of historical volume.
//
// Usage: node bin/run-ts.js test/seed-history.ts <db-path> <count>

import { Store } from "../src/store.ts";
import { mkdirSync } from "node:fs";
import path from "node:path";

const dbPath = process.argv[2];
const count = Number(process.argv[3] || 1000);
if (!dbPath) {
  console.error("usage: seed-history.ts <db-path> [count]");
  process.exit(2);
}
mkdirSync(path.dirname(path.resolve(dbPath)), { recursive: true });

const store = new Store({ dbPath, maxActiveRequests: 100_000 });
const now = Date.now();
const stmts = {
  req: store.db.prepare(
    "INSERT INTO requests(request_id, op_id, key, state, result, error, created_at, finished_at, seq) VALUES(?, ?, ?, ?, ?, NULL, ?, ?, ?)",
  ),
  op: store.db.prepare("INSERT INTO ops(op_id, kind, seq, receipt, created_at) VALUES(?, 'submit', ?, ?, ?)"),
};

store.db.exec("BEGIN IMMEDIATE");
try {
  for (let i = 0; i < count; i++) {
    const seq = 1_000_000 + i;
    const state = i % 3 === 0 ? "succeeded" : i % 3 === 1 ? "failed" : "cancelled";
    const reqId = `seed_req_${i}`;
    const opId = `seed_op_${i}`;
    stmts.req.run(reqId, opId, `seed-key-${i}`, state, JSON.stringify({ n: i }), now - count + i, now - count + i + 1, seq);
    stmts.op.run(opId, seq, JSON.stringify({ seeded: true, i }), now - count + i);
  }
  store.db.exec("COMMIT");
} catch (err) {
  store.db.exec("ROLLBACK");
  throw err;
}
const counts = await store.counts();
console.log(JSON.stringify({ event: "seeded", count, ...counts }));
store.close();
