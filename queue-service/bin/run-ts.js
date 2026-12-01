#!/usr/bin/env node
// Runs a TypeScript entry point on Node >= 22 with the experimental SQLite
// flag enabled. TypeScript type stripping is built into Node 22.
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import path from "node:path";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..");
const entry = process.argv[2];
if (!entry) {
  console.error("usage: node bin/run-ts.js <entry.ts> [...args]");
  process.exit(2);
}
const abs = path.isAbsolute(entry) ? entry : path.resolve(root, entry);
const args = ["--experimental-sqlite", "--no-warnings", abs, ...process.argv.slice(3)];
const child = spawn(process.execPath, args, { stdio: "inherit", cwd: root });
child.on("exit", (code, signal) => {
  if (signal) process.kill(process.pid, signal);
  else process.exit(code ?? 1);
});
