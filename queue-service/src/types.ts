// Shared wire-protocol types and node/request state vocabulary.
// Everything persisted in SQLite is mirrored by these plain shapes.

export type NodeState = "runnable" | "leased" | "waiting" | "succeeded" | "failed";
export type RequestState = "queued" | "running" | "succeeded" | "failed" | "cancelled";

/** A value returned by a computation. JSON-compatible. */
export type Result = unknown;

export interface RequestView {
  requestId: string;
  opId: string;
  key: string;
  state: RequestState;
  result: Result | null;
  error: { code: string; message: string; detail?: Result } | null;
  createdAt: number;
  finishedAt: number | null;
  seq: number;
}

export interface LeaseView {
  leaseId: number;
  nodeKey: string;
  payload: Result;
  attempt: number;
  childResults: Record<string, Result>;
  /** Deadline (unix ms) after which another worker may steal the lease. */
  expiresAt: number;
  /**
   * Stable identity of the exact worker *process* holding the lease. The
   * WORKER_ID is a name that a replacement process may reuse; instanceId is
   * unique per process boot and is what shutdown-drain gating keys on.
   */
  instanceId?: string | null;
}

/** A persisted worker handoff/drain confirmation (one row per process instance). */
export interface DrainView {
  instanceId: string;
  workerId: string;
  /** Unix ms when the first confirmation was committed. */
  confirmedAt: number;
  /** Requested handoff grace in ms; the deadline is confirmedAt + graceMs. */
  graceMs: number;
  /** First-confirmed handoff deadline (unix ms); never extended by repeats/restarts. */
  deadlineAt: number;
  /** Monotonic seq of the original shutdown confirmation receipt. */
  confirmSeq: number;
}

export interface SubmitItemResult {
  key: string;
  requestId: string;
  state: RequestState;
  result: Result | null;
  error: RequestView["error"];
  /** Same key appeared more than once inside this batch. */
  duplicateInBatch: boolean;
}

export interface ReceiptEnvelope<T> {
  /** Monotonic server sequence; explains the real commit order. */
  seq: number;
  opId: string;
  kind: "submit" | "cancel" | "complete" | "declare" | "abandon" | "shutdown";
  replay: boolean;
  receipt: T;
}

export interface ApiError {
  error: { code: string; message: string };
}

export const ErrorCodes = {
  CAPACITY_FULL: "CAPACITY_FULL",
  ALREADY_CANCELLED: "ALREADY_CANCELLED",
  NOT_FOUND: "NOT_FOUND",
  UNKNOWN_OP: "UNKNOWN_OP",
  BAD_REQUEST: "BAD_REQUEST",
  LEASE_OBSOLETE: "LEASE_OBSOLETE",
  CYCLE: "CYCLE",
} as const;

export type ErrorCode = (typeof ErrorCodes)[keyof typeof ErrorCodes];
