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
}

/**
 * Durable receipt of one lease operation. `lease` is null when the call found
 * nothing runnable; a replay of that same opId keeps returning null even if
 * runnable work appears later. When granted, the view (including the complete
 * child-results snapshot) is stored verbatim, so replays survive restarts and
 * active-graph cleanup without renewing the lease or bumping `attempt`.
 */
export interface LeaseReceipt {
  lease: LeaseView | null;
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
  kind: "submit" | "cancel" | "complete" | "declare" | "abandon" | "lease";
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
