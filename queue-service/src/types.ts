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
  kind: "submit" | "cancel" | "complete" | "declare" | "abandon" | "start";
  replay: boolean;
  receipt: T;
}

/** One recorded lease-lifecycle fact on a computation instance (epoch). */
export interface DiagEvent {
  /** Insertion order == the service's real commit order. */
  id: number;
  /** Commit seq of the enclosing op; null for sweep/cascade events. */
  seq: number | null;
  kind: "lease" | "start" | "lease_end";
  nodeKey: string;
  /** Computation instance; a same-key rebuild gets a fresh epoch. */
  epoch: number;
  leaseId: number | null;
  workerId: string | null;
  attempt: number | null;
  /** lease_end reason: completed|failed|abandoned|declared|expired|invalidated */
  reason: string | null;
  detail: Result;
  at: number;
}

export interface RequestDiagView {
  requestId: string;
  key: string;
  state: RequestState;
  /** Events that became effective while this request depended on the
   *  computation, in the order the service committed them. */
  events: DiagEvent[];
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
