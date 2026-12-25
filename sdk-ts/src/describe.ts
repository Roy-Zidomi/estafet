import { EstafetError, type TimeoutKind } from "./errors.js";
import {
  PendingState,
  RunStatus as WireStatus,
  type DescribeRunResponse,
  type RunInfo as WireRunInfo,
} from "./gen/estafet/v1/client.js";
import type { Failure } from "./gen/estafet/v1/history.js";
import { decode, timeoutFromWire } from "./payload.js";

export type RunStatus = "running" | "completed" | "failed" | "cancelled";

export interface RunInfo {
  runId: string;
  workflowId: string;
  workflowType: string;
  taskQueue: string;
  status: RunStatus;
  /** Somebody asked to cancel the run. It may still be running its compensations. */
  cancelRequested: boolean;
  historyLength: number;
  createdAt: Date;
  closedAt: Date | undefined;
}

/** What went wrong, as plain data. */
export interface FailureInfo {
  type: string;
  message: string;
  stack: string;
  details: unknown;
  retryable: boolean;
  /** Set if the server noticed the failure because a limit was exceeded. */
  timeout: TimeoutKind | undefined;
}

/** Work that is waiting for a worker or running in one. */
export interface PendingWork {
  /** "queued" includes the pause before the next attempt. */
  state: "queued" | "running";
  attempt: number;
  /** Why the previous attempt failed. */
  lastFailure: FailureInfo | undefined;
  /** When the next attempt may start. Only while queued. */
  availableAt: Date | undefined;
  /** Only while running. */
  workerId: string | undefined;
}

export interface PendingActivity extends PendingWork {
  activityId: number;
  name: string;
  /** Undefined if there is no limit. */
  maxAttempts: number | undefined;
  scheduledAt: Date | undefined;
  leaseExpiresAt: Date | undefined;
  lastHeartbeat: unknown;
}

export interface PendingTimer {
  timerId: number;
  fireAt: Date;
}

/** A run and everything it is waiting for. */
export interface RunDescription extends RunInfo {
  input: unknown;
  /** Set if the run has completed. */
  result: unknown;
  /** Set if the run has failed. */
  failure: FailureInfo | undefined;
  pendingActivities: PendingActivity[];
  pendingTimers: PendingTimer[];
  /** Set while the workflow code has something to decide. Its lastFailure tells why the code could not decide. */
  pendingDecision: PendingWork | undefined;
}

export const STATUS_TO_WIRE = {
  running: WireStatus.RUNNING,
  completed: WireStatus.COMPLETED,
  failed: WireStatus.FAILED,
  cancelled: WireStatus.CANCELLED,
} as const;

function statusFromWire(status: WireStatus): RunStatus {
  for (const [name, value] of Object.entries(STATUS_TO_WIRE)) {
    if (value === status) return name as RunStatus;
  }
  throw new EstafetError(`Unknown run status ${status}`);
}

export function runInfo(run: WireRunInfo): RunInfo {
  return {
    runId: run.runId,
    workflowId: run.workflowId,
    workflowType: run.workflowType,
    taskQueue: run.taskQueue,
    status: statusFromWire(run.status),
    cancelRequested: run.cancelRequested,
    historyLength: run.historyLength,
    createdAt: run.createdAt ?? new Date(0),
    closedAt: run.closedAt,
  };
}

function failureInfo(failure: Failure | undefined): FailureInfo | undefined {
  if (!failure) return undefined;
  const { type, message, stack, details, nonRetryable, timeout } = failure;
  return { type, message, stack, details: decode(details), retryable: !nonRetryable, timeout: timeoutFromWire(timeout) };
}

function pendingWork(w: {
  state: PendingState;
  attempt: number;
  lastFailure: Failure | undefined;
  availableAt: Date | undefined;
  workerId: string;
}): PendingWork {
  return {
    state: w.state === PendingState.LEASED ? "running" : "queued",
    attempt: w.attempt,
    lastFailure: failureInfo(w.lastFailure),
    availableAt: w.availableAt,
    workerId: w.workerId || undefined,
  };
}

export function runDescription(response: DescribeRunResponse): RunDescription {
  if (!response.run) throw new EstafetError("The server returned no run");
  return {
    ...runInfo(response.run),
    input: decode(response.input),
    result: decode(response.result),
    failure: failureInfo(response.failure),
    pendingActivities: response.pendingActivities.map((a) => ({
      ...pendingWork(a),
      activityId: a.activityId,
      name: a.activityType,
      maxAttempts: a.maxAttempts || undefined,
      scheduledAt: a.scheduledAt,
      leaseExpiresAt: a.leaseExpiresAt,
      lastHeartbeat: decode(a.heartbeatDetails),
    })),
    pendingTimers: response.pendingTimers.map((t) => ({ timerId: t.timerId, fireAt: t.fireAt ?? new Date(0) })),
    pendingDecision: response.pendingWorkflowTask && pendingWork(response.pendingWorkflowTask),
  };
}
