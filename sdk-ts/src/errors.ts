/** Base class of all errors that the SDK creates. */
export class EstafetError extends Error {
  override name = "EstafetError";
}

/** Which limit an activity exceeded. */
export type TimeoutKind = "startToClose" | "scheduleToStart" | "heartbeat";

export interface ActivityErrorOptions {
  /** Class of the error, for example "SeatTaken". Retry policies and workflow code can match on it. */
  type?: string;
  /** Set to false when another attempt cannot help. Default: true. */
  retryable?: boolean;
  /** Extra data for the workflow. Must be JSON. */
  details?: unknown;
  cause?: unknown;
}

/**
 * The error of a failed activity, on both sides.
 *
 * Throw it in an activity to give the error a type or to stop retries. Any other error is retried, and its type is its
 * class name. The workflow receives an ActivityError once the activity has failed for good.
 */
export class ActivityError extends EstafetError {
  override name = "ActivityError";
  readonly type: string;
  readonly retryable: boolean;
  readonly details: unknown;
  /** Set in workflows: the name of the activity. */
  readonly activity: string | undefined;
  /** Set in workflows: how many attempts were made. */
  readonly attempts: number | undefined;
  /** Set in workflows when the last attempt timed out. The activity may still have had an effect. */
  readonly timeout: TimeoutKind | undefined;

  constructor(
    message: string,
    options: ActivityErrorOptions = {},
    outcome: { activity?: string; attempts?: number; timeout?: TimeoutKind | undefined } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.type = options.type ?? "ActivityError";
    this.retryable = options.retryable ?? true;
    this.details = options.details;
    this.activity = outcome.activity;
    this.attempts = outcome.attempts;
    this.timeout = outcome.timeout;
  }
}

/** Thrown at the next safe point after someone asked to cancel the run. */
export class CancelledError extends EstafetError {
  override name = "CancelledError";
}

/** Thrown by saga.compensate() when some of the compensations have failed for good. The others did run. */
export class CompensationError extends EstafetError {
  override name = "CompensationError";
  constructor(readonly errors: readonly unknown[]) {
    const messages = errors.map((e) => (e instanceof Error ? e.message : String(e)));
    super(`${errors.length === 1 ? "A compensation" : `${errors.length} compensations`} failed: ${messages.join("; ")}`);
  }
}

/** The workflow code does not match the history of the run. The workflow task fails; the run stays open. */
export class NondeterminismError extends EstafetError {
  override name = "NondeterminismError";
  constructor(
    /** The event where the code and the history part ways. */
    readonly eventId: number,
    /** What the history contains. */
    readonly expected: string,
    /** What the code does now. */
    readonly found: string,
  ) {
    super(
      `The workflow code does not match the history at event ${eventId}: the history has "${expected}", ` +
        `the code now does "${found}". Restore the old behaviour; the run continues on its own after that.`,
    );
  }
}

/** The workflow code used something that gives a different result on every replay. The workflow task fails. */
export class DeterminismError extends EstafetError {
  override name = "DeterminismError";
}

/** A value is larger than the limit of 1 MB, or it cannot be written as JSON. */
export class PayloadError extends EstafetError {
  override name = "PayloadError";
}

/** The run ended with an error. */
export class RunFailedError extends EstafetError {
  override name = "RunFailedError";
  constructor(
    readonly runId: string,
    /** Class of the original error. */
    readonly type: string,
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
  }
}

/** The run was cancelled. */
export class RunCancelledError extends EstafetError {
  override name = "RunCancelledError";
  constructor(readonly runId: string) {
    super(`Run ${runId} was cancelled`);
  }
}

/** The call needs an open run, but the run has already ended. */
export class RunClosedError extends EstafetError {
  override name = "RunClosedError";
}

/** There is no such run. */
export class RunNotFoundError extends EstafetError {
  override name = "RunNotFoundError";
}

/** The server could not be reached, or did not answer in time. */
export class UnavailableError extends EstafetError {
  override name = "UnavailableError";
}
