import type { WorkflowContext } from "./context.js";
import { toMilliseconds, type Duration } from "./duration.js";
import type { ActivityOptions as WireActivityOptions } from "./gen/estafet/v1/history.js";
import type { Jsonified, MustBeJson } from "./payload.js";

export interface RetryOptions {
  /** Delay before the second attempt. Default: 1s. */
  initialInterval?: Duration;
  /** Factor between two delays. Default: 2. */
  backoff?: number;
  /** Longest delay. Default: 60s. */
  maxInterval?: Duration;
  /** How many attempts are made in total. Default: no limit. */
  maxAttempts?: number;
  /** Error types that are not retried, for example ["SeatTaken"]. */
  nonRetryable?: readonly string[];
}

export interface ActivityOptions {
  /**
   * Longest time one attempt may take. Default: 30s.
   *
   * This is also how long it takes until another worker repeats the activity when a worker dies. Use a heartbeat for
   * activities that need more than about a minute.
   */
  startToClose?: Duration;
  /** Longest time in the queue before an attempt starts. Default: no limit. */
  scheduleToStart?: Duration;
  /** Longest silence between two calls of ctx.heartbeat(). Default: no heartbeat expected. */
  heartbeat?: Duration;
  retry?: RetryOptions;
  /** Queue whose workers run the activity. Default: the queue of the run. */
  taskQueue?: string;
}

/** What an activity knows about its own execution. */
export interface ActivityContext {
  readonly runId: string;
  readonly workflowId: string;
  readonly activityId: number;
  /** 1 for the first attempt. */
  readonly attempt: number;
  /**
   * The same for every attempt of this activity. Pass it to outside systems: activities run at least once, and this key
   * is what keeps the effect from happening twice.
   */
  readonly idempotencyKey: string;
  /**
   * Aborted when the result is not wanted any more: the time is up, the lease was lost, the run was cancelled, or the
   * worker is shutting down. Pass it to fetch() and to everything else that can be stopped. An activity that ignores it
   * keeps its slot in the worker until it returns.
   *
   * Only activities that send heartbeats learn about a cancelled run.
   */
  readonly signal: AbortSignal;
  /** The details of the last heartbeat of an earlier attempt, for example how far it got. */
  readonly lastHeartbeat: unknown;
  /**
   * Tells the server that this attempt is still alive. Needed at least once per `heartbeat` timeout, and cheap enough to
   * call in a loop: the worker sends only as many as necessary.
   */
  heartbeat(details?: unknown): void;
}

export interface ActivityDefinition<I, O> {
  readonly kind: "activity";
  readonly name: string;
  readonly options: ActivityOptions;
  readonly run: (input: I, ctx: ActivityContext) => Promise<O>;
}

export interface WorkflowDefinition<I, O> {
  readonly kind: "workflow";
  readonly name: string;
  readonly run: (ctx: WorkflowContext, input: I) => Promise<O>;
}

export interface SignalDefinition<T> {
  readonly kind: "signal";
  readonly name: string;
  /** Only for the type checker. */
  readonly payload?: T;
}

// Used where the types do not matter, such as lists of definitions.
/* eslint-disable @typescript-eslint/no-explicit-any */
export type AnyActivity = ActivityDefinition<any, any>;
export type AnyWorkflow = WorkflowDefinition<any, any>;
/* eslint-enable @typescript-eslint/no-explicit-any */

type ActivityFunction<I, O> = (input: I, ctx: ActivityContext) => Promise<O>;

/** Defines an activity: a function that touches the outside world. It may fail, and it may run more than once. */
export function activity<I, O>(
  name: string,
  run: ActivityFunction<I, O> & MustBeJson<I> & MustBeJson<O>,
): ActivityDefinition<I, O>;
export function activity<I, O>(
  name: string,
  options: ActivityOptions,
  run: ActivityFunction<I, O> & MustBeJson<I> & MustBeJson<O>,
): ActivityDefinition<I, O>;
export function activity<I, O>(
  name: string,
  optionsOrRun: ActivityOptions | ActivityFunction<I, O>,
  maybeRun?: ActivityFunction<I, O>,
): ActivityDefinition<I, O> {
  const [options, run] = typeof optionsOrRun === "function" ? [{}, optionsOrRun] : [optionsOrRun, maybeRun];
  if (!run) throw new TypeError(`Activity "${name}" has no function`);
  toWireOptions(options); // report wrong options where the activity is defined
  return { kind: "activity", name, options, run };
}

/**
 * Defines a workflow: a function that decides the order of steps. It must be deterministic, because it is executed again
 * from the beginning whenever something happens. Use ctx for everything that depends on time, chance or other systems.
 */
export function workflow<I, O>(
  name: string,
  run: ((ctx: WorkflowContext, input: I) => Promise<O>) & MustBeJson<I> & MustBeJson<O>,
): WorkflowDefinition<I, O> {
  return { kind: "workflow", name, run };
}

/**
 * Defines a signal: a message from outside to a run. The type parameter is the type of the payload:
 *
 *     const paid = signal<{ paymentId: string; amount: number }>("paid");
 *
 * A signal without a type parameter carries no data. waitForSignal() then returns true.
 */
export function signal<T = true>(
  name: string,
  ..._: undefined extends T
    ? [error: "undefined means that no signal has arrived: use null for an empty payload"]
    : [T] extends [Jsonified<T>]
      ? []
      : [error: "the payload must be JSON: no Date, Map, Set, bigint or functions"]
): SignalDefinition<T> {
  return { kind: "signal", name };
}

/** The arguments after a definition: the input can be left out if the function does not take one. */
export type InputAndOptions<I, Options> = undefined extends I ? [input?: I, options?: Options] : [input: I, options?: Options];

export function toWireOptions(o: ActivityOptions): WireActivityOptions {
  const retry = o.retry ?? {};
  return {
    startToCloseTimeoutMs: toMilliseconds(o.startToClose ?? "30s"),
    scheduleToStartTimeoutMs: toMilliseconds(o.scheduleToStart ?? 0),
    heartbeatTimeoutMs: toMilliseconds(o.heartbeat ?? 0),
    retry: {
      initialIntervalMs: toMilliseconds(retry.initialInterval ?? 0),
      backoffCoefficient: retry.backoff ?? 0,
      maxIntervalMs: toMilliseconds(retry.maxInterval ?? 0),
      maxAttempts: retry.maxAttempts === undefined || retry.maxAttempts === Infinity ? 0 : retry.maxAttempts,
      nonRetryableTypes: [...(retry.nonRetryable ?? [])],
    },
  };
}
