import type { ActivityDefinition, ActivityOptions, InputAndOptions, SignalDefinition } from "./define.js";
import type { Duration } from "./duration.js";

/** Remembers how to undo the steps that were taken. */
export interface Saga {
  /** Registers the opposite of a step. Call it right after the step has succeeded. */
  add(compensation: () => Promise<unknown>): void;
  /**
   * Runs the registered compensations from the last to the first. They also run if the run was cancelled. If one fails
   * for good, the others still run, and then a CompensationError reports what is left to clean up by hand.
   *
   * A second call only runs what was added after the first one.
   */
  compensate(): Promise<void>;
}

/**
 * Everything a workflow may use to interact with the world. All of it gives the same results on every replay.
 *
 * After someone has asked to cancel the run, activity(), sleep() and waitForSignal() reject with a CancelledError. An
 * activity that is already running is not interrupted: its result still arrives, so that the code can undo it.
 */
export interface WorkflowContext {
  readonly runId: string;
  readonly workflowId: string;

  /**
   * Runs an activity and returns its result. The options override those of the definition.
   *
   * Rejects with an ActivityError when the activity has failed for good.
   */
  activity<I, O>(definition: ActivityDefinition<I, O>, ...args: InputAndOptions<I, ActivityOptions>): Promise<O>;

  /**
   * Waits for several steps that run at the same time. If some fail, it still waits for the others and then throws the
   * first error, so that a compensation never competes with a step that is still running.
   */
  all<T extends readonly unknown[]>(steps: readonly [...T]): Promise<{ -readonly [K in keyof T]: Awaited<T[K]> }>;

  /** Waits. The timer is stored on the server, so it does not matter which processes are alive in the meantime. */
  sleep(duration: Duration): Promise<void>;

  /**
   * Waits for a message from outside. Signals are kept in the order in which they arrive, also while nobody is waiting,
   * and each one is delivered to one caller.
   *
   * With a timeout, the result is undefined if no signal arrived in time.
   */
  waitForSignal<T>(signal: SignalDefinition<T>): Promise<T>;
  waitForSignal<T>(signal: SignalDefinition<T>, options: { timeout: Duration }): Promise<T | undefined>;

  /** Takes a signal that has already arrived, without waiting. Also works in a cancelled run. */
  pollSignal<T>(signal: SignalDefinition<T>): T | undefined;

  /** Runs steps that must not be interrupted by a cancellation. The CancelledError comes with the first step after them. */
  shield<T>(steps: () => Promise<T>): Promise<T>;

  /** Starts a list of compensations. */
  saga(): Saga;

  /** The time in milliseconds, like Date.now(). It stands still while the workflow makes its decisions. */
  now(): number;
  /** A number in [0, 1), like Math.random(). */
  random(): number;
  /** A version 4 UUID. */
  uuid(): string;
}
