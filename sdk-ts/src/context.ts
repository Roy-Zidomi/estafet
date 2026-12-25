import type { ActivityDefinition, ActivityOptions, InputAndOptions } from "./define.js";

/**
 * Everything a workflow may use to interact with the world. All of it gives the same results on every replay.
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

  /** The time in milliseconds, like Date.now(). It stands still while the workflow makes its decisions. */
  now(): number;
  /** A number in [0, 1), like Math.random(). */
  random(): number;
  /** A version 4 UUID. */
  uuid(): string;
}
