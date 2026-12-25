import type { ActivityContext, AnyActivity } from "./define.js";
import { ActivityError, CancelledError } from "./errors.js";
import type { ActivityTask, HeartbeatActivityTaskResponse, TaskLease } from "./gen/estafet/v1/worker.js";
import { decode, encode } from "./payload.js";
import { LeaseLostError, type Connection } from "./rpc.js";

/** How often a cancellation is noticed at least, even if the lease lasts for hours. */
const LONGEST_INTERVAL_MS = 10_000;

/** One attempt of an activity. Keeps the lease alive and tells the function when to stop. */
export class ActivityAttempt implements ActivityContext {
  readonly runId: string;
  readonly workflowId: string;
  readonly activityId: number;
  readonly attempt: number;
  readonly idempotencyKey: string;
  readonly lastHeartbeat: unknown;
  readonly signal: AbortSignal;

  readonly #connection: Connection;
  readonly #lease: TaskLease;
  readonly #controller = new AbortController();
  readonly #stopped: Promise<never>;
  #stop: (reason: Error) => void = () => undefined;

  readonly #intervalMs: number;
  #leaseEndsAt: number;
  #expiry: NodeJS.Timeout | undefined;
  /** The details of the newest heartbeat that is not sent yet. */
  #unsent: Buffer | undefined;
  #sending: Promise<void> | undefined;
  #pause: NodeJS.Timeout | undefined;
  #cancelRequested = false;
  #closed = false;

  constructor(task: ActivityTask, lease: TaskLease, connection: Connection) {
    this.runId = lease.runId;
    this.workflowId = task.workflowId;
    this.activityId = task.activityId;
    this.attempt = task.attempt;
    this.idempotencyKey = task.idempotencyKey;
    this.lastHeartbeat = decode(task.heartbeatDetails);
    this.signal = this.#controller.signal;
    this.#connection = connection;
    this.#lease = lease;
    // Three chances to get through before the lease ends.
    this.#intervalMs = Math.min(task.leaseMs / 3, LONGEST_INTERVAL_MS);
    this.#leaseEndsAt = Date.now() + task.leaseMs;
    this.#watchLease();
    this.#stopped = new Promise((_, reject) => (this.#stop = reject));
    this.#stopped.catch(() => undefined);
  }

  /** How long the server still accepts a result, by the clock of this process. */
  get leaseLeftMs(): number {
    return this.#leaseEndsAt - Date.now();
  }

  /** True if the server has said that the run is cancelled. */
  get cancelRequested(): boolean {
    return this.#cancelRequested;
  }

  /** Runs the function. Rejects early when interrupt() is called, even if the function ignores the signal. */
  async run(definition: AnyActivity, input: unknown): Promise<unknown> {
    const work = (async (): Promise<unknown> => definition.run(input, this) as Promise<unknown>)();
    return Promise.race([work, this.#stopped]);
  }

  /** Ends the attempt because the worker is shutting down. */
  interrupt(): void {
    const reason = new ActivityError("The worker was shut down before the activity finished", { type: "WorkerShutdown" });
    this.#controller.abort(reason);
    this.#stop(reason);
  }

  // An arrow function, so that activities can write ({ heartbeat }) in their parameter list.
  readonly heartbeat = (details?: unknown): void => {
    if (this.#closed) return;
    const encoded = encode(details, "The details of a heartbeat");
    // A heartbeat without details does not replace details that are still waiting.
    this.#unsent = encoded.length === 0 ? (this.#unsent ?? encoded) : encoded;
    if (!this.#sending && !this.#pause) this.#send();
  };

  /** Stops all timers. If details are still waiting, they are sent first, because the next attempt needs them. */
  async close(outcome: "completed" | "failed"): Promise<void> {
    this.#closed = true;
    clearTimeout(this.#pause);
    clearTimeout(this.#expiry);
    await this.#sending;
    if (outcome === "failed" && this.#unsent && this.#unsent.length > 0) await this.#deliver(this.#unsent, 1_000);
  }

  #send(): void {
    const details = this.#unsent ?? Buffer.alloc(0);
    this.#unsent = undefined;
    this.#sending = this.#deliver(details, this.leaseLeftMs).then(() => {
      this.#sending = undefined;
      if (this.#closed) return;
      this.#pause = setTimeout(() => {
        this.#pause = undefined;
        if (this.#unsent) this.#send();
      }, this.#intervalMs);
    });
  }

  async #deliver(details: Buffer, totalMs: number): Promise<void> {
    const sentAt = Date.now();
    const { tasks } = this.#connection;
    try {
      const { cancelRequested, leaseMs } = await this.#connection.callWithRetry<HeartbeatActivityTaskResponse>(
        (m, o, cb) => tasks.heartbeatActivityTask({ lease: this.#lease, details }, m, o, cb),
        { attemptMs: Math.max(1_000, this.#intervalMs), totalMs },
      );
      this.#leaseEndsAt = sentAt + leaseMs;
      if (!this.#closed) this.#watchLease();
      if (cancelRequested && !this.#cancelRequested) {
        this.#cancelRequested = true;
        this.#controller.abort(new CancelledError("The run was cancelled"));
      }
    } catch (error) {
      // If the server just cannot be reached, the timer of the lease decides.
      if (error instanceof LeaseLostError) this.#controller.abort(error);
    }
  }

  #watchLease(): void {
    clearTimeout(this.#expiry);
    // setTimeout cannot wait longer than 2^31 ms. Nobody needs a warning about a lease that lasts for weeks.
    const waitMs = Math.min(this.leaseLeftMs, 2 ** 31 - 1);
    this.#expiry = setTimeout(() => {
      if (this.leaseLeftMs > 0) this.#watchLease();
      else this.#controller.abort(new LeaseLostError("The activity ran out of time, its result will not be accepted"));
    }, waitMs);
    this.#expiry.unref();
  }
}
