import { randomBytes } from "node:crypto";
import { hostname } from "node:os";

import { ActivityAttempt } from "./attempt.js";
import { fetchHistory } from "./client.js";
import type { AnyActivity, AnyWorkflow } from "./define.js";
import { ActivityError, EstafetError, UnavailableError } from "./errors.js";
import { decide } from "./execution.js";
import type {
  ActivityTask,
  PollActivityTaskResponse,
  PollWorkflowTaskResponse,
  TaskLease,
  WorkflowTask,
} from "./gen/estafet/v1/worker.js";
import { installGuards } from "./guards.js";
import { toMilliseconds, type Duration } from "./duration.js";
import { decode, encode, messageOf, toFailure } from "./payload.js";
import { backoff, Connection, LeaseLostError, sleep, type ConnectionOptions } from "./rpc.js";
import { inTraceOfRun } from "./tracing.js";

export interface Logger {
  info(message: string, fields?: Record<string, unknown>): void;
  warn(message: string, fields?: Record<string, unknown>): void;
  error(message: string, fields?: Record<string, unknown>): void;
}

/** Points in the life of a task. Tests use them to kill the worker at a certain moment. */
export type WorkerStep =
  | "workflowTask:leased"
  | "workflowTask:decided"
  | "workflowTask:reported"
  | "activity:leased"
  | "activity:executed"
  | "activity:reported";

export interface WorkerOptions extends ConnectionOptions {
  taskQueue: string;
  workflows?: readonly AnyWorkflow[];
  activities?: readonly AnyActivity[];
  /** Shown in the dashboard and in the history. Must be unique per process. Default: host name, process id, random part. */
  workerId?: string;
  /** Default: 20. */
  maxConcurrentActivities?: number;
  /** Default: 20. */
  maxConcurrentWorkflowTasks?: number;
  /**
   * How long running tasks may take to finish after shutdown(). What is still running then is given back: another worker
   * repeats it without waiting for the lease to end. For an activity this counts as a failed attempt. Default: 10s.
   */
  shutdownGrace?: Duration;
  /** Stop on SIGTERM and SIGINT. Default: true. */
  handleSignals?: boolean;
  /** Default: JSON lines on stderr. */
  logger?: Logger;
  /** @internal */
  onStep?: (step: WorkerStep, taskName: string) => void | Promise<void>;
}

const POLL_TIMEOUT_MS = 30_000;
const MAX_POLLERS = 4;
/** How long the worker tries to report the outcome of a workflow task, and to give tasks back when it stops. */
const REPORT_DECISIONS_MS = 10_000;
const GIVE_BACK_MS = 3_000;

/** Runs workflows and activities of one task queue. */
export class Worker {
  readonly workerId: string;
  readonly #options: WorkerOptions;
  readonly #connection: Connection;
  readonly #log: Logger;
  readonly #workflows: ReadonlyMap<string, AnyWorkflow>;
  readonly #activities: ReadonlyMap<string, AnyActivity>;
  /** Aborted by shutdown(): no new tasks. */
  readonly #stopping = new AbortController();
  /** Aborted when the grace period is over: give back what is still running. */
  readonly #givingUp = new AbortController();
  readonly #running = new Set<Promise<void>>();

  constructor(options: WorkerOptions) {
    installGuards();
    this.#options = options;
    this.workerId = options.workerId ?? `${hostname()}-${process.pid}-${randomBytes(3).toString("hex")}`;
    this.#log = options.logger ?? jsonLogger({ workerId: this.workerId });
    this.#workflows = byName(options.workflows ?? []);
    this.#activities = byName(options.activities ?? []);
    this.#connection = new Connection(options);
  }

  /**
   * Works until shutdown() is called or the process receives SIGTERM or SIGINT.
   *
   * An activity that ignores its signal can keep Node.js alive after that. End a worker process with
   * `await worker.run(); process.exit(0);`.
   */
  async run(): Promise<void> {
    const onSignal = (): void => this.shutdown();
    if (this.#options.handleSignals ?? true) {
      process.once("SIGTERM", onSignal);
      process.once("SIGINT", onSignal);
    }
    this.#log.info("worker started", {
      taskQueue: this.#options.taskQueue,
      workflows: [...this.#workflows.keys()],
      activities: [...this.#activities.keys()],
    });
    const loops: Promise<void>[] = [];
    if (this.#workflows.size > 0) {
      loops.push(
        ...this.#pollers(this.#options.maxConcurrentWorkflowTasks ?? 20, this.#pollWorkflowTask, this.#handleWorkflowTask),
      );
    }
    if (this.#activities.size > 0) {
      loops.push(...this.#pollers(this.#options.maxConcurrentActivities ?? 20, this.#pollActivityTask, this.#handleActivityTask));
    }
    await Promise.all(loops);
    await this.#runningTasksEnd(toMilliseconds(this.#options.shutdownGrace ?? "10s"));
    if (this.#running.size > 0) {
      this.#log.warn("the grace period is over, unfinished tasks are given back", { tasks: this.#running.size });
      this.#givingUp.abort();
      await this.#runningTasksEnd(GIVE_BACK_MS);
    }
    this.#connection.close();
    process.off("SIGTERM", onSignal);
    process.off("SIGINT", onSignal);
    this.#log.info("worker stopped");
  }

  /** Takes no new tasks and lets run() return once the running ones are finished. */
  shutdown(): void {
    this.#stopping.abort();
  }

  #isStopping(): boolean {
    return this.#stopping.signal.aborted;
  }

  async #runningTasksEnd(timeoutMs: number): Promise<void> {
    const ended = new AbortController();
    await Promise.race([Promise.all(this.#running), sleep(timeoutMs, ended.signal)]);
    ended.abort(); // a timer that is still running would keep the process alive
  }

  /** A few loops that poll as long as there is a free slot for another task. */
  #pollers<T>(slots: number, poll: () => Promise<T | undefined>, handle: (task: T) => Promise<void>): Promise<void>[] {
    const free = new Semaphore(slots);
    const loop = async (): Promise<void> => {
      let failures = 0;
      while (await free.acquire(this.#stopping.signal)) {
        let task: T | undefined;
        try {
          task = await poll();
          failures = 0;
        } catch (error) {
          if (!this.#isStopping()) {
            if (!(error instanceof UnavailableError)) this.#log.error("poll failed", { error: messageOf(error) });
            await sleep(backoff(++failures), this.#stopping.signal);
          }
        }
        if (task === undefined) {
          free.release();
          continue;
        }
        const work = handle(task)
          .catch((error: unknown) => this.#log.error("task failed unexpectedly", { error: messageOf(error) }))
          .finally(() => {
            this.#running.delete(work);
            free.release();
          });
        this.#running.add(work);
      }
    };
    return Array.from({ length: Math.min(slots, MAX_POLLERS) }, loop);
  }

  // ---- Workflow tasks ----

  readonly #pollWorkflowTask = async (): Promise<WorkflowTask | undefined> => {
    const request = { taskQueue: this.#options.taskQueue, workerId: this.workerId };
    const response = await this.#connection.call<PollWorkflowTaskResponse>(
      (m, o, cb) => this.#connection.tasks.pollWorkflowTask(request, m, o, cb),
      POLL_TIMEOUT_MS,
      this.#stopping.signal,
    );
    return response.task;
  };

  readonly #handleWorkflowTask = (task: WorkflowTask): Promise<void> => {
    const lease = requireLease(task.lease);
    const attributes = {
      "estafet.run_id": lease.runId,
      "estafet.workflow_id": task.workflowId,
      "estafet.last_event_id": task.lastEventId,
    };
    return inTraceOfRun(`workflow ${task.workflowType}`, task.traceContext, attributes, (fail) =>
      this.#decideAndReport(task, lease, fail),
    );
  };

  async #decideAndReport(task: WorkflowTask, lease: TaskLease, fail: (error: unknown) => void): Promise<void> {
    const fields = { workflow: task.workflowType, workflowId: task.workflowId, runId: lease.runId };
    const { tasks } = this.#connection;
    const { signal } = this.#givingUp;
    await this.#step("workflowTask:leased", task.workflowType);
    try {
      const definition = this.#workflows.get(task.workflowType);
      if (!definition) {
        throw new EstafetError(`Workflow "${task.workflowType}" is not registered in worker ${this.workerId}`);
      }
      const rest = await fetchHistory(
        this.#connection,
        { runId: lease.runId, workflowId: "" },
        task.history.at(-1)?.eventId ?? 0,
        task.lastEventId,
        { totalMs: REPORT_DECISIONS_MS, signal },
      );
      const history = [...task.history, ...rest];
      const run = { runId: lease.runId, workflowId: task.workflowId };
      const { commands, abandonedActivities } = await decide(definition, run, history, task.startedAt?.getTime() ?? 0);
      if (abandonedActivities.length > 0) {
        this.#log.warn("the workflow ended without waiting for these activities, they will not run", {
          ...fields,
          abandonedActivities,
        });
      }
      await this.#step("workflowTask:decided", task.workflowType);
      const reported = await this.#report(fields, REPORT_DECISIONS_MS, (totalMs) =>
        this.#connection.callWithRetry(
          (m, o, cb) => tasks.completeWorkflowTask({ lease, lastSeenEventId: task.lastEventId, commands }, m, o, cb),
          { totalMs, signal },
        ),
      );
      if (reported) {
        await this.#step("workflowTask:reported", task.workflowType);
        return;
      }
      if (!signal.aborted) return;
    } catch (error) {
      if (!signal.aborted) {
        fail(error);
        this.#log.error("workflow task failed, the run stays open and the task will be retried", {
          ...fields,
          attempt: task.attempt,
          error: messageOf(error),
        });
        await this.#report(fields, REPORT_DECISIONS_MS, (totalMs) =>
          this.#connection.callWithRetry(
            (m, o, cb) => tasks.failWorkflowTask({ lease, failure: toFailure(error), released: false }, m, o, cb),
            { totalMs, signal },
          ),
        );
        return;
      }
    }
    // The worker is stopping and did not get this done. Another one can start at once.
    await this.#report(fields, GIVE_BACK_MS, (totalMs) =>
      this.#connection.callWithRetry(
        (m, o, cb) => tasks.failWorkflowTask({ lease, failure: undefined, released: true }, m, o, cb),
        {
          totalMs,
        },
      ),
    );
  }

  // ---- Activities ----

  readonly #pollActivityTask = async (): Promise<ActivityTask | undefined> => {
    const request = { taskQueue: this.#options.taskQueue, workerId: this.workerId };
    const response = await this.#connection.call<PollActivityTaskResponse>(
      (m, o, cb) => this.#connection.tasks.pollActivityTask(request, m, o, cb),
      POLL_TIMEOUT_MS,
      this.#stopping.signal,
    );
    return response.task;
  };

  readonly #handleActivityTask = (task: ActivityTask): Promise<void> => {
    const lease = requireLease(task.lease);
    const attributes = {
      "estafet.run_id": lease.runId,
      "estafet.workflow_id": task.workflowId,
      "estafet.activity_id": task.activityId,
      "estafet.attempt": task.attempt,
    };
    return inTraceOfRun(`activity ${task.activityType}`, task.traceContext, attributes, (fail) =>
      this.#executeAndReport(task, lease, fail),
    );
  };

  async #executeAndReport(task: ActivityTask, lease: TaskLease, fail: (error: unknown) => void): Promise<void> {
    const attempt = new ActivityAttempt(task, lease, this.#connection);
    const fields = { activity: task.activityType, activityId: task.activityId, attempt: task.attempt, runId: lease.runId };
    const { tasks } = this.#connection;
    await this.#step("activity:leased", task.activityType);
    const giveUp = (): void => attempt.interrupt();
    this.#givingUp.signal.addEventListener("abort", giveUp, { once: true });
    let outcome: { result: Buffer } | { error: unknown };
    try {
      outcome = { result: await this.#execute(task, attempt) };
    } catch (error) {
      fail(error);
      outcome = { error };
    }
    this.#givingUp.signal.removeEventListener("abort", giveUp);
    await attempt.close("result" in outcome ? "completed" : "failed");
    await this.#step("activity:executed", task.activityType);
    const reported = await this.#report(fields, attempt.leaseLeftMs, async (totalMs) => {
      if ("result" in outcome) {
        const { result } = outcome;
        await this.#connection.callWithRetry((m, o, cb) => tasks.completeActivityTask({ lease, result }, m, o, cb), { totalMs });
        return;
      }
      const failure = toFailure(outcome.error);
      const { willRetry } = await this.#connection.callWithRetry<{ willRetry: boolean }>(
        (m, o, cb) => tasks.failActivityTask({ lease, failure, cancelled: attempt.cancelRequested }, m, o, cb),
        { totalMs },
      );
      this.#log.warn("activity failed", { ...fields, type: failure.type, error: failure.message, willRetry });
    });
    if (reported) await this.#step("activity:reported", task.activityType);
  }

  async #execute(task: ActivityTask, attempt: ActivityAttempt): Promise<Buffer> {
    const definition = this.#activities.get(task.activityType);
    if (!definition) {
      // Retryable: during a deployment another worker may already know it.
      throw new ActivityError(`Activity "${task.activityType}" is not registered in worker ${this.workerId}`, {
        type: "NotRegistered",
      });
    }
    const result = await attempt.run(definition, decode(task.input));
    return encode(result, `The result of activity "${task.activityType}"`);
  }

  // ---- Shared ----

  /**
   * Sends the outcome of a task while the lease is valid. Giving up is safe: the server will hand the task to another
   * worker. Returns false if the outcome was not accepted.
   */
  async #report(fields: Record<string, unknown>, leaseMs: number, send: (totalMs: number) => Promise<unknown>): Promise<boolean> {
    try {
      await send(Math.max(1_000, leaseMs));
      return true;
    } catch (error) {
      if (error instanceof LeaseLostError) {
        this.#log.warn("the lease was lost, the result is dropped", fields);
      } else {
        this.#log.warn("the outcome could not be reported, the task will be repeated", { ...fields, error: messageOf(error) });
      }
      return false;
    }
  }

  async #step(step: WorkerStep, taskName: string): Promise<void> {
    await this.#options.onStep?.(step, taskName);
  }
}

function requireLease(lease: TaskLease | undefined): TaskLease {
  if (!lease) throw new EstafetError("The server sent a task without a lease");
  return lease;
}

function byName<T extends { name: string }>(definitions: readonly T[]): Map<string, T> {
  const map = new Map<string, T>();
  for (const d of definitions) {
    if (map.has(d.name)) throw new TypeError(`"${d.name}" is defined twice`);
    map.set(d.name, d);
  }
  return map;
}

export function jsonLogger(base: Record<string, unknown>): Logger {
  const write = (level: string) => (message: string, fields?: Record<string, unknown>) => {
    process.stderr.write(JSON.stringify({ time: new Date().toISOString(), level, msg: message, ...base, ...fields }) + "\n");
  };
  return { info: write("info"), warn: write("warn"), error: write("error") };
}

/** Limits how many tasks run at the same time. */
export class Semaphore {
  readonly #waiting = new Set<() => void>();
  constructor(private free: number) {}

  /** Waits for a free slot. Returns false if the signal is aborted first. */
  async acquire(signal: AbortSignal): Promise<boolean> {
    if (signal.aborted) return false;
    if (this.free > 0) {
      this.free--;
      return true;
    }
    return new Promise((resolve) => {
      const onAbort = (): void => {
        this.#waiting.delete(onFree);
        resolve(false);
      };
      const onFree = (): void => {
        signal.removeEventListener("abort", onAbort);
        resolve(true);
      };
      this.#waiting.add(onFree);
      signal.addEventListener("abort", onAbort, { once: true });
    });
  }

  release(): void {
    const [next] = this.#waiting;
    if (next) {
      this.#waiting.delete(next);
      next();
    } else {
      this.free++;
    }
  }
}
