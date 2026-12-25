import type { SignalArguments } from "../client.js";
import type { ActivityContext, AnyActivity, AnyWorkflow, SignalDefinition } from "../define.js";
import { toMilliseconds, type Duration } from "../duration.js";
import { ActivityError, CancelledError, EstafetError, RunCancelledError, RunClosedError, RunFailedError } from "../errors.js";
import { decide, type RunIdentity } from "../execution.js";
import type { Failure, HistoryEvent, RetryPolicy } from "../gen/estafet/v1/history.js";
import type { ScheduleActivity } from "../gen/estafet/v1/worker.js";
import { installGuards } from "../guards.js";
import type { Decision, EventAttributes } from "../history.js";
import { recordHistory, type RecordedHistory } from "../history-file.js";
import { decode, encode, toFailure } from "../payload.js";

export interface TestRunOptions<I> {
  input: I;
  /** The activities that the workflow uses. Replace one with fake() to control what it does. */
  activities: readonly AnyActivity[];
  /** What ctx.now() returns at the beginning. Default: 2026-01-01T00:00:00Z. */
  startTime?: Date;
  workflowId?: string;
  runId?: string;
}

interface OpenActivity {
  command: ScheduleActivity;
  scheduledEventId: number;
  attempt: number;
  availableAt: number;
  running: Promise<void> | undefined;
  cancel: AbortController;
  lastFailure: Failure | undefined;
  heartbeat: Buffer;
}

/**
 * A run in memory, with a clock that only moves when the test wants it to. There is no server, no database and no
 * waiting: a workflow that sleeps for 30 days is tested in milliseconds.
 *
 * After every step the workflow is replayed from the beginning, exactly as a real worker does it. So a workflow that is
 * not deterministic fails its tests.
 */
export class TestRun<O> {
  readonly runId: string;
  readonly workflowId: string;
  readonly #definition: AnyWorkflow;
  readonly #implementations: ReadonlyMap<string, AnyActivity>;
  readonly #events: HistoryEvent[] = [];
  readonly #activities = new Map<number, OpenActivity>();
  readonly #timers = new Map<number, { fireAt: number; startedEventId: number }>();
  readonly #signalIds = new Set<string>();
  #now: number;
  #status: "running" | "completed" | "failed" | "cancelled" = "running";
  #cancelRequested = false;
  #cancelReason = "";
  /** Running activities learn about a cancellation with their next heartbeat, so after the workflow. */
  #untoldActivities = false;
  /** Ends the wait for running activities, because something else has happened. */
  #wake: () => void = () => undefined;
  #decisionDue = true;
  #busy = false;
  #waitingFor: string[] = [];

  /** Use startTestRun(), which also checks the types. */
  constructor(definition: AnyWorkflow, options: TestRunOptions<unknown>) {
    installGuards();
    this.#definition = definition;
    this.#implementations = new Map(options.activities.map((a) => [a.name, a]));
    this.#now = (options.startTime ?? new Date("2026-01-01T00:00:00Z")).getTime();
    this.workflowId = options.workflowId ?? "test-workflow";
    this.runId = options.runId ?? "00000000-0000-7000-8000-000000000001";
    this.#append("runStarted", {
      workflowId: this.workflowId,
      workflowType: definition.name,
      taskQueue: "test",
      input: encode(options.input, "The input"),
    });
  }

  get status(): "running" | "completed" | "failed" | "cancelled" {
    return this.#status;
  }

  /** The current time of the test. */
  get now(): Date {
    return new Date(this.#now);
  }

  /** What the workflow is waiting for, in words. For messages and debugging. */
  get waitingFor(): readonly string[] {
    return this.#waitingFor;
  }

  get history(): RecordedHistory {
    return recordHistory(this.runId, this.#events);
  }

  /** Sends a signal, like RunHandle.signal(). It has an effect when the test lets the run continue. */
  signal<T>(definition: SignalDefinition<T>, ...args: SignalArguments<T>): void {
    const [payload = true, options = {}] = args;
    const signalId = options.signalId ?? `signal-${this.#events.length + 1}`;
    if (this.#signalIds.has(signalId)) return;
    this.#requireOpen();
    this.#signalIds.add(signalId);
    this.#append("signalReceived", {
      signalName: definition.name,
      signalId,
      payload: encode(payload, `The payload of signal "${definition.name}"`),
    });
    this.#decisionDue = true;
    this.#wake();
  }

  /** Asks the run to stop, like RunHandle.cancel(). */
  cancel(reason = ""): void {
    if (this.#cancelRequested) return;
    this.#requireOpen();
    this.#cancelRequested = true;
    this.#cancelReason = reason;
    this.#append("runCancelRequested", { reason });
    for (const [id, activity] of this.#activities) {
      if (!activity.command.shielded && !activity.running) this.#cancelActivity(id, activity, activity.lastFailure);
    }
    this.#untoldActivities = true;
    this.#decisionDue = true;
    this.#wake();
  }

  /** Lets everything happen that does not need time to pass. */
  async settle(): Promise<void> {
    await this.#exclusively(async () => this.#settle());
  }

  /** Moves the clock. Everything that is due on the way happens at its own time. */
  async advance(duration: Duration): Promise<void> {
    await this.#exclusively(async () => {
      const target = this.#now + toMilliseconds(duration);
      await this.#settle();
      for (let next = this.#nextDue(); next !== undefined && next <= target; next = this.#nextDue()) {
        this.#now = next;
        await this.#settle();
      }
      this.#now = target;
    });
  }

  /** Runs the workflow to its end and returns its result. Skips the time that it spends waiting. */
  async result(): Promise<O> {
    await this.#exclusively(async () => {
      for (;;) {
        await this.#settle();
        if (this.#status !== "running") return;
        const next = this.#nextDue();
        if (next === undefined) {
          throw new EstafetError(`The run cannot continue on its own. It is waiting for: ${this.#waitingFor.join(", ")}`);
        }
        this.#now = next;
      }
    });
    const last = this.#events.at(-1)?.attributes;
    switch (last?.$case) {
      case "runCompleted":
        return decode(last.value.result) as O;
      case "runFailed": {
        const { failure } = last.value;
        throw new RunFailedError(
          this.runId,
          failure?.type ?? "Error",
          failure?.message ?? "",
          failure ? decode(failure.details) : undefined,
        );
      }
      default:
        throw new RunCancelledError(this.runId);
    }
  }

  /** The clock belongs to one call at a time. signal() and cancel() do not need it. */
  async #exclusively(step: () => Promise<void>): Promise<void> {
    if (this.#busy) {
      throw new EstafetError("Another call of settle(), advance() or result() is still running. Wait for it first.");
    }
    this.#busy = true;
    try {
      await step();
    } finally {
      this.#busy = false;
    }
  }

  async #settle(): Promise<void> {
    while (this.#status === "running") {
      for (const [id, activity] of this.#activities) {
        if (!activity.running && activity.availableAt <= this.#now) activity.running = this.#attempt(id, activity);
      }
      if (this.#decisionDue) {
        await this.#decide();
        continue;
      }
      if (this.#untoldActivities) {
        this.#untoldActivities = false;
        for (const { command, cancel } of this.#activities.values()) {
          if (!command.shielded) cancel.abort(new CancelledError("The run was cancelled"));
        }
      }
      const running = [...this.#activities.values()].flatMap((a) => a.running ?? []);
      if (running.length > 0) {
        await Promise.race([...running, new Promise<void>((resolve) => (this.#wake = resolve))]);
        continue;
      }
      if (!this.#fireTimers()) return;
    }
  }

  // ---- What the server does ----

  #requireOpen(): void {
    if (this.#status !== "running") throw new RunClosedError(`The run has already ended (${this.#status})`);
  }

  #append<K extends EventAttributes["$case"]>(kind: K, value: Extract<EventAttributes, { $case: K }>["value"]): number {
    const eventId = this.#events.length + 1;
    this.#events.push({ eventId, eventTime: this.now, attributes: { $case: kind, value } as EventAttributes });
    return eventId;
  }

  #nextDue(): number | undefined {
    if (this.#status !== "running") return undefined;
    const times = [
      ...[...this.#timers.values()].map((t) => t.fireAt),
      ...[...this.#activities.values()].map((a) => a.availableAt),
    ];
    return times.length > 0 ? Math.max(this.#now, Math.min(...times)) : undefined;
  }

  #fireTimers(): boolean {
    const due = [...this.#timers].filter(([, t]) => t.fireAt <= this.#now).sort(([, a], [, b]) => a.fireAt - b.fireAt);
    for (const [timerId, { startedEventId }] of due) {
      this.#timers.delete(timerId);
      this.#append("timerFired", { timerId, startedEventId });
      this.#decisionDue = true;
    }
    return due.length > 0;
  }

  async #decide(): Promise<void> {
    this.#decisionDue = false;
    const lastSeenEventId = this.#events.length;
    const startedAt = this.now;
    const run: RunIdentity = { runId: this.runId, workflowId: this.workflowId };
    const history = this.#events.slice();
    const { commands, waitingFor } = await decide(this.#definition, run, history, startedAt.getTime());
    const decisions = commands.flatMap((c) => c.command ?? []);
    const last = decisions.at(-1)?.$case;
    const unseen = this.#events.length > lastSeenEventId;
    if (unseen) this.#decisionDue = true;
    // The rule of the server: a run does not close before its code has seen all events.
    if (unseen && (last === "completeRun" || last === "failRun" || last === "confirmCancel")) return;
    this.#waitingFor = waitingFor;
    this.#append("workflowTaskCompleted", { lastSeenEventId, startedAt, workerId: "test", attempt: 1 });
    for (const decision of decisions) this.#apply(decision);
  }

  #apply(decision: Decision): void {
    switch (decision.$case) {
      case "scheduleActivity": {
        const command = decision.value;
        const { activityId, activityType, input, options, shielded } = command;
        const taskQueue = command.taskQueue || "test";
        const scheduledEventId = this.#append("activityScheduled", {
          activityId,
          activityType,
          taskQueue,
          input,
          options,
          shielded,
        });
        const activity: OpenActivity = {
          command,
          scheduledEventId,
          attempt: 1,
          availableAt: this.#now,
          running: undefined,
          cancel: new AbortController(),
          lastFailure: undefined,
          heartbeat: Buffer.alloc(0),
        };
        this.#activities.set(activityId, activity);
        if (this.#cancelRequested && !shielded) this.#cancelActivity(activityId, activity, undefined);
        break;
      }
      case "startTimer": {
        const { timerId, durationMs } = decision.value;
        const fireAt = this.#now + durationMs;
        const startedEventId = this.#append("timerStarted", { timerId, durationMs, fireAt: new Date(fireAt) });
        this.#timers.set(timerId, { fireAt, startedEventId });
        break;
      }
      case "cancelTimer":
        this.#timers.delete(decision.value.timerId);
        this.#append("timerCancelled", decision.value);
        break;
      case "completeRun":
        this.#append("runCompleted", decision.value);
        this.#close("completed");
        break;
      case "failRun":
        this.#append("runFailed", decision.value);
        this.#close("failed");
        break;
      case "confirmCancel":
        this.#append("runCancelled", { reason: this.#cancelReason });
        this.#close("cancelled");
        break;
    }
  }

  #close(status: "completed" | "failed" | "cancelled"): void {
    this.#status = status;
    this.#activities.clear();
    this.#timers.clear();
  }

  #cancelActivity(activityId: number, activity: OpenActivity, lastFailure: Failure | undefined): void {
    this.#activities.delete(activityId);
    this.#append("activityCancelled", { activityId, scheduledEventId: activity.scheduledEventId, lastFailure });
    this.#decisionDue = true;
  }

  // ---- What a worker does ----

  async #attempt(activityId: number, activity: OpenActivity): Promise<void> {
    const { command, attempt, scheduledEventId } = activity;
    const context: ActivityContext = {
      runId: this.runId,
      workflowId: this.workflowId,
      activityId,
      attempt,
      idempotencyKey: `${this.runId}:${activityId}`,
      signal: activity.cancel.signal,
      lastHeartbeat: decode(activity.heartbeat),
      heartbeat: (details) => {
        const encoded = encode(details, "The details of a heartbeat");
        if (encoded.length > 0) activity.heartbeat = encoded;
      },
    };
    let result: Buffer;
    try {
      const implementation = this.#implementations.get(command.activityType);
      if (!implementation) {
        throw new ActivityError(`Activity "${command.activityType}" is not in the list of activities of this test`, {
          type: "NotRegistered",
          retryable: false,
        });
      }
      const value: unknown = await implementation.run(decode(command.input), context);
      result = encode(value, `The result of activity "${command.activityType}"`);
    } catch (error) {
      if (this.#activities.get(activityId) === activity) this.#fail(activityId, activity, toFailure(error));
      return;
    }
    if (this.#activities.get(activityId) !== activity) return; // the run has ended
    this.#activities.delete(activityId);
    this.#append("activityCompleted", { activityId, scheduledEventId, result, attempt, workerId: "test" });
    this.#decisionDue = true;
  }

  #fail(activityId: number, activity: OpenActivity, failure: Failure): void {
    if (activity.cancel.signal.aborted) {
      this.#cancelActivity(activityId, activity, failure);
      return;
    }
    const delay = retryDelay(activity.command.options?.retry, activity.attempt, failure);
    if (delay === undefined) {
      this.#activities.delete(activityId);
      const { scheduledEventId, attempt } = activity;
      this.#append("activityFailed", { activityId, scheduledEventId, failure, attempt, workerId: "test" });
      this.#decisionDue = true;
    } else {
      activity.running = undefined;
      activity.attempt++;
      activity.availableAt = this.#now + delay;
      activity.lastFailure = failure;
    }
  }
}

/** The retry policy of the server, without its random part. Returns undefined if there is no other attempt. */
function retryDelay(policy: RetryPolicy | undefined, attempt: number, failure: Failure): number | undefined {
  if (failure.nonRetryable || policy?.nonRetryableTypes.includes(failure.type)) return undefined;
  if (policy && policy.maxAttempts > 0 && attempt >= policy.maxAttempts) return undefined;
  const first = given(policy?.initialIntervalMs, 1_000);
  const longest = given(policy?.maxIntervalMs, Math.max(60_000, first));
  return Math.min(longest, first * given(policy?.backoffCoefficient, 2) ** (attempt - 1));
}

/** On the wire, 0 means "not set". */
function given(value: number | undefined, fallback: number): number {
  return value === undefined || value === 0 ? fallback : value;
}
