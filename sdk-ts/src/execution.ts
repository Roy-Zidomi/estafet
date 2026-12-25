import type { Saga, WorkflowContext } from "./context.js";
import {
  toWireOptions,
  type ActivityDefinition,
  type ActivityOptions,
  type AnyWorkflow,
  type InputAndOptions,
  type SignalDefinition,
} from "./define.js";
import { toMilliseconds, type Duration } from "./duration.js";
import { CancelledError, CompensationError, EstafetError, NondeterminismError } from "./errors.js";
import type { HistoryEvent } from "./gen/estafet/v1/history.js";
import type { Command } from "./gen/estafet/v1/worker.js";
import { workflowScope, type GuardedExecution, type WorkflowScope } from "./guards.js";
import { describeDecision, describeEvent, splitRounds, type Decision, type Round } from "./history.js";
import { decode, encode, toActivityError, toFailure } from "./payload.js";
import { SeededRandom } from "./random.js";

export interface RunIdentity {
  runId: string;
  workflowId: string;
}

export interface DecisionResult {
  /** The new decisions. Empty if the run is waiting, or if the history ends with a closed run. */
  commands: Command[];
  /** Activities that the code started but did not wait for. They are dropped when the run closes. */
  abandonedActivities: string[];
  /** What the code is waiting for now, in words. */
  waitingFor: string[];
}

/**
 * Replays the history and returns what the workflow code wants to do next.
 *
 * Throws a NondeterminismError if the code no longer matches the history, and a DeterminismError if it used something
 * that is not deterministic. In both cases the workflow task has failed, not the run.
 */
export async function decide(
  definition: AnyWorkflow,
  run: RunIdentity,
  history: readonly HistoryEvent[],
  startedAt: number,
): Promise<DecisionResult> {
  const execution = new Execution(definition, run);
  for (const round of splitRounds(history, startedAt)) {
    const decisions = await execution.play(round);
    if (!round.recorded) {
      return {
        commands: decisions.map((command) => ({ command })),
        abandonedActivities: execution.abandonedActivities(),
        waitingFor: execution.waitingFor(),
      };
    }
    compare(round.recorded, decisions);
  }
  return { commands: [], abandonedActivities: [], waitingFor: [] };
}

function compare(recorded: NonNullable<Round["recorded"]>, decisions: readonly Decision[]): void {
  const length = Math.max(recorded.decisions.length, decisions.length);
  let eventId = recorded.boundaryId;
  for (let i = 0; i < length; i++) {
    const event = recorded.decisions[i];
    const decision = decisions[i];
    eventId = event?.eventId ?? eventId + 1;
    const expected = event ? describeEvent(event) : "wait";
    const found = decision ? describeDecision(decision) : "wait";
    if (expected !== found) throw new NondeterminismError(eventId, expected, found);
  }
}

interface PendingActivity {
  name: string;
  resolve(value: unknown): void;
  reject(error: Error): void;
}

/** A call of sleep() or waitForSignal() that has not ended yet. */
interface Waiter {
  /** Undefined for sleep(). */
  signalName: string | undefined;
  /** Undefined if it waits without a limit. */
  timerId: number | undefined;
  shielded: boolean;
  resolve(value: unknown): void;
  reject(error: Error): void;
}

/** More than a run can do with its 10,000 events. Only a loop that ignores the cancellation gets here. */
const MAX_INTERRUPTIONS = 10_000;

type Outcome = Extract<Decision, { $case: "completeRun" | "failRun" | "confirmCancel" }>;

/** The state of one replay of one run. */
class Execution implements WorkflowContext, GuardedExecution {
  readonly runId: string;
  readonly workflowId: string;
  readonly #definition: AnyWorkflow;
  readonly #random: SeededRandom;
  readonly #activities = new Map<number, PendingActivity>();
  /** In the order of the calls: the first one gets the next signal. */
  readonly #waiters = new Set<Waiter>();
  /** Signals that nobody has asked for yet, by name. */
  readonly #signals = new Map<string, unknown[]>();
  #decisions: Decision[] = [];
  #lastActivityId = 0;
  #lastTimerId = 0;
  #cancelRequested = false;
  #interruptions = 0;
  #now = 0;
  #outcome: Outcome | undefined;
  #violation: EstafetError | undefined;

  constructor(definition: AnyWorkflow, run: RunIdentity) {
    this.#definition = definition;
    this.runId = run.runId;
    this.workflowId = run.workflowId;
    this.#random = new SeededRandom(run.runId);
  }

  /** Delivers the events of one round, lets the code run until it waits, and returns its decisions. */
  async play(round: Round): Promise<Decision[]> {
    this.#now = round.startedAt;
    // Applying an event only settles promises. The code continues after all events of the round are applied, so it sees
    // everything that the worker had received.
    for (const event of round.inputs) this.#apply(event);
    await quiescence();
    if (this.#violation) throw this.#violation;
    const decisions = this.#decisions;
    this.#decisions = [];
    if (this.#outcome) return [...decisions, this.#outcome];
    if (!this.#isWaiting()) {
      throw new EstafetError(
        `Workflow "${this.#definition.name}" is waiting for something that Estafet does not control. ` +
          "Only wait for ctx functions in a workflow, and call other asynchronous functions from an activity.",
      );
    }
    return decisions;
  }

  abandonedActivities(): string[] {
    return this.#outcome ? [...this.#activities.values()].map((a) => a.name) : [];
  }

  waitingFor(): string[] {
    if (this.#outcome) return [];
    return [
      ...[...this.#activities.values()].map((a) => `activity ${a.name}`),
      ...[...this.#waiters].map((w) => (w.signalName === undefined ? "a timer" : `signal ${w.signalName}`)),
    ];
  }

  reportViolation(error: EstafetError): void {
    this.#violation ??= error;
  }

  // ---- WorkflowContext ----

  activity<I, O>(definition: ActivityDefinition<I, O>, ...args: InputAndOptions<I, ActivityOptions>): Promise<O> {
    const scope = currentScope();
    if (this.#isInterrupted(scope)) return this.#interrupt();
    const [input, overrides] = args;
    const options = { ...definition.options, ...overrides, retry: { ...definition.options.retry, ...overrides?.retry } };
    const wireOptions = toWireOptions(options);
    const payload = encode(input, `The input of activity "${definition.name}"`);
    const activityId = ++this.#lastActivityId;
    this.#decide({
      $case: "scheduleActivity",
      value: {
        activityId,
        activityType: definition.name,
        taskQueue: options.taskQueue ?? "",
        input: payload,
        options: wireOptions,
        shielded: scope.shielded,
      },
    });
    return pending<O>((resolve, reject) => {
      this.#activities.set(activityId, { name: definition.name, resolve, reject });
    });
  }

  async all<T extends readonly unknown[]>(steps: readonly [...T]): Promise<{ -readonly [K in keyof T]: Awaited<T[K]> }> {
    const results = await Promise.allSettled(steps);
    const failed = results.find((r): r is PromiseRejectedResult => r.status === "rejected");
    if (failed) throw failed.reason;
    return results.map((r) => (r as PromiseFulfilledResult<unknown>).value) as { -readonly [K in keyof T]: Awaited<T[K]> };
  }

  sleep(duration: Duration): Promise<void> {
    return this.#wait<undefined>(undefined, toMilliseconds(duration));
  }

  waitForSignal<T>(signal: SignalDefinition<T>, options?: { timeout: Duration }): Promise<T> {
    const timeoutMs = options && toMilliseconds(options.timeout);
    // The overloads in WorkflowContext say that the result can be undefined if there is a timeout.
    return this.#wait<T>(signal.name, timeoutMs);
  }

  pollSignal<T>(signal: SignalDefinition<T>): T | undefined {
    currentScope();
    return this.#signals.get(signal.name)?.shift() as T | undefined;
  }

  shield<T>(steps: () => Promise<T>): Promise<T> {
    return workflowScope.run({ ...currentScope(), shielded: true }, async () => steps());
  }

  saga(): Saga {
    const compensations: (() => Promise<unknown>)[] = [];
    return {
      add: (compensation) => void compensations.push(compensation),
      compensate: () =>
        this.shield(async () => {
          const errors: unknown[] = [];
          for (let undo = compensations.pop(); undo; undo = compensations.pop()) {
            try {
              await undo();
            } catch (error) {
              errors.push(error);
            }
          }
          if (errors.length > 0) throw new CompensationError(errors);
        }),
    };
  }

  now(): number {
    return this.#now;
  }

  random(): number {
    return this.#random.next();
  }

  uuid(): string {
    return this.#random.uuid();
  }

  // ---- Replay ----

  #isWaiting(): boolean {
    return this.#activities.size > 0 || this.#waiters.size > 0;
  }

  #isInterrupted(scope: WorkflowScope): boolean {
    return this.#cancelRequested && !scope.shielded;
  }

  /** The answer to a call that would start something new in a cancelled run. */
  #interrupt(): Promise<never> {
    if (++this.#interruptions > MAX_INTERRUPTIONS) {
      // A loop that catches the error and calls again never waits for anything, so it would block the worker for good.
      this.reportViolation(
        new EstafetError(
          `Workflow "${this.#definition.name}" was cancelled, but it goes on in a loop. Let the CancelledError leave the loop.`,
        ),
      );
      return new Promise(() => undefined);
    }
    return pending((_, reject) => reject(new CancelledError(CANCELLED)));
  }

  /** Waits for a signal, for a timer, or for whichever comes first in the history. */
  #wait<T>(signalName: string | undefined, timeoutMs: number | undefined): Promise<T> {
    const scope = currentScope();
    if (this.#isInterrupted(scope)) return this.#interrupt();
    const arrived = signalName === undefined ? undefined : this.#signals.get(signalName);
    if (arrived && arrived.length > 0) return Promise.resolve(arrived.shift() as T);
    let timerId: number | undefined;
    if (timeoutMs !== undefined) {
      timerId = ++this.#lastTimerId;
      this.#decide({ $case: "startTimer", value: { timerId, durationMs: timeoutMs } });
    }
    return pending<T>((resolve, reject) => {
      this.#waiters.add({ signalName, timerId, shielded: scope.shielded, resolve, reject });
    });
  }

  /** Ends a wait before its timer has fired. */
  #release(waiter: Waiter): void {
    this.#waiters.delete(waiter);
    if (waiter.timerId !== undefined) this.#decide({ $case: "cancelTimer", value: { timerId: waiter.timerId } });
  }

  /** Adds a decision. Code that keeps running after the workflow function has returned has no say any more. */
  #decide(decision: Decision): void {
    if (!this.#outcome) this.#decisions.push(decision);
  }

  #apply(event: HistoryEvent): void {
    const a = event.attributes;
    switch (a?.$case) {
      case "runStarted":
        this.#start(decode(a.value.input));
        break;
      case "activityCompleted":
        this.#settle(a.value.activityId)?.resolve(decode(a.value.result));
        break;
      case "activityFailed": {
        const activity = this.#settle(a.value.activityId);
        activity?.reject(toActivityError(a.value.failure, activity.name, a.value.attempt));
        break;
      }
      case "activityCancelled": {
        const activity = this.#settle(a.value.activityId);
        if (!activity) break;
        const { lastFailure } = a.value;
        // The failure of the last attempt matters: after a timeout, for example, the activity may have had an effect.
        const cause = lastFailure && { cause: toActivityError(lastFailure, activity.name, undefined) };
        activity.reject(new CancelledError(`Activity "${activity.name}" was cancelled together with its run`, cause));
        break;
      }
      case "timerFired": {
        // If the wait has already ended, its signal has a lower event number: the signal has won.
        const waiter = [...this.#waiters].find((w) => w.timerId === a.value.timerId);
        if (waiter) {
          this.#waiters.delete(waiter);
          waiter.resolve(undefined);
        }
        break;
      }
      case "signalReceived": {
        const { signalName, payload } = a.value;
        // Other clients may send signals without a payload. undefined is reserved for "no signal".
        const value = payload.length === 0 ? true : decode(payload);
        const waiter = [...this.#waiters].find((w) => w.signalName === signalName);
        if (waiter) {
          this.#release(waiter);
          waiter.resolve(value);
        } else {
          const queue = this.#signals.get(signalName);
          if (queue) queue.push(value);
          else this.#signals.set(signalName, [value]);
        }
        break;
      }
      case "runCancelRequested":
        this.#cancelRequested = true;
        for (const waiter of [...this.#waiters].filter((w) => !w.shielded)) {
          this.#release(waiter);
          waiter.reject(new CancelledError(CANCELLED));
        }
        break;
    }
  }

  #settle(activityId: number): PendingActivity | undefined {
    const activity = this.#activities.get(activityId);
    this.#activities.delete(activityId);
    return activity;
  }

  #start(input: unknown): void {
    const scope: WorkflowScope = { execution: this, shielded: false };
    // One step later, so that the other events of the first round are applied before the code runs.
    void Promise.resolve()
      .then(() => workflowScope.run(scope, () => this.#definition.run(this, input)))
      .then((result) => {
        this.#outcome ??= {
          $case: "completeRun",
          value: { result: encode(result, `The result of workflow "${this.#definition.name}"`) },
        };
      })
      .catch((error: unknown) => {
        // Only the cancellation itself ends the run as cancelled. If a compensation fails, that must be visible.
        this.#outcome ??=
          this.#cancelRequested && error instanceof CancelledError
            ? { $case: "confirmCancel", value: {} }
            : { $case: "failRun", value: { failure: toFailure(error) } };
      });
  }
}

/** Resolves when all promise reactions that are possible without new input have run. */
function quiescence(): Promise<void> {
  // Node.js empties the microtask queue before it runs the next immediate, no matter how long the chain of awaits is.
  return new Promise((resolve) => setImmediate(resolve));
}

function currentScope(): WorkflowScope {
  const scope = workflowScope.getStore();
  if (!scope) throw new EstafetError("ctx can only be used by the workflow it was given to, while that workflow is running");
  return scope;
}

const CANCELLED = "The run was asked to stop";

/** A promise that does not crash the process if it rejects before the workflow waits for it. */
function pending<T>(setup: (resolve: (value: T) => void, reject: (error: Error) => void) => void): Promise<T> {
  const promise = new Promise<T>(setup);
  promise.catch(() => undefined);
  return promise;
}
