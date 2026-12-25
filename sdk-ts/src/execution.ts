import type { WorkflowContext } from "./context.js";
import {
  toWireOptions,
  type ActivityDefinition,
  type ActivityOptions,
  type AnyWorkflow,
  type InputAndOptions,
} from "./define.js";
import { EstafetError, NondeterminismError, type DeterminismError } from "./errors.js";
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
      return { commands: decisions.map((command) => ({ command })), abandonedActivities: execution.abandonedActivities() };
    }
    compare(round.recorded, decisions);
  }
  return { commands: [], abandonedActivities: [] };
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

type Outcome = Extract<Decision, { $case: "completeRun" | "failRun" | "confirmCancel" }>;

/** The state of one replay of one run. */
class Execution implements WorkflowContext, GuardedExecution {
  readonly runId: string;
  readonly workflowId: string;
  readonly #definition: AnyWorkflow;
  readonly #random: SeededRandom;
  readonly #activities = new Map<number, PendingActivity>();
  #decisions: Decision[] = [];
  #lastActivityId = 0;
  #now = 0;
  #outcome: Outcome | undefined;
  #violation: DeterminismError | undefined;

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

  reportViolation(error: DeterminismError): void {
    this.#violation ??= error;
  }

  // ---- WorkflowContext ----

  activity<I, O>(definition: ActivityDefinition<I, O>, ...args: InputAndOptions<I, ActivityOptions>): Promise<O> {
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
        shielded: currentScope().shielded,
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
    return this.#activities.size > 0;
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
        this.#outcome ??= { $case: "failRun", value: { failure: toFailure(error) } };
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

/** A promise that does not crash the process if it rejects before the workflow waits for it. */
function pending<T>(setup: (resolve: (value: T) => void, reject: (error: Error) => void) => void): Promise<T> {
  const promise = new Promise<T>(setup);
  promise.catch(() => undefined);
  return promise;
}
