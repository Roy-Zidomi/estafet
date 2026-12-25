import type { AnyWorkflow } from "../../src/define.js";
import { decide, type DecisionResult } from "../../src/execution.js";
import { TimeoutKind, type Failure, type HistoryEvent } from "../../src/gen/estafet/v1/history.js";
import type { Decision, EventAttributes } from "../../src/history.js";
import { encode } from "../../src/payload.js";

type Value<K extends EventAttributes["$case"]> = Extract<EventAttributes, { $case: K }>["value"];

const T0 = Date.UTC(2026, 0, 1);

/** Writes histories by hand, one event after the other. */
export class HistoryBuilder {
  readonly events: HistoryEvent[] = [];

  constructor(input?: unknown) {
    this.add("runStarted", { workflowId: "wf", workflowType: "test", taskQueue: "q", input: encode(input, "input") });
  }

  add<K extends EventAttributes["$case"]>(kind: K, value: Partial<Value<K>>): this {
    const eventId = this.events.length + 1;
    this.events.push({
      eventId,
      eventTime: new Date(T0 + eventId * 1000),
      attributes: { $case: kind, value } as unknown as EventAttributes,
    });
    return this;
  }

  /** The end of a round. By default the worker had seen everything up to now. */
  round(lastSeenEventId = this.events.length): this {
    const startedAt = new Date(T0 + (this.events.length + 1) * 1000);
    return this.add("workflowTaskCompleted", { lastSeenEventId, startedAt, workerId: "w", attempt: 1 });
  }

  scheduled(activityId: number, activityType: string): this {
    return this.add("activityScheduled", { activityId, activityType });
  }

  completed(activityId: number, result?: unknown): this {
    return this.add("activityCompleted", { activityId, result: encode(result, "result"), attempt: 1 });
  }

  failed(activityId: number, failure: Partial<Failure>): this {
    return this.add("activityFailed", {
      activityId,
      attempt: 1,
      failure: {
        type: "Error",
        message: "",
        stack: "",
        nonRetryable: false,
        details: Buffer.alloc(0),
        timeout: TimeoutKind.UNSPECIFIED,
        ...failure,
      },
    });
  }

  replay(definition: AnyWorkflow, now = T0 + (this.events.length + 1) * 1000): Promise<DecisionResult> {
    return decide(definition, { runId: "11111111-2222-7333-8444-555555555555", workflowId: "wf" }, this.events, now);
  }
}

/** The kinds of the new decisions, for short assertions. */
export function kinds(result: DecisionResult): string[] {
  return result.commands.map((c) => c.command?.$case ?? "none");
}

type ValueOf<K extends Decision["$case"]> = Extract<Decision, { $case: K }>["value"];

export function onlyCommand<K extends Decision["$case"]>(result: DecisionResult, kind: K): ValueOf<K> {
  const [first, ...rest] = result.commands;
  const decision = first?.command;
  if (decision?.$case !== kind || rest.length > 0) {
    throw new Error(`expected one ${kind}, got ${JSON.stringify(kinds(result))}`);
  }
  return decision.value as unknown as ValueOf<K>;
}
