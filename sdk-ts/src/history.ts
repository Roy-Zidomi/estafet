import { EstafetError } from "./errors.js";
import type { HistoryEvent } from "./gen/estafet/v1/history.js";
import type { Command } from "./gen/estafet/v1/worker.js";

export type EventAttributes = NonNullable<HistoryEvent["attributes"]>;
export type Decision = NonNullable<Command["command"]>;

/**
 * One round of decisions: the worker received some events, let the workflow code run until it had to wait, and collected
 * what the code asked for.
 */
export interface Round {
  /** The value of ctx.now() during this round. */
  startedAt: number;
  /** The events that the code learned about in this round. */
  inputs: HistoryEvent[];
  /** What was decided. Undefined for the round that is being decided now. */
  recorded: { boundaryId: number; decisions: HistoryEvent[] } | undefined;
}

const INPUTS: ReadonlySet<EventAttributes["$case"]> = new Set([
  "runStarted",
  "activityCompleted",
  "activityFailed",
  "activityCancelled",
  "timerFired",
  "signalReceived",
  "runCancelRequested",
] as const);

/** Failure type of a run that the server closed because its history was full. It is not a decision of the code. */
const HISTORY_LIMIT = "HistoryLimitExceeded";

/**
 * Splits a history into the rounds in which it was created. The boundary events tell which events the worker had seen
 * when it decided; an event that arrived while the worker was busy belongs to the next round.
 */
export function splitRounds(history: readonly HistoryEvent[], startedAt: number): Round[] {
  const rounds: Round[] = [];
  let unseen: HistoryEvent[] = [];
  let closed = false;
  for (const [index, event] of history.entries()) {
    if (event.eventId !== index + 1 || !event.attributes) {
      throw new EstafetError(`The history is damaged: expected event ${index + 1}, found ${event.eventId}`);
    }
    const attributes = event.attributes;
    if (attributes.$case === "workflowTaskCompleted") {
      const { lastSeenEventId, startedAt: roundStart } = attributes.value;
      rounds.push({
        startedAt: roundStart?.getTime() ?? 0,
        inputs: unseen.filter((e) => e.eventId <= lastSeenEventId),
        recorded: { boundaryId: event.eventId, decisions: [] },
      });
      unseen = unseen.filter((e) => e.eventId > lastSeenEventId);
    } else if (INPUTS.has(attributes.$case)) {
      unseen.push(event);
    } else {
      closed ||= attributes.$case === "runCompleted" || attributes.$case === "runFailed" || attributes.$case === "runCancelled";
      if (attributes.$case === "runFailed" && attributes.value.failure?.type === HISTORY_LIMIT) continue;
      rounds.at(-1)?.recorded?.decisions.push(event);
    }
  }
  if (!closed) rounds.push({ startedAt, inputs: unseen, recorded: undefined });
  return rounds;
}

/** Describes a decision of the code. Replay compares this text with describeEvent. */
export function describeDecision(d: Decision): string {
  switch (d.$case) {
    case "scheduleActivity":
      return `run activity ${d.value.activityId} (${d.value.activityType})`;
    case "startTimer":
      return `start timer ${d.value.timerId}`;
    case "cancelTimer":
      return `cancel timer ${d.value.timerId}`;
    case "completeRun":
      return "complete the run";
    case "failRun":
      return "fail the run";
    case "confirmCancel":
      return "end the run as cancelled";
  }
}

/** Describes a recorded decision in the same words as describeDecision. */
export function describeEvent(event: HistoryEvent): string {
  const a = event.attributes;
  switch (a?.$case) {
    case "activityScheduled":
      return `run activity ${a.value.activityId} (${a.value.activityType})`;
    case "timerStarted":
      return `start timer ${a.value.timerId}`;
    case "timerCancelled":
      return `cancel timer ${a.value.timerId}`;
    case "runCompleted":
      return "complete the run";
    case "runFailed":
      return "fail the run";
    case "runCancelled":
      return "end the run as cancelled";
    default:
      return a?.$case ?? "unknown event";
  }
}
