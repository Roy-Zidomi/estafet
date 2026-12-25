import type { HistoryEvent } from "./gen/estafet/v1/history.js";
import type { EventAttributes } from "./history.js";
import { decode, encode } from "./payload.js";

/** The history of a run as plain JSON: readable, and good for a file in a test directory. */
export interface RecordedHistory {
  /** ctx.random() and ctx.uuid() depend on it. */
  runId: string;
  workflowId: string;
  events: RecordedEvent[];
}

export interface RecordedEvent {
  eventId: number;
  /** ISO 8601. */
  eventTime: string;
  type: EventAttributes["$case"];
  attributes: Record<string, unknown>;
}

/** The attribute that holds a payload. In a RecordedHistory it is the value itself; it is left out if there is none. */
const PAYLOADS: Partial<Record<EventAttributes["$case"], string>> = {
  runStarted: "input",
  activityScheduled: "input",
  activityCompleted: "result",
  signalReceived: "payload",
  runCompleted: "result",
};
const TIMES = new Set(["startedAt", "fireAt"]);

export function recordHistory(runId: string, events: readonly HistoryEvent[]): RecordedHistory {
  const first = events[0]?.attributes;
  return {
    runId,
    workflowId: first?.$case === "runStarted" ? first.value.workflowId : "",
    events: events.map(recordEvent),
  };
}

export function recordEvent(event: HistoryEvent): RecordedEvent {
  if (!event.attributes) throw new TypeError(`Event ${event.eventId} has no attributes`);
  return {
    eventId: event.eventId,
    eventTime: (event.eventTime ?? new Date(0)).toISOString(),
    type: event.attributes.$case,
    attributes: toPlain(event.attributes.value) as Record<string, unknown>,
  };
}

function toPlain(value: unknown): unknown {
  if (value instanceof Uint8Array) return decode(value);
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value) || typeof value !== "object" || value === null) return value;
  return Object.fromEntries(
    Object.entries(value)
      .map(([key, v]) => [key, toPlain(v)])
      .filter(([, v]) => v !== undefined),
  );
}

export function restoreHistory(recorded: RecordedHistory): HistoryEvent[] {
  return recorded.events.map(({ eventId, eventTime, type, attributes }) => {
    const value = Object.fromEntries(
      Object.entries(attributes).map(([key, v]) => [key, TIMES.has(key) ? new Date(v as string) : v]),
    );
    const payload = PAYLOADS[type];
    if (payload) value[payload] = encode(value[payload], payload);
    for (const key of ["failure", "lastFailure"]) {
      const failure = value[key] as { details?: unknown } | undefined;
      if (failure) value[key] = { ...failure, details: encode(failure.details, "details") };
    }
    return {
      eventId,
      eventTime: new Date(eventTime),
      // The type and the attributes were written by recordHistory.
      attributes: { $case: type, value } as unknown as EventAttributes,
    };
  });
}
