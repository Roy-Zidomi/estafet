import { formatDuration } from "./format";
import type { EventView, FailureView, RunView } from "./views";

export type StepState = "completed" | "failed" | "cancelled" | "running" | "waiting" | "received";

/** Something that a run did or waited for. */
export interface Step {
  id: string;
  kind: "activity" | "timer" | "signal" | "cancel";
  name: string;
  state: StepState;
  /** Milliseconds since 1970. */
  start: number;
  /** Null while it is not over. Equal to `start` for things that only have a moment. */
  end: number | null;
  attempts: number | null;
  /** Who did it, or what went wrong. */
  note: string | null;
}

/** The attributes that are read here. Which of them an event has depends on its type. */
interface Attributes {
  activityId: number;
  activityType: string;
  attempt?: number;
  workerId: string;
  failure: FailureView;
  lastFailure?: FailureView;
  timerId: number;
  durationMs: number;
  signalName: string;
  reason: string;
}

const attributesOf = (event: EventView): Attributes => event.attributes as unknown as Attributes;

/** Combines the events that belong together, for example the start and the end of an activity. */
export function stepsOf(events: readonly EventView[], run: RunView): Step[] {
  const steps: Step[] = [];
  const open = new Map<string, Step>();
  const begin = (step: Step): void => {
    steps.push(step);
    if (step.end === null) open.set(step.id, step);
  };
  for (const event of events) {
    const time = Date.parse(event.eventTime);
    const a = attributesOf(event);
    const finish = (id: string, state: StepState, note: string | null): void => {
      const step = open.get(id);
      if (!step) return; // a timer that fired while a worker was cancelling it
      Object.assign(step, { state, end: time, note, attempts: a.attempt ?? step.attempts });
      open.delete(id);
    };
    const activity = `activity-${a.activityId}`;
    const timer = `timer-${a.timerId}`;
    switch (event.type) {
      case "activityScheduled": {
        const pending = run.activities.find((p) => p.activityId === a.activityId);
        begin({
          id: activity,
          kind: "activity",
          name: a.activityType,
          state: pending?.state === "running" ? "running" : "waiting",
          start: time,
          end: null,
          attempts: pending?.attempt ?? null,
          note: pending ? (describeFailure(pending.lastFailure) ?? by(pending.workerId)) : null,
        });
        break;
      }
      case "activityCompleted":
        finish(activity, "completed", by(a.workerId));
        break;
      case "activityFailed":
        finish(activity, "failed", describeFailure(a.failure));
        break;
      case "activityCancelled":
        finish(activity, "cancelled", describeFailure(a.lastFailure ?? null));
        break;
      case "timerStarted":
        begin({
          id: timer,
          kind: "timer",
          name: `Timer, ${formatDuration(a.durationMs)}`,
          state: "waiting",
          start: time,
          end: null,
          attempts: null,
          note: null,
        });
        break;
      case "timerFired":
        finish(timer, "completed", null);
        break;
      case "timerCancelled":
        finish(timer, "cancelled", "not needed any more");
        break;
      case "signalReceived":
        begin({
          id: `event-${event.eventId}`,
          kind: "signal",
          name: a.signalName,
          state: "received",
          start: time,
          end: time,
          attempts: null,
          note: null,
        });
        break;
      case "runCancelRequested":
        begin({
          id: `event-${event.eventId}`,
          kind: "cancel",
          name: "Cancellation",
          state: "received",
          start: time,
          end: time,
          attempts: null,
          note: a.reason || null,
        });
        break;
    }
  }
  if (run.closedAt) {
    // Whatever was still open when the run ended does not happen any more.
    for (const step of open.values()) Object.assign(step, { state: "cancelled", end: Date.parse(run.closedAt) });
  }
  return steps;
}

const by = (workerId: string | null): string | null => (workerId ? `by ${workerId}` : null);

export function describeFailure(failure: FailureView | null): string | null {
  return failure ? `${failure.type}: ${failure.message}` : null;
}

const TITLES: Record<EventView["type"], string> = {
  runStarted: "Run started",
  workflowTaskCompleted: "Workflow code decided",
  activityScheduled: "Activity scheduled",
  activityCompleted: "Activity completed",
  activityFailed: "Activity failed",
  activityCancelled: "Activity cancelled",
  timerStarted: "Timer started",
  timerFired: "Timer fired",
  timerCancelled: "Timer cancelled",
  signalReceived: "Signal received",
  runCancelRequested: "Cancellation requested",
  runCompleted: "Run completed",
  runFailed: "Run failed",
  runCancelled: "Run cancelled",
};

/** A title and the most important detail of an event. */
export function describeEvent(event: EventView, activityNames: ReadonlyMap<number, string>): { title: string; detail: string } {
  return { title: TITLES[event.type], detail: detailOf(event, activityNames) ?? "" };
}

function detailOf(event: EventView, activityNames: ReadonlyMap<number, string>): string | null {
  const a = attributesOf(event);
  const activity = activityNames.get(a.activityId) ?? "";
  switch (event.type) {
    case "activityScheduled":
      return a.activityType;
    case "activityCompleted":
      return (a.attempt ?? 1) > 1 ? `${activity}, attempt ${a.attempt}` : activity;
    case "activityFailed":
      return `${activity}, ${describeFailure(a.failure)}`;
    case "activityCancelled":
      return activity;
    case "timerStarted":
      return formatDuration(a.durationMs);
    case "signalReceived":
      return a.signalName;
    case "runCancelRequested":
    case "runCancelled":
      return a.reason;
    case "runFailed":
      return describeFailure(a.failure);
    default:
      return null;
  }
}

export function activityNames(events: readonly EventView[]): Map<number, string> {
  const names = new Map<number, string>();
  for (const event of events) {
    const a = attributesOf(event);
    if (event.type === "activityScheduled") names.set(a.activityId, a.activityType);
  }
  return names;
}
