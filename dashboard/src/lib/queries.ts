import "server-only";

import type { FailureInfo, PendingWork, RecordedEvent, RunInfo } from "@estafet/sdk";

import { estafet } from "./estafet";
import {
  PERIODS,
  type EventView,
  type FailureView,
  type RunFilter,
  type RunPage,
  type RunRow,
  type RunUpdate,
  type Shortened,
} from "./views";

const PAGE_SIZE = 50;
/** Longer payloads are cut. A page with many payloads of 1 MB would be of no use to anybody. */
const MAX_JSON = 10_000;

export async function findRuns(filter: RunFilter): Promise<RunPage> {
  const now = new Date();
  const period = PERIODS[filter.since as keyof typeof PERIODS] as number | undefined;
  const custom = filter.since === "custom";
  const { runs, nextPageToken } = await estafet().list({
    status: filter.status,
    workflowType: filter.type,
    workflowId: filter.id,
    createdAfter: period ? new Date(now.getTime() - period) : custom && filter.from ? new Date(filter.from) : undefined,
    createdBefore: custom && filter.to ? new Date(filter.to) : undefined,
    pageSize: PAGE_SIZE,
    pageToken: filter.page,
  });
  return { runs: runs.map(row), nextPage: nextPageToken ?? null, now: now.toISOString() };
}

/** Loads a run and its events after a certain number. */
export async function loadRun(runId: string, after: number): Promise<RunUpdate> {
  const handle = estafet().run(runId);
  // The run first: if something happens in between, there is an event too many and not a gap.
  const run = await handle.describe();
  const events = await handle.events({ after });
  return {
    run: {
      ...row(run),
      taskQueue: run.taskQueue,
      input: shorten(run.input),
      result: shorten(run.result),
      failure: failure(run.failure),
      activities: run.pendingActivities.map((a) => ({
        ...work(a),
        activityId: a.activityId,
        name: a.name,
        maxAttempts: a.maxAttempts ?? null,
        lastHeartbeat: shorten(a.lastHeartbeat),
      })),
      timers: run.pendingTimers.map((t) => ({ timerId: t.timerId, fireAt: t.fireAt.toISOString() })),
      decision: run.pendingDecision ? work(run.pendingDecision) : null,
      now: new Date().toISOString(),
    },
    events: events.map(event),
  };
}

function row(run: RunInfo): RunRow {
  return {
    runId: run.runId,
    workflowId: run.workflowId,
    workflowType: run.workflowType,
    status: run.status,
    cancelRequested: run.cancelRequested,
    events: run.historyLength,
    createdAt: run.createdAt.toISOString(),
    closedAt: run.closedAt?.toISOString() ?? null,
  };
}

function failure(f: FailureInfo | undefined): FailureView | null {
  return f ? { type: f.type, message: shortenText(f.message), details: shorten(f.details) } : null;
}

function work(w: PendingWork): Omit<PendingWork, "lastFailure" | "availableAt" | "workerId"> & {
  lastFailure: FailureView | null;
  availableAt: string | null;
  workerId: string | null;
} {
  return {
    state: w.state,
    attempt: w.attempt,
    lastFailure: failure(w.lastFailure),
    availableAt: w.availableAt?.toISOString() ?? null,
    workerId: w.workerId ?? null,
  };
}

function event(e: RecordedEvent): EventView {
  // A failure keeps its shape, because the page reads the type and the message.
  const attribute = (value: unknown, key: string): unknown =>
    key === "failure" || key === "lastFailure"
      ? mapValues(value as object, (v) => (typeof v === "string" ? shortenText(v) : shorten(v)))
      : shorten(value);
  return { ...e, attributes: mapValues(e.attributes, attribute) };
}

function mapValues(object: object, change: (value: unknown, key: string) => unknown): Record<string, unknown> {
  return Object.fromEntries(Object.entries(object).map(([key, value]) => [key, change(value, key)]));
}

function shortenText(text: string): string {
  return text.length <= MAX_JSON ? text : `${text.slice(0, MAX_JSON)} …`;
}

function shorten(value: unknown): unknown {
  if (value === undefined || value === null) return null;
  const text = JSON.stringify(value);
  if (text.length <= MAX_JSON) return value;
  return { shortened: text.slice(0, MAX_JSON), bytes: Buffer.byteLength(text) } satisfies Shortened;
}
