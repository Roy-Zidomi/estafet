// What the browser gets to see. Plain JSON, so that it looks the same in the first page and in later updates.
import type { RecordedEvent, RunStatus } from "@estafet/sdk";

export type { RunStatus } from "@estafet/sdk";
export type EventView = RecordedEvent;

export interface RunRow {
  runId: string;
  workflowId: string;
  workflowType: string;
  status: RunStatus;
  cancelRequested: boolean;
  events: number;
  createdAt: string;
  closedAt: string | null;
}

export interface RunPage {
  runs: RunRow[];
  nextPage: string | null;
  /** The time of the dashboard server. Browsers can be wrong about the time. */
  now: string;
}

export interface FailureView {
  type: string;
  message: string;
  details: unknown;
}

interface WorkView {
  state: "queued" | "running";
  attempt: number;
  lastFailure: FailureView | null;
  availableAt: string | null;
  workerId: string | null;
}

export interface ActivityView extends WorkView {
  activityId: number;
  name: string;
  maxAttempts: number | null;
  lastHeartbeat: unknown;
}

export interface RunView extends RunRow {
  taskQueue: string;
  input: unknown;
  result: unknown;
  failure: FailureView | null;
  activities: ActivityView[];
  timers: { timerId: number; fireAt: string }[];
  decision: WorkView | null;
  now: string;
}

/** A run, and the events after the ones that the browser already has. */
export interface RunUpdate {
  run: RunView;
  events: EventView[];
}

/** What a payload is replaced with if it is too long to show. */
export interface Shortened {
  shortened: string;
  bytes: number;
}

export interface RunFilter {
  status?: RunStatus | undefined;
  type?: string | undefined;
  id?: string | undefined;
  /** "15m", "1h", "24h", "7d", or "custom" together with from and to. */
  since?: string | undefined;
  from?: string | undefined;
  to?: string | undefined;
  page?: string | undefined;
}

export const STATUSES: readonly RunStatus[] = ["running", "completed", "failed", "cancelled"];

export const PERIODS = { "15m": 900_000, "1h": 3_600_000, "24h": 86_400_000, "7d": 604_800_000 } as const;

const NAMES = ["status", "type", "id", "since", "from", "to", "page"] as const;

/** Reads the filter from an address. Ignores what it does not understand. */
export function parseFilter(query: Record<string, string | string[] | undefined>): RunFilter {
  const get = (name: (typeof NAMES)[number]): string | undefined => {
    const value = query[name];
    const text = typeof value === "string" ? value.trim() : "";
    return text === "" ? undefined : text;
  };
  const time = (name: "from" | "to"): string | undefined => {
    const date = new Date(get(name) ?? "");
    return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
  };
  return {
    status: STATUSES.find((s) => s === get("status")),
    type: get("type"),
    id: get("id"),
    since: get("since"),
    from: time("from"),
    to: time("to"),
    page: get("page"),
  };
}

export function filterQuery(filter: RunFilter): string {
  const query = new URLSearchParams();
  for (const name of NAMES) {
    const value = filter[name];
    if (value) query.set(name, value);
  }
  return query.size > 0 ? `?${query.toString()}` : "";
}
