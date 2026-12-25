import { randomUUID } from "node:crypto";

import type { AnyWorkflow, SignalDefinition, WorkflowDefinition } from "./define.js";
import { runDescription, runInfo, STATUS_TO_WIRE, type RunDescription, type RunInfo, type RunStatus } from "./describe.js";
import { RunCancelledError, RunFailedError, UnavailableError } from "./errors.js";
import {
  RunStatus as WireStatus,
  type DescribeRunResponse,
  type RunInfo as WireRunInfo,
  type RunRef,
  type SignalRunResponse,
  type WaitRunResponse,
} from "./gen/estafet/v1/client.js";
import type { HistoryEvent } from "./gen/estafet/v1/history.js";
import { recordEvent, recordHistory, type RecordedEvent, type RecordedHistory } from "./history-file.js";
import { decode, encode } from "./payload.js";
import { backoff, Connection, sleep, type ConnectionOptions } from "./rpc.js";

export interface ListOptions {
  status?: RunStatus | undefined;
  workflowType?: string | undefined;
  workflowId?: string | undefined;
  createdAfter?: Date | undefined;
  createdBefore?: Date | undefined;
  pageSize?: number | undefined;
  pageToken?: string | undefined;
}

export interface StartOptions<I> {
  workflowId: string;
  taskQueue: string;
  input: I;
  /**
   * Identifies this start among all runs with the same workflowId. If a run was already started with this id, that run is
   * returned, even after it has ended. Useful when a request can come in twice, for example from a customer who tries
   * again. Default: a new id for every call.
   */
  requestId?: string;
}

export interface ClientOptions extends ConnectionOptions {
  /** How long a call is repeated while the servers do not answer. Default: 30 seconds. */
  retryForMs?: number;
}

/** Starts and controls runs. */
export class Client {
  /** @internal */
  readonly connection: Connection;
  readonly #retryForMs: number;

  constructor(options: ClientOptions) {
    this.connection = new Connection(options);
    this.#retryForMs = options.retryForMs ?? 30_000;
  }

  close(): void {
    this.connection.close();
  }

  /** @internal */
  get retry(): { totalMs: number } {
    return { totalMs: this.#retryForMs };
  }

  /**
   * Starts a run. If a run with this workflowId is still open, that run is returned and nothing new is started.
   * The returned promise resolves only after the run is stored.
   */
  async start<I, O>(definition: WorkflowDefinition<I, O>, options: StartOptions<I>): Promise<RunHandle<O>> {
    const request = {
      workflowId: options.workflowId,
      workflowType: definition.name,
      taskQueue: options.taskQueue,
      input: encode(options.input, `The input of workflow "${definition.name}"`),
      // One id for all attempts of this call: a retry finds the run that an earlier attempt created.
      requestId: options.requestId ?? randomUUID(),
    };
    const { runs } = this.connection;
    const response = await this.connection.callWithRetry<{ runId: string; created: boolean }>(
      (m, o, cb) => runs.startRun(request, m, o, cb),
      this.retry,
    );
    return new RunHandle<O>(this, { runId: response.runId, workflowId: "" }, response.created);
  }

  /** Refers to a run by its id. */
  run<O = unknown>(runId: string): RunHandle<O> {
    return new RunHandle<O>(this, { runId, workflowId: "" });
  }

  /** Refers to the open run with this workflow id or, if none is open, to the newest one. */
  workflow<W extends AnyWorkflow = WorkflowDefinition<unknown, unknown>>(workflowId: string): RunHandle<ResultOf<W>> {
    return new RunHandle<ResultOf<W>>(this, { runId: "", workflowId });
  }

  /** Lists runs, newest first. */
  async list(options: ListOptions = {}): Promise<{ runs: RunInfo[]; nextPageToken: string | undefined }> {
    const request = {
      status: options.status ? STATUS_TO_WIRE[options.status] : WireStatus.UNSPECIFIED,
      workflowType: options.workflowType ?? "",
      workflowId: options.workflowId ?? "",
      createdAfter: options.createdAfter,
      createdBefore: options.createdBefore,
      pageSize: options.pageSize ?? 0,
      pageToken: options.pageToken ?? "",
    };
    const { runs } = this.connection;
    const response = await this.connection.callWithRetry<{ runs: WireRunInfo[]; nextPageToken: string }>(
      (m, o, cb) => runs.listRuns(request, m, o, cb),
      this.retry,
    );
    return { runs: response.runs.map(runInfo), nextPageToken: response.nextPageToken || undefined };
  }
}

export interface SignalOptions {
  /**
   * Identifies the signal among all runs with the same workflowId. A signal that may be sent twice needs the same id both
   * times, for example the number of the payment. Default: a new id for every call.
   */
  signalId?: string;
}

/** The payload can be left out if the signal does not carry one. */
export type SignalArguments<T> = true extends T ? [payload?: T, options?: SignalOptions] : [payload: T, options?: SignalOptions];

type ResultOf<W> = W extends WorkflowDefinition<never, infer O> ? O : unknown;

/** A reference to one run. */
export class RunHandle<O> {
  constructor(
    private readonly client: Client,
    private readonly ref: RunRef,
    /** False if start() found an open run with the same workflowId. */
    readonly created = false,
  ) {}

  /** Empty if the handle was created from a workflow id. */
  get runId(): string {
    return this.ref.runId;
  }

  /**
   * Waits for the end of the run and returns its result. Survives restarts of the servers.
   *
   * Rejects with a RunFailedError or a RunCancelledError if the run did not complete, and with an UnavailableError if
   * the timeout passes first. Without a timeout it waits as long as it takes.
   */
  async result(options: { timeoutMs?: number } = {}): Promise<O> {
    const { connection } = this.client;
    const giveUpAt = Date.now() + (options.timeoutMs ?? Infinity);
    let failures = 0;
    while (Date.now() < giveUpAt) {
      const timeoutMs = Math.max(1, Math.min(20_000, giveUpAt - Date.now()));
      try {
        const run = await connection.call<WaitRunResponse>(
          (m, o, cb) => connection.runs.waitRun({ run: this.ref, timeoutMs }, m, o, cb),
          timeoutMs + 5_000,
        );
        failures = 0;
        switch (run.status) {
          case WireStatus.COMPLETED:
            return decode(run.result) as O;
          case WireStatus.FAILED:
            throw new RunFailedError(
              run.runId,
              run.failure?.type ?? "Error",
              run.failure?.message ?? "",
              run.failure ? decode(run.failure.details) : undefined,
            );
          case WireStatus.CANCELLED:
            throw new RunCancelledError(run.runId);
        }
      } catch (error) {
        if (!(error instanceof UnavailableError)) throw error;
        await sleep(Math.min(backoff(++failures), Math.max(0, giveUpAt - Date.now())));
      }
    }
    throw new UnavailableError(`The run did not end within ${options.timeoutMs} ms`);
  }

  /**
   * Sends a signal. The returned promise resolves once the signal is stored; duplicate tells whether it was already known.
   * Rejects with a RunClosedError if the run has ended without having received this signal.
   */
  async signal<T>(definition: SignalDefinition<T>, ...args: SignalArguments<T>): Promise<{ runId: string; duplicate: boolean }> {
    const [payload = true, options = {}] = args;
    const request = {
      run: this.ref,
      signalName: definition.name,
      signalId: options.signalId ?? randomUUID(),
      payload: encode(payload, `The payload of signal "${definition.name}"`),
    };
    const { runs } = this.client.connection;
    return this.client.connection.callWithRetry<SignalRunResponse>(
      (m, o, cb) => runs.signalRun(request, m, o, cb),
      this.client.retry,
    );
  }

  /**
   * Asks the run to stop. It ends after its compensations have finished. A run that does not react to the request can
   * also complete normally. Rejects with a RunClosedError if the run had already ended.
   */
  async cancel(reason = ""): Promise<void> {
    const { runs } = this.client.connection;
    await this.client.connection.callWithRetry(
      (m, o, cb) => runs.cancelRun({ run: this.ref, reason }, m, o, cb),
      this.client.retry,
    );
  }

  /** The state of the run, including what it is waiting for. */
  async describe(): Promise<RunDescription> {
    const { runs } = this.client.connection;
    const response = await this.client.connection.callWithRetry<DescribeRunResponse>(
      (m, o, cb) => runs.describeRun({ run: this.ref }, m, o, cb),
      this.client.retry,
    );
    return runDescription(response);
  }

  /** @internal All events as they come from the server. */
  async history(): Promise<HistoryEvent[]> {
    return fetchHistory(this.client.connection, this.ref, 0, undefined, this.client.retry);
  }

  /** The events as plain JSON. With `after`, only the events with a higher number: enough to follow an open run. */
  async events(options: { after?: number } = {}): Promise<RecordedEvent[]> {
    const { connection, retry } = this.client;
    return (await fetchHistory(connection, this.ref, options.after ?? 0, undefined, retry)).map(recordEvent);
  }

  /** All events as plain JSON. Store it in a file and use it with replayHistory() from "@estafet/sdk/testing". */
  async exportHistory(): Promise<RecordedHistory> {
    const [{ runId }, events] = await Promise.all([this.describe(), this.history()]);
    return recordHistory(runId, events);
  }
}

/** Loads the events with a number above `after`, page by page. */
export async function fetchHistory(
  connection: Connection,
  run: RunRef,
  after: number,
  upTo: number | undefined,
  options: { totalMs: number; signal?: AbortSignal },
): Promise<HistoryEvent[]> {
  const events: HistoryEvent[] = [];
  for (;;) {
    const afterEventId = events.at(-1)?.eventId ?? after;
    if (upTo !== undefined && afterEventId >= upTo) break;
    const page = await connection.callWithRetry<{ events: HistoryEvent[]; hasMore: boolean }>(
      (m, o, cb) => connection.runs.getHistory({ run, afterEventId, pageSize: 0 }, m, o, cb),
      options,
    );
    events.push(...page.events);
    if (!page.hasMore || page.events.length === 0) break;
  }
  return upTo === undefined ? events : events.filter((e) => e.eventId <= upTo);
}
