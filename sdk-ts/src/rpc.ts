import { Channel, credentials, Metadata, status, type CallOptions, type ClientUnaryCall, type ServiceError } from "@grpc/grpc-js";

import { EstafetError, RunClosedError, RunNotFoundError, UnavailableError } from "./errors.js";
import { ClientServiceClient } from "./gen/estafet/v1/client.js";
import { WorkerServiceClient } from "./gen/estafet/v1/worker.js";
import { withTraceContext } from "./tracing.js";

export interface ConnectionOptions {
  /**
   * Where the servers are, in the notation of gRPC. With several addresses, calls are spread over all servers that are
   * up: "dns:///estafet:7233" for a name with several addresses, "ipv4:10.0.0.1:7233,10.0.0.2:7233" for a fixed list.
   */
  address: string;
  apiKey: string;
}

/** The task was taken away from this worker. Its result is not wanted any more. */
export class LeaseLostError extends EstafetError {
  override name = "LeaseLostError";
}

type StartCall<Res> = (
  metadata: Metadata,
  options: Partial<CallOptions>,
  callback: (error: ServiceError | null, response: Res) => void,
) => ClientUnaryCall;

const MAX_MESSAGE_BYTES = 16 * 1_048_576;

const CHANNEL_OPTIONS = {
  "grpc.max_receive_message_length": MAX_MESSAGE_BYTES,
  "grpc.max_send_message_length": MAX_MESSAGE_BYTES,
  // Notice a dead network within 15 seconds, even while a long poll is silent.
  "grpc.keepalive_time_ms": 10_000,
  "grpc.keepalive_timeout_ms": 5_000,
  "grpc.keepalive_permit_without_calls": 1,
  "grpc.initial_reconnect_backoff_ms": 100,
  "grpc.max_reconnect_backoff_ms": 2_000,
  "grpc.service_config": JSON.stringify({ loadBalancingConfig: [{ round_robin: {} }] }),
};

/** A connection to the servers, shared by clients and workers. */
export class Connection {
  readonly runs: ClientServiceClient;
  readonly tasks: WorkerServiceClient;
  readonly #metadata = new Metadata();

  constructor(options: ConnectionOptions) {
    const channel = new Channel(options.address, credentials.createInsecure(), CHANNEL_OPTIONS);
    const shared = { channelOverride: channel };
    this.runs = new ClientServiceClient(options.address, credentials.createInsecure(), shared);
    this.tasks = new WorkerServiceClient(options.address, credentials.createInsecure(), shared);
    this.#metadata.set("authorization", `Bearer ${options.apiKey}`);
  }

  close(): void {
    this.runs.close();
    this.tasks.close();
  }

  /** Makes one call. Fails with an UnavailableError when trying again may help. */
  call<Res>(start: StartCall<Res>, timeoutMs: number, signal?: AbortSignal): Promise<Res> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new UnavailableError("The call was stopped"));
        return;
      }
      const onAbort = (): void => call.cancel();
      const call = start(withTraceContext(this.#metadata), { deadline: Date.now() + timeoutMs }, (error, response) => {
        signal?.removeEventListener("abort", onAbort);
        if (error) reject(translate(error));
        else resolve(response);
      });
      signal?.addEventListener("abort", onAbort, { once: true });
    });
  }

  /** Repeats a call until it succeeds, fails for good, or the time is up. All calls of Estafet can be repeated. */
  async callWithRetry<Res>(
    start: StartCall<Res>,
    o: { attemptMs?: number; totalMs: number; signal?: AbortSignal | undefined },
  ): Promise<Res> {
    const giveUpAt = Date.now() + o.totalMs;
    for (let attempt = 1; ; attempt++) {
      const left = giveUpAt - Date.now();
      try {
        return await this.call(start, Math.max(1, Math.min(o.attemptMs ?? 10_000, left)), o.signal);
      } catch (error) {
        const delay = backoff(attempt);
        if (!(error instanceof UnavailableError) || o.signal?.aborted || Date.now() + delay >= giveUpAt) throw error;
        await sleep(delay, o.signal);
      }
    }
  }
}

function translate(error: ServiceError): Error {
  const message = error.details || error.message;
  const [reason] = error.metadata.get("estafet-reason");
  switch (reason) {
    case "LEASE_LOST":
      return new LeaseLostError(message);
    case "RUN_CLOSED":
      return new RunClosedError(message);
    case "RUN_NOT_FOUND":
      return new RunNotFoundError(message);
  }
  switch (error.code) {
    // The server died, the network broke, or the answer took too long. The call may or may not have had an effect.
    case status.UNAVAILABLE:
    case status.DEADLINE_EXCEEDED:
    case status.CANCELLED:
    case status.UNKNOWN:
    case status.INTERNAL:
    case status.RESOURCE_EXHAUSTED:
      return new UnavailableError(message, { cause: error });
    default:
      return new EstafetError(message, { cause: error });
  }
}

/** Delay before the next attempt: 50 ms, 100 ms, 200 ms, ... up to 2 s, with jitter. */
export function backoff(attempt: number): number {
  return Math.min(2_000, 25 * 2 ** Math.min(attempt, 10)) * (0.5 + Math.random() / 2);
}

/** Waits, or returns early when the signal is aborted. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const done = (): void => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done, { once: true });
  });
}
