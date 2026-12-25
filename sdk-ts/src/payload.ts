import { ActivityError, PayloadError, type TimeoutKind } from "./errors.js";
import { TimeoutKind as WireTimeoutKind, type Failure } from "./gen/estafet/v1/history.js";

/** The largest value that can be passed to or returned from workflows, activities and signals. */
export const MAX_PAYLOAD_BYTES = 1_048_576;

/** What a value looks like after it went through JSON. */
export type Jsonified<T> = unknown extends T
  ? T
  : // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- activities without a result return void
    T extends string | number | boolean | null | undefined | void
    ? T
    : T extends { toJSON(): infer J }
      ? J
      : T extends bigint | symbol | ((...args: never[]) => unknown) | ReadonlyMap<unknown, unknown> | ReadonlySet<unknown>
        ? never
        : { [K in keyof T]: Jsonified<T[K]> };

/**
 * Part of the parameter type of activity(), workflow() and signal(). It accepts everything if T survives JSON, and
 * nothing otherwise. So a Date, a Map or a bigint in an input or a result is a compile error and not a surprise at runtime.
 */
export type MustBeJson<T> = [T] extends [Jsonified<T>]
  ? unknown
  : { "inputs and results must be JSON: no Date, Map, Set, bigint or functions": never };

const EMPTY: Buffer = Buffer.alloc(0);

/** The declared type of JSON.stringify is wrong: it returns undefined for functions and symbols. */
const stringify: (value: unknown) => string | undefined = JSON.stringify;

/** Encodes a value as JSON. undefined becomes an empty payload. */
export function encode(value: unknown, what: string): Buffer {
  if (value === undefined) return EMPTY;
  let text: string | undefined;
  try {
    text = stringify(value);
  } catch (error) {
    throw new PayloadError(`${what} cannot be written as JSON: ${messageOf(error)}`);
  }
  if (text === undefined) throw new PayloadError(`${what} cannot be written as JSON: it is a ${typeof value}`);
  // A lone surrogate is valid in a JavaScript string but not in UTF-8. JSON.stringify escapes it, so this is lossless.
  const bytes = Buffer.from(text, "utf8");
  if (bytes.length > MAX_PAYLOAD_BYTES) {
    throw new PayloadError(`${what} has ${bytes.length} bytes, the limit is ${MAX_PAYLOAD_BYTES} bytes (1 MB)`);
  }
  return bytes;
}

/** Decodes a payload. An empty payload becomes undefined. */
export function decode(bytes: Uint8Array): unknown {
  if (bytes.length === 0) return undefined;
  return JSON.parse(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("utf8")) as unknown;
}

export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

const TIMEOUTS = new Map<WireTimeoutKind, TimeoutKind>([
  [WireTimeoutKind.START_TO_CLOSE, "startToClose"],
  [WireTimeoutKind.SCHEDULE_TO_START, "scheduleToStart"],
  [WireTimeoutKind.HEARTBEAT, "heartbeat"],
]);

export function timeoutFromWire(timeout: WireTimeoutKind): TimeoutKind | undefined {
  return TIMEOUTS.get(timeout);
}

const MAX_STACK = 8_000;

/** Describes any thrown value for the server. */
export function toFailure(error: unknown): Failure {
  const base = { timeout: WireTimeoutKind.UNSPECIFIED, details: EMPTY, nonRetryable: false };
  if (!(error instanceof Error)) {
    return { ...base, type: "Error", message: String(error), stack: "" };
  }
  const failure = { ...base, type: error.name, message: error.message, stack: (error.stack ?? "").slice(0, MAX_STACK) };
  if (!(error instanceof ActivityError)) {
    // Sending the same oversized value again cannot help.
    return { ...failure, nonRetryable: error instanceof PayloadError };
  }
  const [timeout] = [...TIMEOUTS].find(([, kind]) => kind === error.timeout) ?? [WireTimeoutKind.UNSPECIFIED];
  let details = EMPTY;
  try {
    details = encode(error.details, "Error details");
  } catch (reason) {
    failure.message += ` (${messageOf(reason)})`;
  }
  return { ...failure, type: error.type, nonRetryable: !error.retryable, details, timeout };
}

/** Builds the error that a workflow sees when an activity has failed for good. */
export function toActivityError(failure: Failure | undefined, activity: string, attempts: number | undefined): ActivityError {
  return new ActivityError(
    failure?.message ?? "unknown failure",
    {
      type: failure?.type ?? "Error",
      retryable: !(failure?.nonRetryable ?? false),
      details: failure ? decode(failure.details) : undefined,
    },
    { activity, ...(attempts === undefined ? {} : { attempts }), timeout: failure && timeoutFromWire(failure.timeout) },
  );
}
