import { context, propagation, SpanKind, SpanStatusCode, trace, type Attributes } from "@opentelemetry/api";
import type { Metadata } from "@grpc/grpc-js";

/**
 * Runs fn in a span that belongs to the trace of the run. The trace began with the call that started the run, possibly in
 * another process and long ago. Without an OpenTelemetry SDK in this process, all of this does nothing.
 */
export async function inTraceOfRun<T>(
  name: string,
  traceContext: string,
  attributes: Attributes,
  fn: (fail: (error: unknown) => void) => Promise<T>,
): Promise<T> {
  const parent = propagation.extract(context.active(), { traceparent: traceContext });
  const span = trace.getTracer("@estafet/sdk").startSpan(name, { kind: SpanKind.CONSUMER, attributes }, parent);
  const fail = (error: unknown): void => {
    const message = error instanceof Error ? error.message : String(error);
    span.recordException(error instanceof Error ? error : message);
    span.setStatus({ code: SpanStatusCode.ERROR, message });
  };
  try {
    return await context.with(trace.setSpan(parent, span), fn, undefined, fail);
  } catch (error) {
    fail(error);
    throw error;
  } finally {
    span.end();
  }
}

/** Adds the current trace context to an outgoing call. */
export function withTraceContext(metadata: Metadata): Metadata {
  const copy = metadata.clone();
  propagation.inject(context.active(), copy, { set: (carrier, key, value) => carrier.set(key, value) });
  return copy;
}
