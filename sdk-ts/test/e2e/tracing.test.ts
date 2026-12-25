import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, NodeTracerProvider, SimpleSpanProcessor } from "@opentelemetry/sdk-trace-node";
import { afterAll, beforeAll, expect, test } from "vitest";

import { activity, Worker, workflow } from "../../src/index.js";
import { Cluster } from "../support/cluster.js";

const exporter = new InMemorySpanExporter();
let cluster: Cluster;

beforeAll(async () => {
  new NodeTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }).register();
  cluster = await Cluster.create();
});
afterAll(() => cluster.destroy());

test("a run is one trace, from the call that started it to the work inside of its activities", async () => {
  const tracer = trace.getTracer("test");
  const pay = activity("pay", { retry: { maxAttempts: 1 } }, async (amount: number) => {
    return tracer.startActiveSpan("POST /charges", async (span) => {
      span.end();
      if (amount > 100) throw new Error("card declined");
      return "receipt";
    });
  });
  const order = workflow("order", async (ctx, amount: number) => ctx.activity(pay, amount).catch(() => "unpaid"));
  const silent = { info: () => undefined, warn: () => undefined, error: () => undefined };
  const options = { address: cluster.address, apiKey: "test-key", taskQueue: "q", handleSignals: false, logger: silent };
  const worker = new Worker({ ...options, workflows: [order], activities: [pay] });
  const running = worker.run();

  for (const [workflowId, amount, result] of [
    ["paid", 10, "receipt"],
    ["declined", 500, "unpaid"],
  ] as const) {
    const run = await tracer.startActiveSpan(`checkout ${workflowId}`, async (span) => {
      const handle = await cluster.client.start(order, { workflowId, taskQueue: "q", input: amount });
      span.end();
      return handle;
    });
    expect(await run.result({ timeoutMs: 20_000 })).toBe(result);
  }
  worker.shutdown();
  await running;

  const spans = exporter.getFinishedSpans();
  for (const workflowId of ["paid", "declined"]) {
    const traceId = spans.find((s) => s.name === `checkout ${workflowId}`)?.spanContext().traceId;
    const own = spans.filter((s) => s.spanContext().traceId === traceId);
    expect(own.map((s) => s.name).sort()).toEqual(
      [`checkout ${workflowId}`, "workflow order", "activity pay", "POST /charges", "workflow order"].sort(),
    );
    const attempt = own.find((s) => s.name === "activity pay");
    expect(own.find((s) => s.name === "POST /charges")?.parentSpanContext?.spanId).toBe(attempt?.spanContext().spanId);
    expect(attempt?.attributes).toMatchObject({ "estafet.workflow_id": workflowId, "estafet.attempt": 1 });
    expect(attempt?.status.message).toBe(workflowId === "declined" ? "card declined" : undefined);
  }
});
