// A worker with activities that take their time.
import { setTimeout as sleep } from "node:timers/promises";

import { activity, Worker, workflow, type ActivityContext } from "@estafet/sdk";

const env = (name: string): string => {
  const value = process.env[name];
  if (value === undefined) throw new Error(`${name} is not set`);
  return value;
};

const tell = async (step: string, ctx: ActivityContext): Promise<void> => {
  await fetch(env("WORLD_URL"), {
    method: "POST",
    body: JSON.stringify({ step, key: `${ctx.idempotencyKey}:${step}`, attempt: ctx.attempt }),
  });
};

const quickRetry = { initialInterval: "10ms", maxInterval: "50ms" } as const;

/** Reads 30 pages in 4.5 seconds. A new attempt continues where the last one stopped. */
const crawl = activity("crawl", { heartbeat: "2s", retry: quickRetry }, async (_: null, ctx): Promise<number> => {
  const { page: done } = (ctx.lastHeartbeat ?? { page: 0 }) as { page: number };
  for (let page = done + 1; page <= 30; page++) {
    await tell(`page-${page}`, ctx);
    ctx.heartbeat({ page });
    await sleep(150);
  }
  return ctx.attempt;
});

/** The first attempt hangs until it is told to stop. */
const hang = activity("hang", { startToClose: "400ms", retry: quickRetry }, async (_: null, ctx): Promise<number> => {
  if (ctx.attempt === 1) {
    await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
    await tell(`stopped by ${(ctx.signal.reason as Error).name}`, ctx);
  }
  return ctx.attempt;
});

/** Takes one second. */
const second = activity("second", { startToClose: "60s", retry: quickRetry }, async (_: null, ctx): Promise<number> => {
  await tell("begin", ctx);
  await sleep(1_000);
  await tell("end", ctx);
  return ctx.attempt;
});

/** The first attempt takes far too long and does not listen. */
const stubborn = activity("stubborn", { startToClose: "60s", retry: quickRetry }, async (_: null, ctx): Promise<number> => {
  await tell("begin", ctx);
  if (ctx.attempt === 1) await sleep(60_000);
  return ctx.attempt;
});

const activities = { crawl, hang, second, stubborn };

const definition = workflow("long", async (ctx, name: keyof typeof activities): Promise<number> => {
  return ctx.activity(activities[name], null);
});

const worker = new Worker({
  address: env("ESTAFET_ADDRESS"),
  apiKey: env("ESTAFET_API_KEY"),
  taskQueue: env("TASK_QUEUE"),
  workerId: env("WORKER_ID"),
  workflows: [definition],
  activities: Object.values(activities),
  maxConcurrentActivities: 1,
  shutdownGrace: (process.env.GRACE ?? "10s") as "10s",
});
await worker.run();
process.exit(0);
