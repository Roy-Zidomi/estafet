// A worker for the cancellation tests. It can kill itself while it compensates.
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

const retry = { initialInterval: "10ms", maxInterval: "50ms" } as const;

const step = activity("step", { startToClose: "1s", retry }, async (name: string, ctx): Promise<void> => {
  await tell(name, ctx);
  if (name === process.env.DIE_AFTER) process.kill(process.pid, "SIGKILL");
});

/** Would take a minute, but listens to its signal. */
const drive = activity("drive", { heartbeat: "1s", retry }, async (_: null, ctx): Promise<void> => {
  await tell("drive", ctx);
  for (let i = 0; i < 600; i++) {
    ctx.heartbeat();
    if (ctx.signal.aborted) {
      await tell(`stopped by ${(ctx.signal.reason as Error).name}`, ctx);
      throw ctx.signal.reason;
    }
    await sleep(100);
  }
});

const trip = workflow("trip", async (ctx) => {
  const saga = ctx.saga();
  try {
    for (const name of ["hotel", "flight"]) {
      await ctx.activity(step, `reserve ${name}`);
      saga.add(() => ctx.activity(step, `release ${name}`));
    }
    await ctx.activity(drive, null);
  } catch (error) {
    await saga.compensate();
    throw error;
  }
});

const worker = new Worker({
  address: env("ESTAFET_ADDRESS"),
  apiKey: env("ESTAFET_API_KEY"),
  taskQueue: env("TASK_QUEUE"),
  workflows: [trip],
  activities: [step, drive],
});
await worker.run();
process.exit(0);
