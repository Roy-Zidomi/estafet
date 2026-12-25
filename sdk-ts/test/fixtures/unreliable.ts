// A worker whose activity fails sometimes, and sometimes takes longer than its lease.
import { createHash } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";

import { activity, Worker, workflow } from "@estafet/sdk";

const env = (name: string): string => {
  const value = process.env[name];
  if (value === undefined) throw new Error(`${name} is not set`);
  return value;
};

const step = activity(
  "step",
  { startToClose: "300ms", retry: { initialInterval: "10ms", maxInterval: "50ms" } },
  async (_: number, ctx): Promise<{ attempt: number; workerId: string }> => {
    const luck = createHash("sha256").update(`${ctx.idempotencyKey}:${ctx.attempt}`).digest().readUInt32LE(0) / 2 ** 32;
    if (luck < 0.1) throw new Error("bad luck");
    if (luck < 0.2) await sleep(450); // the lease is over by then: this result comes too late
    return { attempt: ctx.attempt, workerId: env("WORKER_ID") };
  },
);

const definition = workflow("unreliable", async (ctx, steps: number): Promise<number> => {
  let attempts = 0;
  // Pairs, so that results also arrive at the same time.
  for (let i = 0; i < steps; i += 2) {
    const pair = await ctx.all([ctx.activity(step, i), ctx.activity(step, i + 1)]);
    for (const { attempt } of pair) attempts += attempt;
  }
  return attempts;
});

await new Worker({
  address: env("ESTAFET_ADDRESS"),
  apiKey: env("ESTAFET_API_KEY"),
  taskQueue: "many",
  workerId: env("WORKER_ID"),
  workflows: [definition],
  activities: [step],
}).run();
process.exit(0);
