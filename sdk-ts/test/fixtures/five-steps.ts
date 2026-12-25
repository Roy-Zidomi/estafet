// A worker process for the kill tests. It can kill itself with SIGKILL at a certain point of its work.
import { activity, Worker, workflow, type WorkerStep } from "@estafet/sdk";

const env = (name: string): string => {
  const value = process.env[name];
  if (value === undefined) throw new Error(`${name} is not set`);
  return value;
};

const STEPS = ["one", "two", "three", "four", "five"] as const;

const step = activity(
  "step",
  { startToClose: "1s", retry: { initialInterval: "10ms", maxInterval: "50ms" } },
  async (name: string, ctx): Promise<string> => {
    const response = await fetch(env("WORLD_URL"), {
      method: "POST",
      body: JSON.stringify({ step: name, key: ctx.idempotencyKey, attempt: ctx.attempt }),
    });
    const { receipt } = (await response.json()) as { receipt: string };
    return receipt;
  },
);

export const fiveSteps = workflow("fiveSteps", async (ctx, input: { order: string }) => {
  const receipts: string[] = [];
  for (const name of STEPS) receipts.push(await ctx.activity(step, name));
  return { order: input.order, receipts };
});

// CRASH_AT has the form "activity:executed#3": die when that point is reached for the third time.
const [crashStep, crashCount] = (process.env.CRASH_AT ?? "").split("#");
let seen = 0;

const worker = new Worker({
  address: env("ESTAFET_ADDRESS"),
  apiKey: env("ESTAFET_API_KEY"),
  taskQueue: env("TASK_QUEUE"),
  workflows: [fiveSteps],
  activities: [step],
  onStep: (current: WorkerStep) => {
    if (current === crashStep && ++seen === Number(crashCount)) process.kill(process.pid, "SIGKILL");
  },
});
await worker.run();
