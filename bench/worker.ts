// The worker of the benchmark: a workflow with five activities that have nothing to do. What is left is the work of Estafet.
import { activity, Worker, workflow } from "@estafet/sdk";

const step = activity("step", { startToClose: "30s" }, async (n: number): Promise<number> => n + 1);

const fiveSteps = workflow("fiveSteps", async (ctx, n: number): Promise<number> => {
  for (let i = 0; i < 5; i++) n = await ctx.activity(step, n);
  return n;
});

const slots = Number(process.env.SLOTS ?? 100);
await new Worker({
  address: process.env.ESTAFET_ADDRESS ?? "",
  apiKey: process.env.ESTAFET_API_KEY ?? "",
  taskQueue: "bench",
  workflows: [fiveSteps],
  activities: [step],
  maxConcurrentActivities: slots,
  maxConcurrentWorkflowTasks: slots,
}).run();
process.exit(0);
