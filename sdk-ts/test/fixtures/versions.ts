// A worker whose workflow code depends on VERSION. "broken" is a deployment that forgot about the open runs.
import { activity, Worker, workflow } from "@estafet/sdk";

const reserve = activity("reserve", async (): Promise<string> => "seat-1");
const audit = activity("audit", async (): Promise<void> => undefined);
const waitForGate = activity(
  "waitForGate",
  { startToClose: "1s", retry: { initialInterval: "20ms", maxInterval: "20ms" } },
  async (): Promise<string> => {
    const response = await fetch(process.env.WORLD_URL ?? "", { method: "POST", body: "{}" });
    if (process.env.GATE !== "open") throw new Error("the gate is closed");
    await response.text();
    return "through";
  },
);

const definition = workflow("versioned", async (ctx) => {
  if (process.env.VERSION === "broken") await ctx.activity(audit);
  const seat = await ctx.activity(reserve);
  const gate = await ctx.activity(waitForGate);
  return `${seat} ${gate}`;
});

await new Worker({
  address: process.env.ESTAFET_ADDRESS ?? "",
  apiKey: process.env.ESTAFET_API_KEY ?? "",
  taskQueue: "versions",
  workflows: [definition],
  activities: [reserve, audit, waitForGate],
}).run();
