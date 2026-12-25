import { afterAll, beforeAll, expect, test, vi } from "vitest";

import { workflow } from "../../src/index.js";
import { Cluster } from "../support/cluster.js";
import { World } from "../support/world.js";

let cluster: Cluster;
let world: World;

beforeAll(async () => {
  [cluster, world] = await Promise.all([Cluster.create(), World.create()]);
});
afterAll(async () => {
  await cluster.destroy();
  await world.close();
});

test("S-03 a run waits while the code does not match its history, and continues after the fix", async () => {
  const versioned = workflow("versioned", async (): Promise<string> => "runs in the worker process");
  const run = await cluster.client.start(versioned, { workflowId: "v", taskQueue: "versions", input: undefined });
  const env = { WORLD_URL: world.url };

  // The first version gets as far as the closed gate.
  const first = cluster.startWorker("versions.ts", { ...env, VERSION: "good" });
  await vi.waitFor(() => expect(world.calls.length).toBeGreaterThan(0), { timeout: 20_000 });
  await first.kill();

  // The second version has an additional step at the beginning.
  const broken = cluster.startWorker("versions.ts", { ...env, VERSION: "broken", GATE: "open" });
  const failure = await vi.waitFor(
    async () => {
      const { details } = await run.describe();
      const message = details.pendingWorkflowTask?.lastFailure;
      if (!message) throw new Error("the workflow task has not failed yet");
      return message;
    },
    { timeout: 20_000 },
  );
  expect(failure.type).toBe("NondeterminismError");
  expect(failure.message).toContain(
    'at event 3: the history has "run activity 1 (reserve)", the code now does "run activity 1 (audit)"',
  );
  expect((await run.describe()).status).toBe("running");
  await broken.kill();

  // The fix.
  cluster.startWorker("versions.ts", { ...env, VERSION: "good", GATE: "open" });
  expect(await run.result({ timeoutMs: 30_000 })).toBe("seat-1 through");
});
