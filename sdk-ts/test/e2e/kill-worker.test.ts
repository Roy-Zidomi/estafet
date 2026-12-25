import { afterAll, beforeAll, describe, expect, test } from "vitest";

import { workflow, type WorkerStep } from "../../src/index.js";
import { Cluster } from "../support/cluster.js";
import { World } from "../support/world.js";

const fiveSteps = workflow(
  "fiveSteps",
  async (_ctx, _input: { order: string }): Promise<{ order: string; receipts: string[] }> => {
    throw new Error("runs in the worker process");
  },
);

const ACTIVITY_STEPS: WorkerStep[] = ["activity:leased", "activity:executed", "activity:reported"];
const WORKFLOW_STEPS: WorkerStep[] = ["workflowTask:leased", "workflowTask:decided", "workflowTask:reported"];

/** Every point between two steps: 5 activities and 6 rounds of decisions, with 3 points each. */
const crashPoints = [
  ...ACTIVITY_STEPS.flatMap((step) => [1, 2, 3, 4, 5].map((n) => `${step}#${n}`)),
  ...WORKFLOW_STEPS.flatMap((step) => [1, 2, 3, 4, 5, 6].map((n) => `${step}#${n}`)),
];

describe("gate 1: a five-step workflow survives SIGKILL of its worker at every point", () => {
  let cluster: Cluster;
  let world: World;

  beforeAll(async () => {
    [cluster, world] = await Promise.all([Cluster.create(), World.create()]);
  });
  afterAll(async () => {
    await cluster.destroy();
    await world.close();
  });

  test.concurrent.each(crashPoints)("J-1 J-2 J-3 worker killed at %s", async (crashAt) => {
    // One queue per case: the worker of another case must not help out.
    const taskQueue = `kill-${crashAt}`;
    const env = { TASK_QUEUE: taskQueue, WORLD_URL: world.url };
    const run = await cluster.client.start(fiveSteps, { workflowId: crashAt, taskQueue, input: { order: crashAt } });

    const victim = cluster.startWorker("five-steps.ts", { ...env, CRASH_AT: crashAt });
    expect(await victim.exited, cluster.log()).toEqual({ code: null, signal: "SIGKILL" });

    const successor = cluster.startWorker("five-steps.ts", env);
    const result = await run.result({ timeoutMs: 30_000 });
    expect(result).toEqual({
      order: crashAt,
      receipts: ["one-receipt", "two-receipt", "three-receipt", "four-receipt", "five-receipt"],
    });
    await successor.stop();

    const history = await run.history();
    expect(history.map((e) => e.eventId)).toEqual(history.map((_, i) => i + 1));
    const results = history.flatMap((e) => (e.attributes?.$case === "activityCompleted" ? [e.attributes.value.activityId] : []));
    expect(results).toEqual([1, 2, 3, 4, 5]);

    // The activity that was interrupted may have been called twice, but every step had its effect once and in order.
    expect(world.effectsOf(run.runId).map((c) => c.step)).toEqual(["one", "two", "three", "four", "five"]);
    const repeated = crashAt.startsWith("activity:executed") ? 1 : 0;
    expect(world.callsOf(run.runId)).toHaveLength(5 + repeated);
  });
});
