import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";

import { workflow, type RunHandle } from "../../src/index.js";
import { Cluster, type Process } from "../support/cluster.js";
import { World } from "../support/world.js";

const long = workflow("long", async (_ctx, _name: string): Promise<number> => {
  throw new Error("runs in the worker process");
});

let cluster: Cluster;
let world: World;

beforeAll(async () => {
  [cluster, world] = await Promise.all([Cluster.create(2), World.create()]);
});
afterAll(async () => {
  await cluster.destroy();
  await world.close();
});

/** Every test uses another activity, and so a queue of its own: only its own workers take part. */
async function start(name: string): Promise<{ run: RunHandle<number>; worker: (id: string, env?: object) => Process }> {
  const run = await cluster.client.start(long, { workflowId: name, taskQueue: name, input: name });
  return {
    run,
    worker: (id, env = {}) => cluster.startWorker("long.ts", { TASK_QUEUE: name, WORLD_URL: world.url, WORKER_ID: id, ...env }),
  };
}

const steps = (run: RunHandle<number>): string[] => world.callsOf(run.runId).map((c) => `${c.step} (${c.attempt})`);

async function leasesHeldBy(workerId: string): Promise<number> {
  const { rows } = await cluster.db.query<{ n: number }>("SELECT count(*)::int AS n FROM tasks WHERE worker_id = $1", [workerId]);
  return rows[0]?.n ?? -1;
}

describe.concurrent("M-06 long activities", () => {
  test("M-06 a heartbeat keeps an activity alive, and a new worker continues where the dead one stopped", async () => {
    const { run, worker } = await start("crawl");
    const victim = worker("crawl-1");
    await vi.waitFor(() => expect(steps(run)).toContain("page-16 (1)"), { timeout: 20_000 });
    await victim.kill();
    worker("crawl-2");
    // Without heartbeats the first attempt would have been over after 2 seconds, before page 16.
    expect(await run.result({ timeoutMs: 20_000 })).toBe(2);
    const second = steps(run).filter((s) => s.endsWith("(2)"));
    const firstPage = Number(/page-(\d+)/.exec(second[0] ?? "")?.[1]);
    // The worker sends a heartbeat every 670 ms and a page takes 150 ms, so about five pages can be read again.
    expect(firstPage).toBeGreaterThanOrEqual(8);
    expect(firstPage).toBeLessThanOrEqual(17);
    expect(second).toHaveLength(31 - firstPage);
  });

  test("M-06 an activity is told when its time is up", async () => {
    const { run, worker } = await start("hang");
    worker("hang-1");
    expect(await run.result({ timeoutMs: 20_000 })).toBe(2);
    expect(steps(run)).toEqual(["stopped by LeaseLostError (1)"]);
  });
});

describe.concurrent("S-05 SIGTERM", () => {
  test("S-05 a running activity may finish, and its result is recorded", async () => {
    const { run, worker } = await start("second");
    const first = worker("second-1");
    await vi.waitFor(() => expect(steps(run)).toContain("begin (1)"), { timeout: 20_000 });
    expect(await first.stop()).toEqual({ code: 0, signal: null });
    expect(steps(run)).toEqual(["begin (1)", "end (1)"]);
    expect(await leasesHeldBy("second-1")).toBe(0);
    worker("second-2");
    expect(await run.result({ timeoutMs: 20_000 })).toBe(1); // the result of the first attempt
  });

  test("S-05 what does not finish in time is given back at once", async () => {
    const { run, worker } = await start("stubborn");
    const first = worker("stubborn-1", { GRACE: "200ms" });
    await vi.waitFor(() => expect(steps(run)).toContain("begin (1)"), { timeout: 20_000 });
    const begin = Date.now();
    expect(await first.stop()).toEqual({ code: 0, signal: null });
    expect(Date.now() - begin).toBeLessThan(3_000);
    expect(await leasesHeldBy("stubborn-1")).toBe(0);
    const { pendingActivities } = await run.describe();
    expect(pendingActivities[0]?.lastFailure?.type).toBe("WorkerShutdown");
    worker("stubborn-2");
    expect(await run.result({ timeoutMs: 20_000 })).toBe(2); // the lease would have lasted a minute
  });
});
