import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";

import { workflow } from "../../src/index.js";
import { Cluster, type Process } from "../support/cluster.js";

const unreliable = workflow("unreliable", async (_ctx, _steps: number): Promise<number> => {
  throw new Error("runs in the worker processes");
});

const RUNS = 150;
const STEPS = 6;

describe("gate 2: three servers and ten workers", () => {
  let cluster: Cluster;
  const workers: Process[] = [];

  beforeAll(async () => {
    cluster = await Cluster.create(3);
    for (let i = 0; i < 10; i++) workers.push(cluster.startWorker("unreliable.ts", { WORKER_ID: `w${i}` }));
  });
  afterAll(() => cluster.destroy());

  test("J-2 J-3 J-5 M-10 no result is recorded twice, while servers and workers are killed", async () => {
    const handles = await Promise.all(
      Array.from({ length: RUNS }, (_, i) =>
        cluster.client.start(unreliable, { workflowId: `run-${i}`, taskQueue: "many", input: STEPS }),
      ),
    );
    const results = Promise.all(handles.map((run) => run.result({ timeoutMs: 50_000 })));

    // Two servers die one after the other and come back. Two workers die for good.
    const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
    const tasksHandedOut = async (server: number): Promise<number> => cluster.metric(server, "estafet_queue_wait_seconds_count");
    const killed = { code: null, signal: "SIGKILL" };
    for (const i of [0, 1]) {
      // On a slow machine the workers need a while to start. Only a server that is at work is worth killing.
      await vi.waitFor(
        async () => expect(await tasksHandedOut(i), `server ${i} was at work before it was killed`).toBeGreaterThan(0),
        { timeout: 20_000, interval: 50 },
      );
      expect(await cluster.server(i).kill()).toEqual(killed);
      expect(await workers[i]?.kill()).toEqual(killed);
      await pause(300);
      await cluster.startServer(i);
    }
    const attempts = await results;
    const handedOut = await Promise.all([0, 1, 2].map(tasksHandedOut));
    for (const n of handedOut) expect(n, "all three servers were at work after the last restart").toBeGreaterThan(0);

    // Every run has events 1..n, and exactly one result per activity.
    const { rows: runs } = await cluster.db.query<{ id: string; status: string; next: number; events: number; last: number }>(
      `SELECT r.id, r.status, r.next_event_id::int AS next, count(*)::int AS events, max(e.event_id)::int AS last
         FROM runs r JOIN history_events e ON e.run_id = r.id GROUP BY r.id`,
    );
    expect(runs).toHaveLength(RUNS);
    for (const run of runs) expect(run).toMatchObject({ status: "completed", events: run.last, next: run.last + 1 });

    const { rows: activities } = await cluster.db.query<{ results: number; honest: boolean }>(
      `SELECT count(*)::int AS results,
              bool_and((payload->>'attempt') = (payload->'result'->>'attempt')
                   AND (payload->>'workerId') = (payload->'result'->>'workerId')) AS honest
         FROM history_events WHERE type = 'ActivityCompleted' GROUP BY run_id, payload->>'activityId'`,
    );
    expect(activities).toHaveLength(RUNS * STEPS);
    // "Honest": the recorded result is the one of the attempt that held the lease.
    for (const activity of activities) expect(activity).toEqual({ results: 1, honest: true });

    // The test is only worth something if late results really arrived and were turned away.
    const log = workers.flatMap((w) => w.output).join("");
    const late = log.split("the lease was lost, the result is dropped").length - 1;
    const total = attempts.reduce((sum, n) => sum + n, 0);
    console.log(
      `${RUNS * STEPS} activities, ${total} attempts, ${late} late results rejected, tasks per server since its last start: ${handedOut.join(", ")}`,
    );
    expect(late).toBeGreaterThan(10);
    expect(total).toBeGreaterThan(RUNS * STEPS);
  });
});
