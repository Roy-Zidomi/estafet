import { setTimeout as sleep } from "node:timers/promises";

import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";

import { RunCancelledError, RunClosedError, signal, workflow } from "../../src/index.js";
import { decide } from "../../src/execution.js";
import type { HistoryEvent } from "../../src/gen/estafet/v1/history.js";
import { decode } from "../../src/payload.js";
import { Cluster } from "../support/cluster.js";
import { World } from "../support/world.js";

const nap = workflow("nap", async (ctx, input: { ms: number }): Promise<string> => {
  await ctx.sleep(input.ms);
  return "woke up";
});

describe("gate 3: timers and restarts", () => {
  let cluster: Cluster;
  beforeAll(async () => {
    cluster = await Cluster.create(3);
  });
  afterAll(async () => {
    await cluster.destroy();
  });

  test("J-4 M-07 timers that became due while all servers were down fire after a restart", async () => {
    cluster.runWorker({ taskQueue: "nap", workflows: [nap] });
    const start = async (kind: string, i: number, ms: number) =>
      cluster.client.start(nap, { workflowId: `${kind}-${i}`, taskQueue: "nap", input: { ms } });
    const short = await Promise.all(Array.from({ length: 20 }, async (_, i) => start("short", i, 1_500 + 25 * i)));
    const long = await Promise.all(Array.from({ length: 5 }, async (_, i) => start("long", i, 6_000)));
    const count = async (condition: string): Promise<number> => {
      const { rows } = await cluster.db.query<{ n: number }>(`SELECT count(*)::int AS n FROM timers WHERE ${condition}`);
      return rows[0]?.n ?? -1;
    };
    await vi.waitFor(async () => expect(await count("true")).toBe(25), { timeout: 10_000 });
    await Promise.all(cluster.servers.map((s) => s.kill()));
    expect(await count("status = 'pending' AND fire_at > now()"), "the servers died before any timer was due").toBe(25);

    await vi.waitFor(async () => expect(await count("fire_at < now()")).toBe(20), { timeout: 10_000 });
    expect(await count("status = 'pending'"), "nothing fires while no server is running").toBe(25);
    const { rows: restart } = await cluster.db.query<{ now: Date }>("SELECT now()");
    await Promise.all([0, 1, 2].map(async (i) => cluster.startServer(i)));

    for (const run of [...short, ...long]) expect(await run.result({ timeoutMs: 20_000 })).toBe("woke up");
    const { rows } = await cluster.db.query<{ workflow_id: string; early: boolean; late_ms: number; after: boolean }>(
      `SELECT r.workflow_id, e.created_at < t.fire_at AS early, e.created_at > $1 AS after,
              extract(epoch FROM e.created_at - t.fire_at)::float8 * 1000 AS late_ms
         FROM timers t JOIN runs r ON r.id = t.run_id
         JOIN history_events e ON e.run_id = t.run_id AND e.type = 'TimerFired'`,
      [restart[0]?.now],
    );
    expect(rows).toHaveLength(25); // each one exactly once
    for (const row of rows) expect(row, "no timer fires early").toMatchObject({ early: false, after: true });
    for (const row of rows.filter((r) => r.workflow_id.startsWith("long"))) expect(row.late_ms).toBeLessThan(2_000);
  });
});

describe("signals", () => {
  let cluster: Cluster;
  beforeAll(async () => {
    cluster = await Cluster.create(3);
  });
  afterAll(async () => {
    await cluster.destroy();
  });

  const paid = signal<number>("paid");
  const race = workflow("race", async (ctx, input: { timeoutMs: number }): Promise<string> => {
    const payment = await ctx.waitForSignal(paid, { timeout: input.timeoutMs });
    return payment === undefined ? "the timer won" : "the signal won";
  });

  /** What the code decides if the last round of a closed run is taken away and played again. */
  async function decideAgain(runId: string, history: HistoryEvent[]): Promise<string> {
    const boundary = history.findLastIndex((e) => e.attributes?.$case === "workflowTaskCompleted");
    const { commands } = await decide(race, { runId, workflowId: "race" }, history.slice(0, boundary), 0);
    const last = commands.at(-1)?.command;
    return last?.$case === "completeRun" ? (decode(last.value.result) as string) : "something else";
  }

  test("gate 3: M-08 whoever comes first in the history wins, on the server and on 1,000 replays", async () => {
    // The first worker only starts the timers. Then signals and timers race while no worker is there, so most histories
    // contain both before anybody looks at them.
    const stopFirst = cluster.runWorker({ taskQueue: "race", workflows: [race] });
    const runs = await Promise.all(
      Array.from({ length: 60 }, async (_, i) =>
        cluster.client.start(race, { workflowId: `race-${i}`, taskQueue: "race", input: { timeoutMs: 2_500 } }),
      ),
    );
    const pending = async (): Promise<{ run_id: string; ms: number }[]> => {
      const { rows } = await cluster.db.query<{ run_id: string; ms: number }>(
        "SELECT run_id, extract(epoch FROM fire_at - clock_timestamp())::float8 * 1000 AS ms FROM timers",
      );
      return rows;
    };
    await vi.waitFor(async () => expect(await pending()).toHaveLength(60), { timeout: 10_000 });
    await stopFirst();
    const msLeft = new Map((await pending()).map((t) => [t.run_id, t.ms]));
    await Promise.all(
      runs.map(async (run, i) => {
        // From 90 ms before to 87 ms after the timer is due. Timers fire up to 50 ms late, because of the scan interval.
        await sleep(Math.max(0, (msLeft.get(run.runId) ?? 0) + 3 * i - 90));
        await run.signal(paid, i);
      }),
    );
    cluster.runWorker({ taskQueue: "race", workflows: [race] });

    const seen = { "the timer won": 0, "the signal won": 0, both: 0 };
    for (const run of runs) {
      const result = (await run.result({ timeoutMs: 20_000 })) as "the timer won" | "the signal won";
      const history = await run.history();
      const kinds = history.map((e) => e.attributes?.$case);
      const [timer, message] = [kinds.indexOf("timerFired"), kinds.indexOf("signalReceived")];
      if (timer >= 0 && message >= 0) seen.both++;
      expect(result).toBe(timer >= 0 && (message < 0 || timer < message) ? "the timer won" : "the signal won");
      seen[result]++;
      const replays = new Set<string>();
      for (let i = 0; i < 1_000; i++) replays.add(await decideAgain(run.runId, history));
      expect([...replays]).toEqual([result]);
    }
    console.info(`race: ${JSON.stringify(seen)}`);
    expect(seen["the timer won"]).toBeGreaterThan(0);
    expect(seen["the signal won"]).toBeGreaterThan(0);
    expect(seen.both).toBeGreaterThan(0);
  });

  test("M-08 no confirmed signal is lost while a run closes", async () => {
    /** Ends after 30 ms of silence, and looks once more before it does. */
    const collect = workflow("collect", async (ctx): Promise<number[]> => {
      const got: number[] = [];
      for (;;) {
        const n = (await ctx.waitForSignal(paid, { timeout: "30ms" })) ?? ctx.pollSignal(paid);
        if (n === undefined) return got;
        got.push(n);
      }
    });
    cluster.runWorker({
      taskQueue: "collect",
      workflows: [collect],
      // Leaves time for a signal to arrive between a decision and its commit.
      onStep: async (step) => (step === "workflowTask:decided" ? sleep(30) : undefined),
    });
    const lengths = await Promise.all(
      Array.from({ length: 20 }, async (_, i) => {
        const run = await cluster.client.start(collect, { workflowId: `collect-${i}`, taskQueue: "collect", input: undefined });
        const confirmed: number[] = [];
        for (let n = 1; ; n++) {
          try {
            await run.signal(paid, n);
            confirmed.push(n);
          } catch (error) {
            expect(error).toBeInstanceOf(RunClosedError);
            break;
          }
          // The pauses grow. Sooner or later one is as long as the run needs to close, and before that it is a close race.
          await sleep(30 + 6 * n + Math.random() * 30);
        }
        expect(await run.result({ timeoutMs: 20_000 })).toEqual(confirmed);
        return confirmed.length;
      }),
    );
    const refused = await Promise.all([0, 1, 2].map(async (i) => cluster.metric(i, "estafet_refused_closes_total")));
    const total = refused.reduce((sum, n) => sum + n, 0);
    console.info(`closing: ${lengths.reduce((sum, n) => sum + n, 0)} confirmed signals, ${total} closes refused`);
    expect(total, "signals did arrive while runs were closing").toBeGreaterThan(0);
  });

  test("M-08 a signal that is sent many times through three servers counts once", async () => {
    const once = workflow("once", async (ctx): Promise<number[]> => {
      const got = [await ctx.waitForSignal(paid)];
      for (let more = await ctx.waitForSignal(paid, { timeout: "300ms" }); more; more = ctx.pollSignal(paid)) got.push(more);
      return got;
    });
    cluster.runWorker({ taskQueue: "once", workflows: [once] });
    const run = await cluster.client.start(once, { workflowId: "once", taskQueue: "once", input: undefined });
    const answers = await Promise.all(Array.from({ length: 30 }, async () => run.signal(paid, 7, { signalId: "payment-7" })));
    expect(answers.filter((a) => !a.duplicate)).toHaveLength(1);
    expect(await run.result({ timeoutMs: 20_000 })).toEqual([7]);
    // The sender may not have seen the answer, so a repetition succeeds even now. A new signal does not.
    expect(await run.signal(paid, 7, { signalId: "payment-7" })).toEqual({ runId: run.runId, duplicate: true });
    await expect(run.signal(paid, 8, { signalId: "payment-8" })).rejects.toBeInstanceOf(RunClosedError);
  });

  test("J-1 a start that is repeated with the same requestId finds its run, even after the run has ended", async () => {
    cluster.runWorker({ taskQueue: "start", workflows: [nap] });
    const start = async (requestId?: string) =>
      cluster.client.start(nap, { workflowId: "start", taskQueue: "start", input: { ms: 1 }, ...(requestId && { requestId }) });
    const first = await start("order-1");
    await first.result({ timeoutMs: 20_000 });
    expect((await start("order-1")).runId).toBe(first.runId);
    // Without a requestId, every call is a new request.
    const second = await start();
    expect(second.runId).not.toBe(first.runId);
    await second.result({ timeoutMs: 20_000 });
    expect((await start("order-1")).runId).toBe(first.runId);
  });
});

describe("M-09 cancellation", () => {
  let cluster: Cluster;
  let world: World;
  beforeAll(async () => {
    [cluster, world] = await Promise.all([Cluster.create(2), World.create()]);
  });
  afterAll(async () => {
    await cluster.destroy();
    await world.close();
  });

  const trip = workflow("trip", async (): Promise<void> => {
    throw new Error("runs in the worker process");
  });

  test("M-09 S-04 a running activity is told to stop, and compensations survive the death of their worker", async () => {
    const env = { TASK_QUEUE: "trip", WORLD_URL: world.url };
    const run = await cluster.client.start(trip, { workflowId: "trip", taskQueue: "trip", input: undefined });
    const first = cluster.startWorker("trip.ts", { ...env, DIE_AFTER: "release flight" });
    const steps = (): string[] => world.callsOf(run.runId).map((c) => c.step);
    await vi.waitFor(() => expect(steps()).toContain("drive"), { timeout: 20_000 });

    await run.cancel("the customer called");
    await run.cancel("the customer called"); // a repeated call is fine
    expect(await first.exited, cluster.log()).toEqual({ code: null, signal: "SIGKILL" });
    expect((await run.describe()).status).toBe("running");
    cluster.startWorker("trip.ts", env);

    await expect(run.result({ timeoutMs: 20_000 })).rejects.toBeInstanceOf(RunCancelledError);
    expect(steps()).toEqual([
      "reserve hotel",
      "reserve flight",
      "drive",
      "stopped by CancelledError",
      "release flight",
      "release flight", // the first worker died before it could report this
      "release hotel",
    ]);
    const effects = world.effectsOf(run.runId).map((c) => c.step);
    expect(effects.filter((s) => s.startsWith("release"))).toEqual(["release flight", "release hotel"]);
    const history = (await run.exportHistory()).events;
    expect(history.filter((e) => e.type === "runCancelRequested")).toHaveLength(1);
    expect(history.at(-1)).toMatchObject({ type: "runCancelled", attributes: { reason: "the customer called" } });
    await expect(run.cancel()).resolves.toBeUndefined(); // it has already been done
  });
});
