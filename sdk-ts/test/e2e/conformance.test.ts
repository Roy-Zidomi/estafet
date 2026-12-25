import { setTimeout as sleep } from "node:timers/promises";

import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";

import type { AnyWorkflow } from "../../src/define.js";
import { activity, ActivityError, CancelledError, signal, workflow } from "../../src/index.js";
import { replayHistory, startTestRun, type RecordedHistory } from "../../src/testing/index.js";
import { Cluster } from "../support/cluster.js";

const quick = { retry: { initialInterval: "10ms", maxAttempts: 3 } } as const;
const paid = signal<{ id: string }>("paid");
const nudge = signal("nudge");

const echo = activity("echo", quick, async (text: string): Promise<string> => text);
const flaky = activity("flaky", quick, async (_: null, ctx): Promise<number> => {
  if (ctx.attempt < 3) throw new Error("not yet");
  return ctx.attempt;
});
const refuse = activity("refuse", quick, async (_: null): Promise<void> => {
  throw new ActivityError("no seats", { type: "SoldOut", retryable: false, details: { left: 0 } });
});
/**
 * The runs whose activity may stop. A cancellation reaches the workflow and the activity at the same time, and either of them
 * can be faster. Both orders are correct, but a comparison needs the same one on both sides.
 */
const mayStop = new Set<string>();
const untilStopped = activity("untilStopped", { ...quick, heartbeat: "300ms" }, async (_: null, ctx): Promise<void> => {
  while (!ctx.signal.aborted || !mayStop.has(ctx.runId)) {
    ctx.heartbeat();
    await sleep(20);
  }
  throw ctx.signal.reason;
});
const activities = [echo, flaky, refuse, untilStopped];

/** One step at a time, so that both sides must produce the same events in the same order. */
const tour = workflow("tour", async (ctx, name: string) => {
  const log: unknown[] = [await ctx.activity(echo, name), await ctx.activity(flaky, null)];
  log.push(await ctx.activity(refuse, null).catch((e: unknown) => (e instanceof ActivityError ? [e.type, e.details] : e)));
  await ctx.sleep("30ms");
  log.push(await ctx.waitForSignal(paid, { timeout: "1h" }), await ctx.waitForSignal(nudge));
  log.push((await ctx.waitForSignal(paid, { timeout: "30ms" })) ?? "nothing");
  log.push(...(await ctx.all([ctx.activity(echo, "a")])));
  return log;
});

const failing = workflow("failing", async (ctx) => {
  await ctx.activity(refuse, null);
});

const cancelled = workflow("cancelled", async (ctx) => {
  const saga = ctx.saga();
  saga.add(() => ctx.activity(echo, "undone"));
  try {
    await ctx.activity(untilStopped, null);
  } catch (error) {
    if (error instanceof CancelledError) await saga.compensate();
    throw error;
  }
});

const cancelledWait = workflow("cancelledWait", async (ctx) => {
  await ctx.waitForSignal(paid, { timeout: "1h" });
});

/** The same handle for a run on a real server and a run in memory. */
interface Driver {
  runId: string;
  history(): Promise<RecordedHistory>;
  signal: { paid(id: string): Promise<unknown>; nudge(): Promise<unknown> };
  cancel(): Promise<unknown>;
  /** Waits until this type of event has happened so many times. */
  until(type: string, times: number): Promise<void>;
  end(): Promise<void>;
}

/** What must be the same. Times, ids of runs and workers, stack traces and defaults of the server may differ. */
function essence(history: RecordedHistory): unknown[] {
  const keep = [
    ...["activityId", "activityType", "scheduledEventId", "attempt", "input", "result", "shielded"],
    ...["timerId", "durationMs", "startedEventId", "signalName", "signalId", "payload", "reason", "lastSeenEventId"],
  ];
  return history.events.map(({ eventId, type, attributes }) => {
    const { failure, lastFailure } = attributes as Record<string, { type: string; message: string } | undefined>;
    return [
      eventId,
      type,
      Object.fromEntries(keep.filter((k) => k in attributes).map((k) => [k, attributes[k]])),
      ...[failure, lastFailure].map((f) => f && [f.type, f.message]),
    ];
  });
}

describe("S-06 a run in memory behaves like a run on a server", () => {
  let cluster: Cluster;
  beforeAll(async () => {
    cluster = await Cluster.create();
    cluster.runWorker({ taskQueue: "main", workflows: [tour, failing, cancelled, cancelledWait], activities });
  });
  afterAll(async () => {
    await cluster.destroy();
  });

  async function onServer(definition: AnyWorkflow, input: unknown): Promise<Driver> {
    const run = await cluster.client.start(definition, { workflowId: definition.name, taskQueue: "main", input });
    return {
      runId: run.runId,
      history: async () => run.exportHistory(),
      signal: {
        paid: async (id) => run.signal(paid, { id }, { signalId: id }),
        nudge: async () => run.signal(nudge, true, { signalId: "nudge" }),
      },
      cancel: async () => run.cancel("stop"),
      until: async (type, times) => {
        const occurred = async (): Promise<void> => {
          const { events } = await run.exportHistory();
          expect(events.filter((e) => e.type === type)).toHaveLength(times);
        };
        await vi.waitFor(occurred, { timeout: 10_000 });
      },
      end: async () => {
        await run.result({ timeoutMs: 20_000 }).catch(() => undefined);
      },
    };
  }

  function inMemory(definition: AnyWorkflow, input: unknown): Driver {
    const run = startTestRun(definition, { input, activities });
    let step: Promise<void> | undefined;
    return {
      runId: run.runId,
      history: async () => Promise.resolve(run.history),
      signal: {
        paid: async (id) => {
          run.signal(paid, { id }, { signalId: id });
          return Promise.resolve();
        },
        nudge: async () => {
          run.signal(nudge, true, { signalId: "nudge" });
          return Promise.resolve();
        },
      },
      cancel: async () => {
        run.cancel("stop");
        return Promise.resolve();
      },
      until: async (type, times) => {
        const occurred = (): boolean => run.history.events.filter((e) => e.type === type).length === times;
        for (let i = 0; i < 1_000 && !occurred(); i++) {
          // An activity may run until the test does something, so do not wait for the end of this step.
          step ??= run.advance("1ms").finally(() => (step = undefined));
          await sleep(1);
        }
        expect(occurred()).toBe(true);
      },
      end: async () => {
        await step;
        await run.result().catch(() => undefined);
      },
    };
  }

  test.each<{
    name: string;
    definition: AnyWorkflow;
    input?: unknown;
    play: (d: Driver) => Promise<void>;
  }>([
    {
      name: "activities, retries, timers and signals",
      definition: tour,
      input: "hello",
      play: async (d) => {
        await d.until("timerStarted", 2);
        await d.signal.paid("p-1");
        await d.until("timerCancelled", 1);
        await d.signal.nudge();
      },
    },
    { name: "a failing run", definition: failing, play: async () => Promise.resolve() },
    {
      name: "cancelling a running activity",
      definition: cancelled,
      play: async (d) => {
        await d.until("activityScheduled", 1);
        await sleep(100); // it is running now
        await d.cancel();
        await d.until("workflowTaskCompleted", 2); // the workflow knows
        mayStop.add(d.runId);
      },
    },
    {
      name: "cancelling a wait",
      definition: cancelledWait,
      play: async (d) => {
        await d.until("timerStarted", 1);
        await d.cancel();
      },
    },
  ])("S-06 $name: the same history", async ({ definition, input, play }) => {
    const [real, memory] = await Promise.all(
      [await onServer(definition, input), inMemory(definition, input)].map(async (driver) => {
        await play(driver);
        await driver.end();
        return driver.history();
      }),
    );
    if (!real || !memory) throw new Error("a history is missing");
    expect(real.events.at(-1)?.type, cluster.log()).toMatch(/^run(Completed|Failed|Cancelled)$/);
    expect(essence(memory)).toEqual(essence(real));
    // Both histories survive a file, and the code still fits.
    for (const history of [real, memory]) await replayHistory(definition, JSON.stringify(history));
  });

  test("S-06 a history from a real server finds a change that would stop open runs", async () => {
    const run = cluster.client.workflow("tour");
    const changed = workflow("tour", async (ctx, name: string) => {
      await ctx.activity(flaky, null);
      await ctx.activity(echo, name);
    });
    await expect(replayHistory(changed, await run.exportHistory())).rejects.toThrow(
      'at event 3: the history has "run activity 1 (echo)", the code now does "run activity 1 (flaky)"',
    );
  });
});
