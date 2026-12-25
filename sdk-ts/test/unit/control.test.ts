import { describe, expect, expectTypeOf, test } from "vitest";

import {
  activity,
  ActivityError,
  CancelledError,
  RunCancelledError,
  RunClosedError,
  RunFailedError,
  signal,
  workflow,
  type WorkflowContext,
} from "../../src/index.js";
import { fake, replayHistory, startTestRun, type RecordedHistory } from "../../src/testing/index.js";

const paid = signal<{ paymentId: string }>("paid");
const nudge = signal("nudge");
const quick = { retry: { maxAttempts: 1 } } as const;
const step = activity("step", quick, async (name: string): Promise<string> => `${name} done`);

const typesOf = (history: RecordedHistory): string[] => history.events.map((e) => e.type);

describe("timers", () => {
  test("S-06 a workflow that sleeps for 30 days is tested without waiting", async () => {
    const reminder = workflow("reminder", async (ctx) => {
      const begin = ctx.now();
      await ctx.sleep("30d");
      return (ctx.now() - begin) / 86_400_000;
    });
    const run = startTestRun(reminder, { input: undefined, activities: [] });
    expect(await run.result()).toBe(30);
    expect(run.now).toEqual(new Date("2026-01-31T00:00:00Z"));
    expect(typesOf(run.history)).toEqual([
      "runStarted",
      "workflowTaskCompleted",
      "timerStarted",
      "timerFired",
      "workflowTaskCompleted",
      "runCompleted",
    ]);
  });

  test("S-06 only one call at a time can move the clock", async () => {
    const run = startTestRun(
      workflow("nap", async (ctx) => ctx.sleep("1h")),
      { input: undefined, activities: [] },
    );
    const first = run.advance("1m");
    await expect(run.advance("1m")).rejects.toThrow("is still running. Wait for it first.");
    await first;
    await run.result();
  });

  test("S-06 the clock can be moved step by step", async () => {
    const run = startTestRun(
      workflow("two naps", async (ctx) => {
        await ctx.sleep("1h");
        await ctx.sleep("1h");
      }),
      { input: undefined, activities: [] },
    );
    await run.advance("90m");
    expect(run.status).toBe("running");
    expect(run.history.events.filter((e) => e.type === "timerFired")).toHaveLength(1);
    await run.advance("29m");
    expect(run.status).toBe("running");
    await run.advance("1m");
    expect(run.status).toBe("completed");
  });
});

describe("signals", () => {
  const waiting = workflow("waiting", async (ctx) => {
    const payment = await ctx.waitForSignal(paid, { timeout: "15m" });
    expectTypeOf(payment).toEqualTypeOf<{ paymentId: string } | undefined>();
    return payment?.paymentId ?? "expired";
  });

  test("a signal ends the wait and cancels the timer", async () => {
    const run = startTestRun(waiting, { input: undefined, activities: [] });
    await run.advance("14m");
    run.signal(paid, { paymentId: "p-1" });
    expect(await run.result()).toBe("p-1");
    expect(typesOf(run.history).slice(3)).toEqual(["signalReceived", "workflowTaskCompleted", "timerCancelled", "runCompleted"]);
  });

  test("without a signal the wait ends with undefined", async () => {
    const run = startTestRun(waiting, { input: undefined, activities: [] });
    expect(await run.result()).toBe("expired");
    expect(run.now).toEqual(new Date("2026-01-01T00:15:00Z"));
  });

  test("signals wait in line until somebody asks for them", async () => {
    const run = startTestRun(
      workflow("collector", async (ctx) => {
        await ctx.sleep("1m");
        const ids = [ctx.pollSignal(paid)?.paymentId];
        for (let i = 0; i < 2; i++) ids.push((await ctx.waitForSignal(paid)).paymentId);
        return [...ids, ctx.pollSignal(paid)?.paymentId ?? "none"];
      }),
      { input: undefined, activities: [] },
    );
    await run.settle();
    for (const paymentId of ["p-1", "p-2"]) run.signal(paid, { paymentId }, { signalId: paymentId });
    run.signal(paid, { paymentId: "again" }, { signalId: "p-1" }); // a duplicate
    await run.advance("2m");
    expect(run.waitingFor).toEqual(["signal paid"]);
    run.signal(paid, { paymentId: "p-3" });
    expect(await run.result()).toEqual(["p-1", "p-2", "p-3", "none"]);
  });

  test.each([true, false])("callers are served in the order of their calls (they wait first: %s)", async (waitFirst) => {
    const run = startTestRun(
      workflow("pair", async (ctx) => {
        const [a, b] = await ctx.all([ctx.waitForSignal(paid), ctx.waitForSignal(paid)]);
        return [a.paymentId, b.paymentId];
      }),
      { input: undefined, activities: [] },
    );
    if (waitFirst) await run.settle();
    run.signal(paid, { paymentId: "first" });
    if (waitFirst) await run.settle();
    run.signal(paid, { paymentId: "second" });
    expect(await run.result()).toEqual(["first", "second"]);
  });

  test("a signal without data gives true, so it cannot be confused with a timeout", async () => {
    const run = startTestRun(
      workflow("nudged", async (ctx) => {
        const answer = await ctx.waitForSignal(nudge, { timeout: "1m" });
        expectTypeOf(answer).toEqualTypeOf<true | undefined>();
        return answer ?? "timeout";
      }),
      { input: undefined, activities: [] },
    );
    run.signal(nudge);
    expect(await run.result()).toBe(true);
  });

  test("a run that waits for the test says so", async () => {
    const run = startTestRun(
      workflow("stuck", async (ctx) => ctx.waitForSignal(paid)),
      { input: undefined, activities: [] },
    );
    await expect(run.result()).rejects.toThrow("It is waiting for: signal paid");
  });

  test("the payload is checked by the compiler", () => {
    // @ts-expect-error a Date does not survive JSON
    signal<{ at: Date }>("bad");
    // @ts-expect-error undefined means that no signal has arrived
    signal<string | undefined>("bad");
    const run = startTestRun(waiting, { input: undefined, activities: [] });
    // @ts-expect-error the payload is missing
    run.signal(paid);
    // @ts-expect-error wrong payload
    run.signal(paid, { id: 1 });
  });
});

describe("activities in a test run", () => {
  test("S-06 retries follow the policy, and the time between them is skipped", async () => {
    const seen: string[] = [];
    const flaky = activity(
      "flaky",
      { retry: { initialInterval: "10s", maxAttempts: 4 } },
      async (_: null): Promise<string> => "",
    );
    const run = startTestRun(
      workflow("w", async (ctx) => ctx.activity(flaky, null)),
      {
        input: undefined,
        activities: [
          fake(flaky, (_, ctx) => {
            seen.push(`${ctx.attempt} at ${run.now.toISOString().slice(14, 19)} with ${JSON.stringify(ctx.lastHeartbeat)}`);
            ctx.heartbeat(ctx.attempt);
            if (ctx.attempt < 4) throw new Error("not yet");
            return "ok";
          }),
        ],
      },
    );
    expect(await run.result()).toBe("ok");
    expect(seen).toEqual(["1 at 00:00 with undefined", "2 at 00:10 with 1", "3 at 00:30 with 2", "4 at 01:10 with 3"]);
  });

  test("a signal is handled while an activity is running", async () => {
    const forever = activity("forever", quick, async (_: null): Promise<void> => new Promise(() => undefined));
    const run = startTestRun(
      workflow("impatient", async (ctx) => {
        void ctx.activity(forever, null);
        return (await ctx.waitForSignal(paid)).paymentId;
      }),
      { input: undefined, activities: [forever] },
    );
    const result = run.result();
    await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
    run.signal(paid, { paymentId: "p-1" });
    expect(await result).toBe("p-1");
  });

  test("an activity that is missing in the test is reported", async () => {
    const run = startTestRun(
      workflow("w", async (ctx) => ctx.activity(step, "a")),
      { input: undefined, activities: [] },
    );
    await expect(run.result()).rejects.toThrow('Activity "step" is not in the list of activities');
  });
});

describe("sagas", () => {
  /** Runs three steps, then fails, then compensates. */
  const travel = workflow("travel", async (ctx) => {
    const saga = ctx.saga();
    const undo = activity("undo", quick, async (_: string): Promise<void> => undefined);
    try {
      for (const name of ["hotel", "flight", "car"]) {
        await ctx.activity(step, name);
        saga.add(() => ctx.activity(undo, name));
      }
      throw new ActivityError("no driver", { type: "NoDriver" });
    } catch (error) {
      await saga.compensate();
      throw error;
    }
  });

  const undone: string[] = [];
  const undo = (failing: string[] = []): ReturnType<typeof activity<string, void>> =>
    activity("undo", quick, async (name: string): Promise<void> => {
      undone.push(name);
      if (failing.includes(name)) throw new Error(`${name} cannot be undone`);
    });

  test("S-04 compensations run from the last step to the first", async () => {
    undone.length = 0;
    const run = startTestRun(travel, { input: undefined, activities: [step, undo()] });
    await expect(run.result()).rejects.toMatchObject({ name: "RunFailedError", type: "NoDriver", message: "no driver" });
    expect(undone).toEqual(["car", "flight", "hotel"]);
  });

  test("S-04 a compensation that fails does not stop the others, and is reported", async () => {
    undone.length = 0;
    const run = startTestRun(travel, { input: undefined, activities: [step, undo(["car", "hotel"])] });
    await expect(run.result()).rejects.toMatchObject({
      type: "CompensationError",
      message: "2 compensations failed: car cannot be undone; hotel cannot be undone",
    });
    expect(undone).toEqual(["car", "flight", "hotel"]);
  });

  test("S-04 a second call does not repeat compensations", async () => {
    undone.length = 0;
    const twice = workflow("twice", async (ctx) => {
      const saga = ctx.saga();
      const u = undo();
      saga.add(() => ctx.activity(u, "a"));
      await saga.compensate();
      saga.add(() => ctx.activity(u, "b"));
      await saga.compensate();
    });
    await startTestRun(twice, { input: undefined, activities: [undo()] }).result();
    expect(undone).toEqual(["a", "b"]);
  });
});

describe("cancellation", () => {
  const log: string[] = [];
  const note = activity("note", quick, async (text: string): Promise<void> => void log.push(text));
  const compensating = (body: (ctx: WorkflowContext) => Promise<unknown>) =>
    workflow("cancellable", async (ctx) => {
      const saga = ctx.saga();
      saga.add(() => ctx.activity(note, "compensated"));
      try {
        await body(ctx);
      } catch (error) {
        if (error instanceof CancelledError) await saga.compensate();
        throw error;
      }
    });

  test.each([
    ["a timer", (ctx: WorkflowContext) => ctx.sleep("1h")],
    ["a signal", (ctx: WorkflowContext) => ctx.waitForSignal(paid)],
    ["a signal with a timeout", (ctx: WorkflowContext) => ctx.waitForSignal(paid, { timeout: "1h" })],
  ])("M-09 waiting for %s ends at once, and compensations still run", async (_, body) => {
    log.length = 0;
    const run = startTestRun(compensating(body), { input: undefined, activities: [note] });
    await run.advance("1m");
    run.cancel("changed my mind");
    await expect(run.result()).rejects.toBeInstanceOf(RunCancelledError);
    expect(run.now).toEqual(new Date("2026-01-01T00:01:00Z"));
    expect(log).toEqual(["compensated"]);
    expect(run.history.events.at(-1)).toMatchObject({ type: "runCancelled", attributes: { reason: "changed my mind" } });
  });

  test("M-09 the result of a running activity is not lost", async () => {
    log.length = 0;
    let finish: (seat: string) => void = () => undefined;
    const reserve = activity("reserve", quick, async (_: null): Promise<string> => new Promise((resolve) => (finish = resolve)));
    const booking = workflow("booking", async (ctx) => {
      const saga = ctx.saga();
      try {
        const seat = await ctx.activity(reserve, null);
        saga.add(() => ctx.activity(note, `released ${seat}`));
        await ctx.activity(note, "never happens");
      } catch (error) {
        await saga.compensate();
        throw error;
      }
    });
    const run = startTestRun(booking, { input: undefined, activities: [reserve, note] });
    const end = run.result().catch((error: unknown) => error);
    await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
    run.cancel();
    finish("seat-7");
    expect(await end).toBeInstanceOf(RunCancelledError);
    expect(log).toEqual(["released seat-7"]);
  });

  test("M-09 a shield protects its steps, and the cancellation comes after it", async () => {
    log.length = 0;
    const run = startTestRun(
      compensating(async (ctx) => {
        await ctx.shield(async () => {
          await ctx.sleep("1h");
          await ctx.activity(note, "protected");
        });
        await ctx.activity(note, "never happens");
      }),
      { input: undefined, activities: [note] },
    );
    await run.advance("1m");
    run.cancel();
    await expect(run.result()).rejects.toBeInstanceOf(RunCancelledError);
    expect(log).toEqual(["protected", "compensated"]);
  });

  test("M-09 a run whose compensation fails ends as failed, not as cancelled", async () => {
    const broken = fake(note, () => {
      throw new Error("the refund was refused");
    });
    const run = startTestRun(
      compensating((ctx) => ctx.sleep("1h")),
      { input: undefined, activities: [broken] },
    );
    await run.settle();
    run.cancel();
    const error = await run.result().catch((e: unknown) => e);
    expect(error).toBeInstanceOf(RunFailedError);
    expect(error).toMatchObject({ type: "CompensationError", message: "A compensation failed: the refund was refused" });
  });

  test("M-09 a loop that ignores the cancellation is reported and does not block the worker", async () => {
    const run = startTestRun(
      workflow("endless", async (ctx) => {
        for (;;) await ctx.sleep("1m").catch(() => undefined);
      }),
      { input: undefined, activities: [] },
    );
    await run.settle();
    run.cancel();
    await expect(run.settle()).rejects.toThrow('Workflow "endless" was cancelled, but it goes on in a loop.');
    expect(run.status).toBe("running");
  });

  test("M-09 the workflow learns why a cancelled activity had failed before", async () => {
    const flaky = activity("flaky", { retry: { initialInterval: "1h" } }, async (_: null): Promise<void> => {
      throw new ActivityError("no answer", { type: "Timeout" });
    });
    const causes: unknown[] = [];
    const run = startTestRun(
      workflow("curious", async (ctx) => {
        await ctx.activity(flaky, null).catch((error: unknown) => {
          causes.push((error as Error).cause);
          throw error;
        });
      }),
      { input: undefined, activities: [flaky] },
    );
    await run.settle();
    run.cancel();
    await expect(run.result()).rejects.toBeInstanceOf(RunCancelledError);
    expect(causes).toHaveLength(1);
    expect(causes[0]).toMatchObject({ name: "ActivityError", type: "Timeout", message: "no answer", activity: "flaky" });
  });

  test("a closed run accepts no signals and no cancellation, but repeated signals are fine", async () => {
    const run = startTestRun(
      workflow("short", async (ctx) => (await ctx.waitForSignal(paid)).paymentId),
      { input: undefined, activities: [] },
    );
    run.signal(paid, { paymentId: "p-1" }, { signalId: "p-1" });
    await run.result();
    run.signal(paid, { paymentId: "p-1" }, { signalId: "p-1" });
    expect(() => run.signal(paid, { paymentId: "p-2" }, { signalId: "p-2" })).toThrow(RunClosedError);
    expect(() => run.cancel()).toThrow(RunClosedError);
  });

  test("M-09 a run that is already done with its work may complete", async () => {
    const run = startTestRun(
      workflow("stubborn", async (ctx) => {
        await ctx.sleep("1h").catch(() => undefined);
        return "done anyway";
      }),
      { input: undefined, activities: [] },
    );
    await run.settle();
    run.cancel();
    expect(await run.result()).toBe("done anyway");
  });
});

describe("replaying a history file", () => {
  const order = workflow("order", async (ctx, item: string) => {
    await ctx.activity(step, item);
    const payment = await ctx.waitForSignal(paid, { timeout: "15m" });
    return [payment?.paymentId ?? null, ctx.random() < 1, ctx.uuid().length];
  });
  const record = async (): Promise<string> => {
    const run = startTestRun(order, { input: "bus", activities: [step] });
    await run.settle();
    run.signal(paid, { paymentId: "p-1" });
    await run.result();
    return JSON.stringify(run.history);
  };

  test("S-06 the same code fits", async () => {
    await replayHistory(order, await record());
  });

  test("S-06 a change that would stop open runs is found", async () => {
    const text = await record();
    const changed = workflow("order", async (ctx, item: string) => {
      await ctx.sleep("1s");
      await ctx.activity(step, item);
    });
    await expect(replayHistory(changed, text)).rejects.toThrow(
      'at event 3: the history has "run activity 1 (step)", the code now does "start timer 1"',
    );
  });
});
