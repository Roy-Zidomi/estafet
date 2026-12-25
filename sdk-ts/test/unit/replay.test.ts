import { describe, expect, test } from "vitest";

import { activity, ActivityError, NondeterminismError, workflow } from "../../src/index.js";
import { decode } from "../../src/payload.js";
import { HistoryBuilder, kinds, onlyCommand } from "../support/history.js";

const a = activity("a", async (n: number): Promise<number> => n);
const b = activity("b", async (): Promise<string> => "b");

/** The result of a history that ends with the decision to complete the run. */
async function resultOf(history: HistoryBuilder, definition: Parameters<HistoryBuilder["replay"]>[0]): Promise<unknown> {
  const { result } = onlyCommand(await history.replay(definition), "completeRun");
  return decode(result);
}

describe("replay", () => {
  const twoSteps = workflow("twoSteps", async (ctx, input: { n: number }) => {
    const first = await ctx.activity(a, input.n);
    const second = await ctx.activity(b);
    return `${first}-${second}`;
  });

  test("continues at the first step that is not in the history", async () => {
    const history = new HistoryBuilder({ n: 1 });
    expect(onlyCommand(await history.replay(twoSteps), "scheduleActivity")).toMatchObject({ activityId: 1, activityType: "a" });

    history.round().scheduled(1, "a");
    expect(kinds(await history.replay(twoSteps))).toEqual([]);

    history.completed(1, 5);
    expect(onlyCommand(await history.replay(twoSteps), "scheduleActivity")).toMatchObject({ activityId: 2, activityType: "b" });

    history.round().scheduled(2, "b").completed(2, "x");
    expect(await resultOf(history, twoSteps)).toBe("5-x");
  });

  test("a failed activity becomes an ActivityError with the original type", async () => {
    const definition = workflow("catches", async (ctx) => {
      try {
        await ctx.activity(b);
        return "no error";
      } catch (error) {
        if (!(error instanceof ActivityError)) throw error;
        return [error.type, error.message, error.activity, error.attempts, error.details];
      }
    });
    const history = new HistoryBuilder().round().scheduled(1, "b");
    history.failed(1, { type: "SeatTaken", message: "seat 4A is taken", details: Buffer.from('{"seat":"4A"}') });
    expect(await resultOf(history, definition)).toEqual(["SeatTaken", "seat 4A is taken", "b", 1, { seat: "4A" }]);
  });

  test("an error that the workflow does not catch fails the run", async () => {
    const definition = workflow("throws", async (): Promise<void> => {
      throw new RangeError("out of range");
    });
    expect(onlyCommand(await new HistoryBuilder().replay(definition), "failRun")).toMatchObject({
      failure: { type: "RangeError", message: "out of range" },
    });
  });

  test("steps can run at the same time, and results arrive in any order", async () => {
    const definition = workflow("parallel", async (ctx) => ctx.all([ctx.activity(a, 1), ctx.activity(b), ctx.activity(a, 3)]));
    const history = new HistoryBuilder();
    expect(kinds(await history.replay(definition))).toEqual(["scheduleActivity", "scheduleActivity", "scheduleActivity"]);
    history.round().scheduled(1, "a").scheduled(2, "b").scheduled(3, "a").completed(3, 30).completed(1, 10);
    expect(kinds(await history.replay(definition))).toEqual([]);
    history.completed(2, "x");
    expect(await resultOf(history, definition)).toEqual([10, "x", 30]);
  });

  test("ctx.all waits for the other steps before it reports an error", async () => {
    const definition = workflow("parallel", async (ctx) => ctx.all([ctx.activity(a, 1), ctx.activity(b)]));
    const history = new HistoryBuilder().round().scheduled(1, "a").scheduled(2, "b").failed(1, { type: "Broken" });
    expect(kinds(await history.replay(definition))).toEqual([]);
    history.completed(2, "x");
    expect(onlyCommand(await history.replay(definition), "failRun")).toMatchObject({ failure: { type: "Broken" } });
  });

  test("an event that arrived during a decision belongs to the next round", async () => {
    // Two activities. The result of the second one arrived while the worker was reacting to the first one.
    const definition = workflow("reacts", async (ctx) => {
      const log: string[] = [];
      const first = ctx.activity(a, 1).then(async () => {
        log.push("a done");
        await ctx.activity(a, 2);
        log.push("follow-up done");
      });
      const second = ctx.activity(b).then(() => log.push("b done"));
      await ctx.all([first, second]);
      return log;
    });
    const history = new HistoryBuilder().round().scheduled(1, "a").scheduled(2, "b");
    history.completed(1, 1); // event 5
    history.completed(2, "x"); // event 6, not seen by the round that follows
    history.round(5).scheduled(3, "a").completed(3, 2);
    expect(await resultOf(history, definition)).toEqual(["a done", "b done", "follow-up done"]);
  });
});

describe("S-02 time, random numbers and UUIDs", () => {
  const definition = workflow("values", async (ctx) => {
    const before = [ctx.now(), ctx.random(), ctx.uuid()];
    await ctx.activity(b);
    return [...before, ctx.now(), ctx.random(), ctx.uuid()];
  });

  test("have the same value on every replay", async () => {
    const history = new HistoryBuilder().round().scheduled(1, "b").completed(1, "x");
    const [first, ...others] = await Promise.all(Array.from({ length: 100 }, () => resultOf(history, definition)));
    for (const other of others) expect(other).toEqual(first);
    const [now1, random1, uuid1, now2, random2, uuid2] = first as [number, number, string, number, number, string];
    expect(now1).toBe(Date.UTC(2026, 0, 1, 0, 0, 2)); // the start of round 1, as recorded in event 2
    expect(now2).toBeGreaterThan(now1);
    for (const n of [random1, random2]) expect(n >= 0 && n < 1).toBe(true);
    expect(random1).not.toBe(random2);
    for (const id of [uuid1, uuid2]) expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(uuid1).not.toBe(uuid2);
  });
});

describe("S-03 code that does not match the history", () => {
  const history = () =>
    new HistoryBuilder().round().scheduled(1, "a").completed(1, 1).round().scheduled(2, "b").completed(2, "x");

  async function mismatch(definition: Parameters<HistoryBuilder["replay"]>[0], h = history()): Promise<NondeterminismError> {
    const error: unknown = await h.replay(definition).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(error).toBeInstanceOf(NondeterminismError);
    return error as NondeterminismError;
  }

  test("a different activity", async () => {
    const error = await mismatch(
      workflow("changed", async (ctx) => {
        await ctx.activity(a, 1);
        await ctx.activity(a, 2);
      }),
    );
    expect(error).toMatchObject({ eventId: 6, expected: "run activity 2 (b)", found: "run activity 2 (a)" });
    expect(error.message).toContain('at event 6: the history has "run activity 2 (b)", the code now does "run activity 2 (a)"');
  });

  test("a removed step", async () => {
    const error = await mismatch(
      workflow("shorter", async (ctx) => {
        await ctx.activity(a, 1);
      }),
    );
    expect(error).toMatchObject({ eventId: 6, expected: "run activity 2 (b)", found: "complete the run" });
  });

  test("an added step", async () => {
    const error = await mismatch(
      workflow("longer", async (ctx) => {
        await ctx.all([ctx.activity(a, 1), ctx.activity(a, 2)]);
        await ctx.activity(b);
      }),
    );
    expect(error).toMatchObject({ eventId: 4, expected: "wait", found: "run activity 2 (a)" });
  });

  test("code that hangs before it reaches a recorded step", async () => {
    const definition = workflow("hangs-later", async (ctx) => {
      await ctx.activity(a, 1);
      await new Promise<never>(() => undefined);
    });
    await expect(history().replay(definition)).rejects.toThrow(/waiting for something that Estafet does not control/);
  });

  test("code that waits for something else than ctx", async () => {
    const definition = workflow("hangs", async () => {
      await new Promise<never>(() => undefined);
    });
    await expect(new HistoryBuilder().replay(definition)).rejects.toThrow(/waiting for something that Estafet does not control/);
  });

  test("a damaged history", async () => {
    const h = history();
    h.events.splice(2, 1);
    await expect(h.replay(workflow("any", async (ctx) => ctx.activity(b)))).rejects.toThrow("expected event 3, found 4");
  });
});
