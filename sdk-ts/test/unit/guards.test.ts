import { beforeAll, describe, expect, test } from "vitest";

import { DeterminismError, workflow } from "../../src/index.js";
import { installGuards } from "../../src/guards.js";
import { HistoryBuilder, kinds } from "../support/history.js";

beforeAll(installGuards);

describe("S-02 functions that are not deterministic", () => {
  const cases: [name: string, call: () => unknown, advice: string][] = [
    ["Date.now()", () => Date.now(), "Use ctx.now()."],
    ["new Date()", () => new Date(), "Use new Date(ctx.now())."],
    ["Date()", () => Date(), "Use ctx.now()."],
    ["performance.now()", () => performance.now(), "Use ctx.now()."],
    ["Math.random()", () => Math.random(), "Use ctx.random()."],
    ["crypto.randomUUID()", () => crypto.randomUUID(), "Use ctx.uuid()."],
    ["crypto.getRandomValues()", () => crypto.getRandomValues(new Uint8Array(1)), "Use ctx.random()"],
    ["setTimeout()", () => setTimeout(() => undefined, 1), "Use ctx.sleep()."],
    ["setInterval()", () => setInterval(() => undefined, 1), "ctx.sleep()"],
    ["setImmediate()", () => setImmediate(() => undefined), "does not need it"],
    ["fetch()", () => fetch("http://localhost"), "from an activity"],
  ];

  test.each(cases)("%s fails the workflow task with advice", async (name, call, advice) => {
    const definition = workflow("bad", async () => {
      call();
    });
    const error: unknown = await new HistoryBuilder().replay(definition).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(DeterminismError);
    expect((error as Error).message).toContain(name);
    expect((error as Error).message).toContain(advice);
  });

  test("the workflow task fails even if the workflow catches the error", async () => {
    const definition = workflow("swallows", async () => {
      try {
        Math.random();
      } catch {
        // A catch block must not turn a programming mistake into a normal result.
      }
      return "fine";
    });
    await expect(new HistoryBuilder().replay(definition)).rejects.toBeInstanceOf(DeterminismError);
  });

  test("are still caught after an await", async () => {
    const definition = workflow("later", async () => {
      await Promise.resolve();
      await Promise.all([Promise.resolve(), (async () => void Date.now())()]);
    });
    await expect(new HistoryBuilder().replay(definition)).rejects.toBeInstanceOf(DeterminismError);
  });

  test("dates with a fixed value are allowed", async () => {
    const definition = workflow("dates", async (ctx) => {
      const date = new Date(ctx.now());
      return [date.getTime() === ctx.now(), date instanceof Date, new Date("2026-01-01T00:00:00Z").getUTCFullYear()];
    });
    expect(kinds(await new HistoryBuilder().replay(definition))).toEqual(["completeRun"]);
  });

  test("work as usual outside of workflows", async () => {
    expect(Math.abs(Date.now() - new Date().getTime())).toBeLessThan(1000);
    expect(new Date()).toBeInstanceOf(Date);
    expect(typeof Date()).toBe("string");
    expect(crypto.randomUUID()).toHaveLength(36);
    expect(Math.random()).toBeLessThan(1);
    await new Promise((resolve) => setTimeout(resolve, 1));
  });
});
