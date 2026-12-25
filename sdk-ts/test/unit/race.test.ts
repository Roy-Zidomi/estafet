import { describe, expect, test } from "vitest";

import { activity, signal, workflow } from "../../src/index.js";
import { decode, encode } from "../../src/payload.js";
import { HistoryBuilder, kinds, onlyCommand } from "../support/history.js";

const paid = signal<string>("paid");
const release = activity("release", async (): Promise<void> => undefined);

/** Waits for a payment for 15 minutes. If none has come, it releases the seat and looks once more. */
const order = workflow("order", async (ctx) => {
  const inTime = await ctx.waitForSignal(paid, { timeout: "15m" });
  if (inTime !== undefined) return `paid ${inTime}`;
  await ctx.activity(release);
  return `expired, late payment: ${ctx.pollSignal(paid) ?? "none"}`;
});

const waiting = (): HistoryBuilder =>
  new HistoryBuilder().round().add("timerStarted", { timerId: 1, durationMs: 900_000, fireAt: new Date() });
const payment = (h: HistoryBuilder): HistoryBuilder =>
  h.add("signalReceived", { signalName: "paid", signalId: "p-1", payload: encode("p-1", "payload") });
const timeout = (h: HistoryBuilder): HistoryBuilder => h.add("timerFired", { timerId: 1, startedEventId: 3 });

/** Replays a history many times and returns the distinct decisions. */
async function decisionsOf(history: HistoryBuilder, times: number): Promise<string[]> {
  const distinct = new Set<string>();
  for (let i = 0; i < times; i++) distinct.add(JSON.stringify((await history.replay(order)).commands));
  return [...distinct];
}

describe("gate 3: the race between a signal and a timer is decided by the order of the events", () => {
  test("J-2 the signal came first: the same decision on 1,000 replays", async () => {
    // Both events are there before the worker looks, so only their order can tell who has won.
    const history = timeout(payment(waiting()));
    expect(await decisionsOf(history, 1_000)).toHaveLength(1);

    const result = await history.replay(order);
    expect(kinds(result)).toEqual(["cancelTimer", "completeRun"]);
    const last = result.commands[1]?.command;
    expect(last?.$case === "completeRun" && decode(last.value.result)).toBe("paid p-1");
  });

  test("J-2 the timer came first: the same decision on 1,000 replays, and the late signal is still there", async () => {
    const history = payment(timeout(waiting()));
    expect(await decisionsOf(history, 1_000)).toHaveLength(1);
    expect(onlyCommand(await history.replay(order), "scheduleActivity")).toMatchObject({ activityType: "release" });

    history.round().scheduled(1, "release").completed(1);
    expect(await decisionsOf(history, 1_000)).toHaveLength(1);
    const { result } = onlyCommand(await history.replay(order), "completeRun");
    expect(decode(result)).toBe("expired, late payment: p-1");
  });

  test("a timer that fires while the worker reacts to the signal changes nothing", async () => {
    // The worker had seen event 4 (the signal). Event 5 (the timer) arrived before its decision was stored.
    const reacting = workflow("reacting", async (ctx) => {
      const first = await ctx.waitForSignal(paid, { timeout: "15m" });
      await ctx.activity(release);
      return first ?? "timeout";
    });
    const history = timeout(payment(waiting())).round(4).add("timerCancelled", { timerId: 1 }).scheduled(1, "release");
    history.completed(1);
    const { result } = onlyCommand(await history.replay(reacting), "completeRun");
    expect(decode(result)).toBe("p-1");
  });
});
