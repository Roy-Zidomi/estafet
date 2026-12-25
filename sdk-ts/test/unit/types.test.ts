import { describe, expect, expectTypeOf, test } from "vitest";

import { activity, toMilliseconds, workflow, type ActivityDefinition, type WorkflowDefinition } from "../../src/index.js";
import { encode, MAX_PAYLOAD_BYTES } from "../../src/payload.js";

interface Order {
  id: string;
  seats: number;
  note?: string;
}
interface Seat {
  code: string;
}

// This file is checked by `npm run typecheck`. An "@ts-expect-error" line fails the check if the error disappears.
describe("S-01 types", () => {
  const lockSeat = activity("lockSeat", async (order: Order): Promise<Seat> => ({ code: `${order.id}-1` }));
  const ping = activity("ping", { startToClose: "5s" }, async (): Promise<void> => undefined);

  test("are inferred from the activity", () => {
    expectTypeOf(lockSeat).toEqualTypeOf<ActivityDefinition<Order, Seat>>();
    const definition = workflow("order", async (ctx, order: Order) => {
      const seat = await ctx.activity(lockSeat, order);
      expectTypeOf(seat).toEqualTypeOf<Seat>();
      const [again, nothing] = await ctx.all([ctx.activity(lockSeat, order), ctx.activity(ping)]);
      expectTypeOf(again).toEqualTypeOf<Seat>();
      expectTypeOf(nothing).toBeVoid();
      return { seat: seat.code };
    });
    expectTypeOf(definition).toEqualTypeOf<WorkflowDefinition<Order, { seat: string }>>();
  });

  test("reject wrong inputs", () => {
    workflow("wrong", async (ctx) => {
      // @ts-expect-error -- the input is missing
      await ctx.activity(lockSeat);
      // @ts-expect-error -- seats must be a number
      await ctx.activity(lockSeat, { id: "1", seats: "2" });
      // @ts-expect-error -- "10 minutes" is not a duration
      await ctx.activity(lockSeat, { id: "1", seats: 2 }, { startToClose: "10 minutes" });
    });
  });

  test("reject values that JSON would change", () => {
    // @ts-expect-error -- a Date would arrive as a string
    activity("date", async (): Promise<{ at: Date }> => ({ at: new Date(0) }));
    // @ts-expect-error -- a Map would arrive as {}
    activity("map", async (_input: { seats: Map<string, number> }): Promise<void> => undefined);
    // @ts-expect-error -- a bigint cannot be written at all
    workflow("bigint", async (): Promise<bigint> => 1n);
    // Nested plain data is fine.
    activity("ok", async (input: { list: Order[]; pair: [string, number]; kind: "a" | "b" | null }) => input.list);
  });
});

describe("durations", () => {
  test.each([
    ["500ms", 500],
    ["30s", 30_000],
    ["15m", 900_000],
    ["1.5h", 5_400_000],
    ["7d", 604_800_000],
    [250, 250],
  ] as const)("%s is %d ms", (text, ms) => {
    expect(toMilliseconds(text)).toBe(ms);
  });

  test.each(["", "15", "15 m", "-1s", "m"])("%j is rejected", (text) => {
    expect(() => toMilliseconds(text)).toThrow("Not a duration");
  });
});

describe("M-11 payload size", () => {
  test("1 MB is accepted, one byte more is not", () => {
    expect(encode("x".repeat(MAX_PAYLOAD_BYTES - 2), "It")).toHaveLength(MAX_PAYLOAD_BYTES);
    expect(() => encode("x".repeat(MAX_PAYLOAD_BYTES - 1), "It")).toThrow(
      "It has 1048577 bytes, the limit is 1048576 bytes (1 MB)",
    );
  });

  test("values that are not JSON are explained", () => {
    expect(() => encode(1n, "The input")).toThrow("The input cannot be written as JSON");
    expect(() => encode(() => 1, "The input")).toThrow("it is a function");
  });
});
