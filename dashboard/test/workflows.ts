// One workflow for every state that the dashboard has to show.
import { activity, ActivityError, signal, workflow } from "@estafet/sdk";

export const TASK_QUEUE = "dashboard-test";

const options = { startToClose: "10s" } as const;

const reserve = activity("reserve", options, async (seat: string) => ({ seat, row: 7 }));
const release = activity("release", options, async (_seat: string) => null);
const issue = activity("issue", options, async (order: { seat: string; payment: string }) => `ticket for ${order.seat}`);

export const paid = signal<{ payment: string }>("paid");

/** Waits for a payment, with a timer. Gives the seat back if it is cancelled. */
export const order = workflow("order", async (ctx, input: { seat: string }) => {
  const saga = ctx.saga();
  try {
    await ctx.activity(reserve, input.seat);
    saga.add(() => ctx.activity(release, input.seat));
    const payment = await ctx.waitForSignal(paid, { timeout: "15m" });
    if (!payment) throw new Error("Nobody has paid");
    return { ticket: await ctx.activity(issue, { seat: input.seat, payment: payment.payment }) };
  } catch (error) {
    await saga.compensate();
    throw error;
  }
});

const call = activity("call", { ...options, retry: { initialInterval: "10m", maxAttempts: 5 } }, async () => {
  throw new ActivityError("The line is busy", { type: "LineBusy" });
});

/** Its activity has failed and waits ten minutes for the next attempt. */
export const retrying = workflow("retrying", async (ctx) => ctx.activity(call, null));

const charge = activity("charge", options, async (amount: number): Promise<null> => {
  throw new ActivityError("The card was refused", { type: "CardRefused", retryable: false, details: { amount } });
});

export const failing = workflow("failing", async (ctx, input: { amount: number }) => ctx.activity(charge, input.amount));

/** Its code is wrong: workflows must use ctx.now(). */
export const broken = workflow("broken", async () => Date.now());

const measure = activity("measure", options, async (n: number) => n * n);

/** Has a long history. */
export const long = workflow("long", async (ctx, input: { steps: number }) => {
  let sum = 0;
  for (let n = 1; n <= input.steps; n++) sum += await ctx.activity(measure, n);
  return sum;
});

/** Returns what it gets. */
export const echo = workflow("echo", async (_ctx, input: string) => input);

export const workflows = [order, retrying, failing, broken, long, echo];
export const activities = [reserve, release, issue, call, charge, measure];
