# 0004. Cancellation takes effect at safe points

## Problem

A cancelled run must stop, and its compensations must still run. The difficult case is an activity that is executing when the
cancellation arrives. In the usual saga pattern the compensation is registered after the step:

```ts
const seat = await ctx.activity(lockSeat, order);
saga.add(() => ctx.activity(releaseSeat, seat));
```

If the `await` were interrupted immediately, the seat could be locked while no compensation is registered, and it would stay locked forever.

## Options

1. **Interrupt every `await` immediately.** Fast, but it leaks the effects of steps that were in flight.
2. **Wait for steps in flight, interrupt everything else.** The code always learns how a started step ended before it is told to stop.
3. **Let the workflow choose per activity.** Flexible, but every user has to understand the difference.

## Decision

Option 2, plus `ctx.shield` for the parts that must not be interrupted at all.

- Waiting for a timer or a signal ends immediately with `CancelledError`.
- An activity that is running keeps its lease. It can learn about the cancellation from its next heartbeat and stop early. If it
  succeeds, its result is recorded and handed to the workflow, which can then register the compensation. If it fails, it is not retried.
- An activity that is queued or waiting for its next retry is cancelled by the server right away.
- After that, every `ctx` call throws `CancelledError`, except inside `ctx.shield` and inside `saga.compensate`, which uses it.
- Activities scheduled inside a shield are never cancelled by the server.
- The `CancelledError` of an activity has the failure of its last attempt as its `cause`. "It timed out" and "it never started" call for
  different clean-up.
- If a compensation fails, the run ends as `failed`, not as `cancelled`. Somebody has to look at it.

## Consequences

- A loop that catches the `CancelledError` and calls `ctx` again would never wait for anything, and it would block all other runs of the
  worker. The SDK stops such a loop after 10,000 calls and fails the workflow task with a message.
- "Cancel" is a request. The run closes when its compensations are done, and it closes as `cancelled` only if the code lets the
  `CancelledError` through.
- An activity whose failure does not prove that nothing happened (a timeout, for example) still needs either a shield or an idempotent
  compensation. The bus ticket example puts the issuing of the ticket in a shield for this reason.
