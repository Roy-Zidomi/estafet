# 0001. Record decision boundaries in the history

## Problem

Replay must be deterministic: the same history always leads to the same decisions. That raises a question the event list alone does
not answer: *which events had the worker already received when it made a decision?*

It matters because workflow code can look at things that have not been waited for, for example "has a payment signal arrived in the
meantime?" right before it closes an expired order. If replay delivers events with a different grouping than the original execution,
the same code gives a different answer.

It also decides whether signals can get lost. The server refuses to close a run when the worker has not seen the newest event. That
rule is useless if the next replay still runs the closing code *before* it delivers that event.

## Options

1. **Deliver events strictly one by one.** Simple, needs no extra event, and it is deterministic. But a signal that arrives just
   before closing is always delivered after the code has already decided to close, so the closing check never sees it.
2. **Record the boundary on each decision event.** Saves one event, but a round without decisions leaves no trace, although the code
   may have looked at the signal buffer in that round.
3. **Record one `WorkflowTaskCompleted` event per round**, with the number of the last event the worker had seen. Temporal does
   something similar with three events per workflow task.

## Decision

Option 3, with a single event. It is written in the same transaction as the decisions of that round. It also stores when the round
started, by the PostgreSQL clock, and that is what `ctx.now()` returns during replay.

A round that the server refused is not recorded, so the next worker receives all events at once.

## Consequences

- A signal accepted by the server is always visible to the code that closes the run. The bus ticket example depends on this to refund
  payments that arrive while an order is expiring.
- Replay can compare decisions round by round, which catches extra and missing decisions, not only different ones.
- One extra event per round. A run with ten steps has roughly 45 events instead of 35, well below the limit of 10,000.
