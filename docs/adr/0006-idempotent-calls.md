# 0006. Every mutating call can be retried

## Problem

A server can die after `COMMIT` and before the reply. The caller sees an error although the change is stored, and it has to be able to
retry without causing the change twice.

## Options

1. **A table with one row per request**, which stores the answer. Generic, but it adds a write to every call and needs a clean-up job.
2. **A natural key per operation**, stored where the change is stored anyway.

## Decision

Option 2.

| Call | Key | Where it is stored |
| --- | --- | --- |
| `StartRun` | `request_id`, generated once per logical call by the SDK, or chosen by the caller | `runs.start_request_id` |
| `SignalRun` | `signal_id`, chosen by the sender, valid for all runs with the same `workflow_id` | `signals` |
| `CancelRun` | the run itself | `runs.cancel_requested` |
| `CompleteWorkflowTask` | `lease_token` | column `lease_token` of `WorkflowTaskCompleted` |
| `CompleteActivityTask`, final `FailActivityTask` | `lease_token` | column `lease_token` of the result event |
| `FailActivityTask` with a retry | `lease_token` | `tasks.previous_lease_token` |

Duplicates are checked before the state of the run. A payment provider that repeats a notification after the order has closed gets
"success, already recorded" and not "the run is closed". The same holds if a new run with the same `workflow_id` has started since then:
the old signal is recognised and does not reach the new run.

The key that the SDK generates covers only the retries of one call. It does not help if the caller itself is asked twice, for example by a
customer who sends the order again because the answer got lost. The first run may have ended by then, and a second start would sell the
seat again. For this case the caller can choose the key (`requestId` in `client.start`). The shop of the bus ticket example always uses the
same one, so each order number is carried out once and never again.

## Consequences

- No extra write in the normal case. The history is searched for a token only after a call has already failed its lease check.
- The order of the checks is part of the contract. If "is the run closed?" came first, the payment receiver of the bus ticket example would
  start a refund for a payment that had already produced a ticket.
