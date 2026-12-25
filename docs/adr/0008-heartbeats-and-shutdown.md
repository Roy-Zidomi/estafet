# 0008. A heartbeat touches one row, and a shutdown counts as an attempt

## Problem

Two questions about long activities:

1. A heartbeat extends the lease. All other changes lock the run first. Does a heartbeat have to do that too? A run with a hundred
   activities would then serialize a hundred heartbeats.
2. A worker is told to stop while an activity is still running, and the grace period is over. The task goes back to the queue. Does that
   use up one of the allowed attempts?

## Decision

**A heartbeat is a single `UPDATE` of the task row.** It changes no event and no other table, so there is nothing that the run lock would
protect. The condition `lease_token = $1 AND lease_expires_at > clock_timestamp()` is evaluated under the row lock. If the lease is taken away
at the same moment, one of the two is first and the other one sees the result. The new expiry never goes beyond the start-to-close timeout.

**A shutdown is reported as a failure of type `WorkerShutdown`** and goes through the retry policy. The activity has already started, and
nobody knows how far it got. Not counting it would break the promise that `maxAttempts: 1` means at most one execution.

A workflow task that is given back is not counted, because replaying a workflow has no effect outside.

## Consequences

- Heartbeats cost one round trip and do not slow down other activities of the run. The SDK also limits them to three per timeout.
- Details of a heartbeat are not part of the history. They are for the next attempt, not for the workflow.
- An activity with `maxAttempts: 1` can fail because of a deployment. Give the worker a grace period that is longer than the activity.
