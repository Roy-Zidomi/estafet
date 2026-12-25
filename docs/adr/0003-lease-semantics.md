# 0003. A lease is a token plus an expiry, and both are enforced

## Problem

A worker can be paused or cut off after it took a task. Another worker takes over. Then the first one wakes up and reports its result.
Accepting that result would break J-3 and J-5.

There is also a grey zone: the lease has expired, but nobody has taken the task yet. Is the late result still welcome?

## Options

1. **Check the token only.** Accept a late result as long as nobody else took the task. Saves work, but whether a result is accepted
   then depends on how busy the queue is.
2. **Check token and expiry.** After the expiry the worker has no rights, no matter what the others do.
3. **A counter as fencing token**, compared by the outside systems themselves. Stronger, but it needs support in every outside system.

Separate question: is an activity timeout something different from a lease expiry?

## Decision

Option 2, with a random UUID as token. The check runs inside the transaction that records the result, while the run row is locked, and
uses `clock_timestamp()` of PostgreSQL.

For activities the lease *is* the timeout: `min(started_at + start_to_close, last_heartbeat + heartbeat_timeout)`. An expired lease
counts as a failed attempt and goes through the retry policy, because the server cannot tell a dead worker from a slow one.

## Consequences

- One rule for "timed out", "worker died" and "network cut". There is no second mechanism that could disagree with the first.
- `max_attempts: 1` really means at most one execution, even when the worker dies.
- If a worker dies during an activity without heartbeat, the retry waits for the full start-to-close time. Long activities should
  therefore use a heartbeat. This is documented in the SDK.
- A result that arrives just after the expiry is thrown away although it was correct. That is the price of a rule that does not depend on load.
