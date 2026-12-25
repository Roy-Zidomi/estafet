# Requirements and proof

Each requirement has an ID. Test names start with that ID, so `grep -r "M04\|M-04"` finds the proof.
Go test names cannot contain a dash, so `M-04` is `TestM04_...` in Go and `M-04 ...` in TypeScript.

Status: `planned` means the test does not exist yet. `partial` means some of the proof exists and passes, and the text says
what is missing. `passing` means that all of it exists and was run.

## Guarantees

| ID | Guarantee | Proof | Status |
| --- | --- | --- | --- |
| J-1 | A run that the server has accepted is not lost. The success reply is sent only after the transaction is stored. | Crash the server before and after every commit; chaos test | partial: server crashes; chaos test comes in stage 5 |
| J-2 | Each run has one history with contiguous event numbers: no gaps, no duplicates. | Concurrent writers on one run; chaos checker | partial: concurrent writers; chaos test comes in stage 5 |
| J-3 | The result of an activity is recorded at most once, even if the activity ran more than once. | Concurrent completions; three servers and ten workers; chaos checker | partial: three servers, ten workers; chaos test comes in stage 5 |
| J-4 | A timer does not fire early, and still fires after the servers were down. | Timing comparison; restart test; chaos checker | partial: timing and restart; chaos test comes in stage 5 |
| J-5 | A worker that has lost its lease cannot record a late result. | Stale token test; mutation run without the check | partial: stale tokens are rejected; mutation run comes in stage 5 |

## Engine

| ID | Requirement | Proof | Status |
| --- | --- | --- | --- |
| M-01 | Starting a `workflow_id` that is still running returns the existing run | Go integration test | passing |
| M-02 | Events, tasks and timers of one change are stored together or not at all | Crash before commit, then inspect all tables | passing |
| M-03 | A task is held by one valid lease at a time | Concurrent pollers | passing |
| M-04 | Completion with an old lease token is rejected | Go integration test | passing |
| M-05 | Retries back off exponentially with jitter, stop at a maximum, and skip listed error types | Unit and integration tests | passing |
| M-06 | A silent activity is treated as failed and retried: start-to-close, schedule-to-start, heartbeat | Go integration tests | passing |
| M-07 | A timer that became due while all servers were down fires after a restart | End-to-end test | passing |
| M-08 | A signal with a known `signal_id` is recorded once; a signal that arrives while a run is closing is not lost | Go integration and end-to-end tests | passing |
| M-09 | A cancelled run stops at a safe point and its compensations run | SDK and end-to-end tests | passing |
| M-10 | Servers can be added or killed without stopping runs | Three servers, kill one | passing |
| M-11 | Payloads up to 1 MB and histories up to 10,000 events; violations give a clear message | Go integration tests | passing |

## TypeScript SDK

| ID | Requirement | Proof | Status |
| --- | --- | --- | --- |
| S-01 | A workflow is an async function, and activity result types are inferred | Type tests | passing |
| S-02 | Time, random numbers and UUIDs have the same value on every replay | Replay tests | passing |
| S-03 | Code that does not match the history is rejected with the event number and the difference; the run continues after a fix | Replay and end-to-end tests | passing |
| S-04 | Compensations run from last to first | SDK test | passing |
| S-05 | On SIGTERM the worker finishes or releases its tasks | Process test | passing |
| S-06 | Tests can skip time and replay a history file | SDK tests; the same runs in memory and on a server give the same history | passing |

## Dashboard

| ID | Requirement | Proof | Status |
| --- | --- | --- | --- |
| D-01 | List of runs, filtered by status, type and time | Playwright | passing |
| D-02 | Run page: event timeline, input, result, last error, waiting timers | Playwright | passing |
| D-03 | Operators can send a signal and cancel a run, after confirming | Playwright | passing |
| D-04 | Login required; the API key never reaches the browser | Playwright, including a scan of all responses | passing |

## Bus ticket scenarios

Every scenario runs with real servers, workers and services in `examples/tiket/test/kasus.test.ts`. The test looks at the log of the
services, because that is where a second bill would show up.

| No. | Event | Expected result | Status |
| --- | --- | --- | --- |
| 1 | Payment arrives in time | Ticket issued and delivered | passing |
| 2 | No payment within 15 minutes | Seat released | passing |
| 3 | Issuing the ticket fails for good | Money refunded, seat released | passing |
| 4 | WhatsApp keeps failing | Falls back to SMS, the ticket stays valid | passing |
| 5 | The payment signal is sent twice | One ticket | passing |
| 6 | Server and worker are killed after the payment | The run continues, no second bill or ticket | passing |
| 7 | Payment arrives after the order has expired | A separate run refunds it once | passing |
