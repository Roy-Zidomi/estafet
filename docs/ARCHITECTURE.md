# Architecture

Estafet runs multi-step business processes to the end even when servers and workers are killed halfway.
The idea is simple to state: **a run is its history**. Every decision and every result is an event in PostgreSQL.
A worker that picks up a run re-executes the workflow function from the beginning, feeding it recorded results
instead of calling the outside world again, and continues from the first thing that is not recorded yet.

Requirement IDs (`J-1`, `M-04`, `S-03`, `D-02`, ...) are listed in [REQUIREMENTS.md](REQUIREMENTS.md) together with the test that proves each one.

## Components

```mermaid
flowchart LR
    client["Client app<br/>starts runs, sends signals"]
    dashboard["Dashboard (Next.js)<br/>gRPC from the server side only"]
    subgraph servers["Estafet server (Go) x N, stateless"]
        api["api<br/>gRPC, auth, long polling"]
        engine["engine<br/>state transitions"]
        timer["timer<br/>due timers, expired leases"]
        store["store<br/>SQL, migrations"]
    end
    pg[("PostgreSQL<br/>the only stateful component")]
    worker["Worker (TypeScript SDK) x M<br/>replays workflows, runs activities"]
    outside["Outside systems<br/>seats, payments, tickets, WhatsApp"]

    client -- gRPC --> api
    dashboard -- gRPC --> api
    worker -- "long poll / complete" --> api
    api --> engine --> store --> pg
    timer --> engine
    worker -- "activity + idempotency key" --> outside
```

- **Servers are stateless.** Everything that matters is in PostgreSQL, so any server can handle any call and any server can die.
- **Workers pull.** They hold a long poll open; a server never needs to know where the workers are.
- **PostgreSQL is the queue, the timer wheel, the lock manager and the clock.** Leases and timers are compared
  with the database clock only, so skewed clocks on servers or workers cannot expire a lease early or fire a timer early.

| Package | Responsibility |
| --- | --- |
| `server/api` | gRPC handlers, API key check, payload limits, mapping between wire and domain types |
| `server/engine` | What each operation does to a run: events, tasks, timers, retries, cancellation |
| `server/store` | Transactions, row locks, SQL, numbered migrations |
| `server/timer` | Background loops that every server runs: fire due timers, reap expired leases |
| `server/cmd/estafet` | The single binary: `serve`, `migrate`, `healthcheck` |
| `sdk-ts` | Workflow context, replay, worker, client, test tools |

## Database schema

```mermaid
erDiagram
    runs ||--|{ history_events : "append-only"
    runs ||--o{ tasks : "open work"
    runs ||--o{ timers : ""
    runs ||--o{ signals : "dedup keys"

    runs {
        uuid id PK
        text workflow_id "unique while running"
        text workflow_type
        text task_queue
        text status "running, completed, failed, cancelled"
        bigint next_event_id
        boolean cancel_requested
        text cancel_reason
        json input
        json result
        json failure
        text start_request_id "makes StartRun retryable"
        text trace_context "one run is one trace"
        timestamptz created_at
        timestamptz closed_at
    }
    history_events {
        uuid run_id PK
        bigint event_id PK "1, 2, 3, ... at most 10000"
        text type
        json payload
        uuid lease_token "makes reports of workers retryable"
        timestamptz created_at
    }
    tasks {
        uuid id PK
        uuid run_id
        text kind "workflow or activity"
        text task_queue
        timestamptz available_at
        text worker_id
        uuid lease_token "null when nobody holds it"
        timestamptz lease_expires_at
        int attempt
        json last_failure
    }
    timers {
        uuid run_id PK
        bigint timer_id PK
        timestamptz fire_at
        text status "pending, fired, cancelled"
    }
    signals {
        uuid run_id PK
        text signal_id PK
        bigint event_id
    }
```

Constraints that carry part of the correctness argument:

| Constraint | Protects |
| --- | --- |
| `runs`: unique `(workflow_id) WHERE status = 'running'` | One active run per workflow id (M-01) |
| `runs`: unique `(workflow_id, start_request_id)` | A retried `StartRun` finds the run it created, even if that run has already closed |
| `history_events`: primary key `(run_id, event_id)` | No duplicate event numbers (J-2) |
| `history_events`: trigger that rejects `UPDATE` and `DELETE` | History is append-only |
| `tasks`: unique `(run_id) WHERE kind = 'workflow'` | At most one open workflow task per run |
| `tasks`: unique `(run_id, activity_id) WHERE kind = 'activity'` | An activity is queued once |
| `signals`: primary key `(run_id, signal_id)` | A signal is recorded once (M-08) |

Signal ids are unique among all runs with the same `workflow_id`. No constraint is needed for that: only the open run accepts signals,
there is at most one, and the check for known ids runs under its lock.

A finished task is deleted: `tasks` holds open work only, and the outcome lives in the history.

### Two locking rules

1. **Lock the `runs` row first** (`SELECT ... FOR UPDATE`) in every transaction that changes a run. All writers of one run
   are therefore serialized, event numbers are handed out without gaps, and no two transactions can wait for each other in a cycle.
2. **Polling takes no run lock.** It locks a single task row with `FOR UPDATE SKIP LOCKED` and never waits, so it cannot take part in a deadlock.

## Event types

Events are either **inputs** (something happened that the workflow must react to) or **decisions** (something the workflow code asked for).

| Event | Kind | Written when |
| --- | --- | --- |
| `RunStarted` | input | A client starts the run. Always event 1. |
| `WorkflowTaskCompleted` | boundary | A worker finished one round of decisions. Stores `lastSeenEventId`, see [below](#why-the-history-records-decision-boundaries). |
| `ActivityScheduled` | decision | The code called `ctx.activity` |
| `ActivityCompleted` | input | An attempt succeeded. At most one per activity. |
| `ActivityFailed` | input | The activity failed for good: not retryable, out of attempts, or timed out for the last time |
| `ActivityCancelled` | input | The run was cancelled before the activity produced a result |
| `TimerStarted` | decision | The code called `ctx.sleep` or `ctx.waitForSignal` with a timeout |
| `TimerFired` | input | The timer is due |
| `TimerCancelled` | decision | The code no longer needs the timer |
| `SignalReceived` | input | A client sent a signal with a new `signal_id` |
| `RunCancelRequested` | input | A client asked for cancellation |
| `RunCompleted` | decision, closes the run | The workflow function returned |
| `RunFailed` | decision, closes the run | The workflow function threw, or the history limit was reached |
| `RunCancelled` | decision, closes the run | The workflow function ended with the cancellation error after `RunCancelRequested` |

Failed attempts that will be retried are **not** events. They live in the task row (`attempt`, `last_failure`), so a
flaky dependency does not fill the history.

## Run states

```mermaid
stateDiagram-v2
    [*] --> running: StartRun
    running --> running: events, retries, signals
    running --> completed: RunCompleted
    running --> failed: RunFailed
    running --> cancelled: RunCancelled
    completed --> [*]
    failed --> [*]
    cancelled --> [*]
```

"Cancel requested" is a flag on a running run, not a state: the run keeps going until its compensations are done.

A closed run never changes again. Closing deletes its open tasks and cancels its pending timers in the same transaction.

## One workflow task, start to finish

```mermaid
sequenceDiagram
    participant W as Worker
    participant S as Server
    participant P as PostgreSQL
    W->>S: PollWorkflowTask (long poll)
    S->>P: lease one task: FOR UPDATE SKIP LOCKED,<br/>new lease_token, lease_expires_at
    S->>P: read history up to event N
    S-->>W: task, lease_token, history 1..N
    Note over W: replay the workflow function from event 1,<br/>compare each decision with the history,<br/>collect the decisions that are new
    W->>S: CompleteWorkflowTask(lease_token, last_seen = N, commands)
    S->>P: BEGIN, lock the runs row
    S->>P: check lease_token and expiry
    alt commands close the run, but event N+1 exists
        S->>P: release the task, record nothing, COMMIT
        S-->>W: rejected: unseen events
        Note over S,W: the next worker replays with event N+1 included
    else normal case
        S->>P: append WorkflowTaskCompleted(last_seen = N) and one event per command,<br/>insert activity tasks and timers, delete this task,<br/>insert a new workflow task if event N+1 exists, COMMIT
        S-->>W: ok
    end
```

### Why the history records decision boundaries

The naive rule "apply events one at a time, in order" makes replay deterministic but loses signals. Take a run that is about to
finish when a payment arrives:

1. The worker has seen events 1 to 9 and wants to close the run. Just before that the code checks for a late payment and finds none.
2. The payment becomes event 10. The server refuses to close the run and hands out a new workflow task.
3. The next worker replays one event at a time. At event 9 the code checks for a late payment. Event 10 has not been applied yet,
   so it finds none and closes the run *again*. This time the server accepts, because the worker has seen event 10. The payment is gone.

So the code has to see everything the worker had received at the moment it decided. Each `WorkflowTaskCompleted` stores
`lastSeenEventId`, and replay delivers exactly those events before it lets the code run. In step 3 no boundary was recorded for the
refused attempt, so events 9 and 10 are delivered together and the check finds the payment. See
[ADR 0001](adr/0001-decision-boundaries.md).

Inside one delivery, events are applied in history order. If a signal and a timer compete, the lower event number wins, on the
first execution and on every replay.

## Activities

```mermaid
stateDiagram-v2
    [*] --> queued: ActivityScheduled
    queued --> leased: PollActivityTask
    leased --> leased: heartbeat extends the lease
    leased --> [*]: ActivityCompleted
    leased --> backoff: failure or expired lease, attempts left
    backoff --> leased: available_at reached
    leased --> [*]: ActivityFailed (final)
    queued --> [*]: schedule-to-start timeout, or run cancelled
    backoff --> [*]: run cancelled
```

- **The lease is the timeout.** It ends at `started_at + start_to_close`, or at `last heartbeat + heartbeat_timeout` if that comes
  first. A dead worker, a hung worker and a worker behind a broken network all look the same: the lease runs out and the attempt counts as failed.
- **A result needs a live lease.** The token must match and the lease must not have expired, by the PostgreSQL clock.
  See [ADR 0003](adr/0003-lease-semantics.md).
- **Retry delay** is `min(max_interval, initial_interval * coefficient^(attempt-1))`, multiplied by a random factor between 0.5 and 1.
- **Idempotency key**: `<run_id>:<activity_id>`, identical for every attempt.

### When the run is cancelled

| State of the activity | What happens |
| --- | --- |
| Queued, or waiting for a retry | Cancelled at once: `ActivityCancelled`, with the failure of the last attempt if there was one |
| Running, and it succeeds | `ActivityCompleted`. The code gets the result and can undo it. |
| Running, and it stops because its heartbeat told it to, or it fails or times out with attempts left | `ActivityCancelled` with that failure. There is no retry. |
| Running, and it fails for good | `ActivityFailed` |
| Scheduled by a worker that did not know about the cancellation yet | `ActivityScheduled` followed by `ActivityCancelled`. It never starts. |
| Scheduled inside `ctx.shield`, for example a compensation | Not affected at all |

The code always learns how a started step ended, because that decides what has to be undone. See [ADR 0004](adr/0004-cancellation-at-safe-points.md).

## Timers and signals

- A timer is a row. Every server looks for due timers five times a second (`ESTAFET_SCAN_INTERVAL`), locks the run, checks the time again with the
  PostgreSQL clock, and writes `TimerFired`.
- `TimerStarted`, `TimerFired` and `TimerCancelled` can all exist for one timer: it may fire while a worker is just deciding to cancel it.
  The code has already chosen by then, and replay ignores the late event.
- Signals that nobody waits for are kept in the order of their arrival. `ctx.waitForSignal` takes the oldest one with that name.
- Code that must not miss a late signal calls `ctx.pollSignal` before it returns. If one arrives after that check, the server refuses to
  close the run, and the check runs again with the signal in view.

## Failure analysis

"Before commit" means the process dies after the statements ran but before PostgreSQL made them durable. "After commit" means the
transaction is durable but the caller never got the answer.

| Transaction | Dies before commit | Dies after commit, before the reply |
| --- | --- | --- |
| **StartRun**: run, `RunStarted`, first workflow task | No run exists. The client got no success and retries. | The retry carries the same `request_id`, finds the run and returns the same `run_id`. |
| **PollWorkflowTask**: lease | The task is still free. | The worker never received the task. The lease expires, the task becomes free again. |
| **CompleteWorkflowTask**: boundary, decisions, activity tasks, timers | Nothing recorded. The worker retries with the same token, or the lease expires and another worker replays and reaches the same decisions. | The retry finds its own token in the recorded `WorkflowTaskCompleted` and gets success. Nothing is written twice. |
| **FailWorkflowTask**: backoff, error text | The lease expires; the next worker fails the task again. | The retry has an old token and is rejected. Harmless: the failure is already stored. |
| **PollActivityTask**: lease | The task is still free. | As above: the lease expires and counts as a failed attempt. |
| **HeartbeatActivityTask**: new expiry | The old expiry stays. The worker sends the next heartbeat. | The lease is longer than the worker thinks. Harmless. |
| **CompleteActivityTask**: `ActivityCompleted`, workflow task | Nothing recorded. The worker retries, or the lease expires and the activity **runs again** with the same idempotency key. | The retry finds its own token in `ActivityCompleted` and gets success. |
| **FailActivityTask**: retry schedule or `ActivityFailed` | The lease expires, which is also counted as a failed attempt. | Final failure: the retry finds its token and gets success. Retry scheduled: the token is the row's previous token, success. |
| **SignalRun**: dedup key, `SignalReceived`, workflow task | Not recorded. The client retries. | The retry has the same `signal_id`, which is already stored, and gets success. This also holds after the run has closed. |
| **CancelRun**: flag, `RunCancelRequested` | Not recorded. The client retries. | The flag is already set; the retry gets success. |
| **Fire timer**: `TimerFired`, workflow task | The timer is still `pending`. Any server's next scan fires it. | Done. The next scan does not see the timer because it is `fired`. |
| **Reap expired lease**: retry schedule or `ActivityFailed` | The lease is still expired. Any server's next scan handles it. | Done. The token is cleared, so the next scan and the late worker both find nothing. |

Other failures:

| Failure | What happens |
| --- | --- |
| All servers are down when a timer is due | The timer row stays `pending`. The first scan after a restart fires it, late but once. |
| PostgreSQL is down | Calls fail with `UNAVAILABLE`; nothing is acknowledged. Clients and workers retry with backoff. |
| The connection breaks during `COMMIT` | The server cannot know the outcome and answers `UNAVAILABLE`. The caller retries, and one of the two columns above applies. |
| A wake-up is lost, for example because the server dies right after a commit | A waiting poll also looks at the queue once a second, so work is picked up later, not never. See [ADR 0010](adr/0010-notifications-after-the-commit.md). |
| Network between worker and server is cut | The worker cannot report. The lease expires, another worker takes over, the late result is rejected. |
| The workflow code changed while a run was open | The workflow task fails with the event number, the recorded decision and the new one. The run stays open and continues once the code is fixed. |

## What is guaranteed, how, and how it is tested

| Guarantee | Mechanism | Test plan |
| --- | --- | --- |
| **J-1** An accepted run is never lost | The reply is sent only after `COMMIT` with `synchronous_commit` on | Kill the server with SIGKILL right before and right after every commit, retry, compare the final state with an undisturbed run. Restart PostgreSQL in the chaos test. |
| **J-2** Event numbers are contiguous | The `runs` row lock serializes writers; `next_event_id` moves in the same transaction; primary key on `(run_id, event_id)` | Many concurrent signals, completions and timers on one run, then check 1..n. The chaos checker verifies every run. |
| **J-3** An activity result is recorded at most once | Recording a result deletes the task row in the same transaction and requires its lease token | Two workers complete the same activity at the same moment. Three servers with ten workers and short leases. The chaos checker counts results per activity. |
| **J-4** Timers never fire early and survive restarts | `fire_at` is computed and compared by the PostgreSQL clock; pending timers are rows, not memory | Compare `TimerFired` with `TimerStarted` + duration. Stop every server, let a timer become due, start one, expect the event. |
| **J-5** A worker that lost its lease cannot record a late result | Token equality and expiry checked under the run lock | Take a lease, let it expire, let another worker take over, submit the first result, expect a rejection and the second result in the history. A build without the check must be caught by the chaos checker. |

**Not guaranteed.** Activities run *at least once*. If a worker dies after calling a payment API but before reporting, the call is
repeated. The effect happens once only if the outside system honours the idempotency key that Estafet passes to every attempt.

## Observability

- **Metrics**: every server answers `GET /metrics` on the address in `ESTAFET_METRICS_LISTEN`. The most useful ones are `estafet_tasks` (queue
  length by state), `estafet_queue_oldest_seconds`, `estafet_queue_wait_seconds`, `estafet_activity_retries_total`,
  `estafet_leases_expired_total` and `estafet_late_reports_total`. Facts that belong to a transaction are counted after its commit.
- **Traces**: a run is one trace. The traceparent of the `StartRun` call is stored with the run and handed to every worker, so an activity that
  runs after a restart next week still belongs to the same trace. The server exports traces when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. The SDK only
  uses the OpenTelemetry API, so the application decides whether and where its spans go.
- **Logs**: JSON lines on stderr.

## Limits

- Payloads: 1 MiB each (1,048,576 bytes): input, result, signal, heartbeat details.
- History: 10,000 events per run. Reaching it fails the run with a message that says so; compensations do not run in that case.
- Every round loads and replays the whole history, so the cost of a run grows with the square of its length. Long loops belong into
  several runs.
- A run that receives signals faster than it can decide cannot close, because there is always one that it has not seen. It goes on until
  the signals pause or its history is full.
