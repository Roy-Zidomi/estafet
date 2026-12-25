# Chaos test

5,000 bus tickets are sold while processes are killed, the network is cut and PostgreSQL is restarted. Afterwards an independent program
checks whether every promise was kept.

## Result

Three seeds, 5,000 orders each, on the final version of the server. **15,000 orders, 266 faults, no violation.**

| | Seed 1 | Seed 2 | Seed 3 |
| --- | ---: | ---: | ---: |
| Orders | 5,000 | 5,000 | 5,000 |
| Faults | 89 | 89 | 88 |
| of these, `SIGKILL` | 36 | 51 | 41 |
| Late results turned away by the fencing | 250 | 276 | 337 |
| Events in the histories | 89,592 | 93,510 | 90,156 |
| Leases taken back from a worker | 622 | 569 | 585 |
| Calls to the services, repeated ones | 41,143, 3,489 | 36,278, 3,161 | 42,046, 3,565 |
| Payments = tickets + refunds | 4,699 = 4,014 + 685 | 4,712 = 3,963 + 749 | 4,708 = 3,991 + 717 |
| Timers fired, the latest | 687, 3.6 s late | 775, 3.7 s late | 723, 4.3 s late |
| All runs finished after | 142 s | 137 s | 155 s |
| **Violations** | **0** | **0** | **0** |

Timers can be late when the servers or PostgreSQL are down at that moment. They must never be early, and none was.

## Does the checker notice anything at all?

Zero violations mean little if the checker is blind, so it was tested in two ways.

**With the fencing removed.** The branch
[`chaos/without-fencing`](https://github.com/Roy-Zidomi/estafet/tree/chaos/without-fencing) differs in one condition: a result is accepted
although the lease has ended. The same command on both versions:

| `go run ./chaos -seed 1 -orders 1500 -duration 60s` | Violations | Exit code |
| --- | ---: | ---: |
| With fencing | 0 | 0 |
| Without fencing | 15 | 1 |

```text
J-5 a result comes from the last worker that got the task, before its lease ended
  S1-00357, event 11 (WorkflowTaskCompleted): estafet-dev-14175-5e3c32 reported 00:00:01.51852 after its lease had ended
  S1-00794, event 17 (ActivityCompleted): estafet-dev-14167-6382ce reported attempt 2 after the task had been given to another worker
```

**With planted violations.** `chaos/check/check_test.go` builds a small healthy world and breaks it in more than a dozen ways, for example with a gap in
the event numbers, a timer that is too early or a second refund. Each time the right rule has to complain.

## What happens in a run

```mermaid
flowchart LR
    plan["Plan from the seed"] --> customers["Customers<br/>order, pay, cancel"]
    plan --> faults["Faults"]
    customers --> shop["Shop"] --> servers["3 servers"]
    workers["6 workers"] --> servers --> pg[("PostgreSQL")]
    workers --> services["Seats, payments, tickets, WhatsApp"]
    faults -. "kill, pause, cut, freeze" .-> servers & workers & pg & shop & services
    pg --> checker["Checker"]
    services -- "log of calls,<br/>log of effects" --> checker
```

- **Faults**, about one every 1.3 seconds: `SIGKILL` for workers, servers, the shop, the services and PostgreSQL; `SIGSTOP` for up to 9 seconds, so that
  a process does not notice that its lease has ended; connections that break; connections on which nothing arrives and nobody is told;
  an orderly restart of PostgreSQL.
- **Services** fail 3 % of the calls, lose the answer of another 3 % after doing the work, and sometimes take longer than anybody waits.
- **Customers** pay in time, too late, twice or never, right when the order expires, or cancel. Some tickets are refused, some phones do not
  get WhatsApp messages, some payments are reported twice.
- **The checker** shares no code with the server. It reads the database, the two logs of the services, and a trigger that records every
  lease that was ever handed out. It knows 15 rules: the five guarantees, and rules of the shop such as "every payment ends as exactly one
  ticket or one refund" and "a key has at most one effect".

## Repeat it

```sh
make chaos                           # small: 300 orders, 20 seconds
go run ./chaos -seed 1               # one of the runs above
go run ./chaos -seed 1 -plan         # only show the faults of a seed
```

The logs, the plan and the result are in `chaos/out/seed-1`. The seed decides what the customers do and what breaks when. It does not decide how the
operating system schedules the processes, so two runs with the same seed are similar and not identical.

## What it does not show

- PostgreSQL was killed, but the machine never lost its power. Whether the disk keeps what it has confirmed was not tested.
- Everything ran on one machine with one clock. Estafet only uses the clock of PostgreSQL, but clocks that disagree were not tested here.
- PostgreSQL has no replica in this test. A failover to a replica that lags behind could lose confirmed work.

## Bugs that were found

The chaos runs themselves found no violation of a guarantee. The bugs turned up earlier, in the smaller tests with kills and races, and
while the harness was built:

| Bug | Found by | Fix |
| --- | --- | --- |
| A seat stayed locked for ever when the answer of "lock the seat" got lost, because its compensation was registered only after the step. | Random event sequences in memory | Compensations are registered before their step |
| A customer who sent an order again after it had ended bought the seat twice. | Writing the simulated customers | The caller can choose the `requestId` of a start |
| A worker whose slots were all in use never began its shutdown after SIGTERM. | Shutdown test | The poll loops stop at once |
| A workflow that caught the cancellation in a loop froze the whole worker. | Cancellation test | The SDK ends the loop with a clear message |
| The gate of stage 2 was weaker than it claimed: a mistake in the test helper meant that only one server took part. | Reading the metrics of stage 3 | Helper fixed, gate repeated |
| The harness ran PostgreSQL without `fsync`, a default of testcontainers. | A benchmark option that had no effect | Own settings, and a check at the start |
