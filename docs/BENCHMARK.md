# Benchmark

How many workflows Estafet finishes per second, how long one takes, and how one bottleneck was found and removed.

## Setup

- **Workload.** One workflow has five activities in a row that do nothing. That is 18 events, 11 tasks that a worker has to fetch, and 12
  transactions that change the run. What is measured is the work of Estafet and PostgreSQL.
- **Parts.** 3 servers, 6 worker processes with the real SDK, 1 PostgreSQL 18.7 with its default settings, and the load generator, all on
  one machine. Every commit waits for the disk (`fsync`, `synchronous_commit` and `full_page_writes` are on, and the tool checks this).
- **Machine.** Laptop with a 13th Gen Intel Core i5-13450HX, 16 threads. Docker Desktop on Windows 11 gives its Linux VM 13.5 GB of memory. Other
  containers and a browser were running. Go 1.27.5, Node.js 24.24.0.
- **Latency** is counted from the moment at which the client wanted to start the workflow until it had the result.
- **Two kinds of load.** "25 new per s" starts workflows at random moments, no matter how the others are doing, like real customers. "100 open"
  keeps 100 workflows open at any time and shows how much the system can do.

## The bottleneck

The first version could not get past a certain number of workflows per second, although PostgreSQL used only 2 to 3 cores. The tool looks at
`pg_stat_activity` fifty times a second to see what the sessions are doing. With 100 open workflows:

| Database sessions, average | Before |
| --- | --- |
| waiting for `Lock: object` | about 55 of 60 |
| everything else | about 3 |

`pg_locks` told which lock it was: object 0 of `pg_database`, held by a session in `COMMIT`, with 27 others behind it in that sample. PostgreSQL
takes it for every transaction that has called `NOTIFY`, and keeps it until the commit is on the disk. Every step of every workflow notified
the waiting workers, so the whole system did one commit after the other.

Now the notification is sent after the commit, in a transaction of its own, and only if no worker is waiting on the same server.
[ADR 0010](adr/0010-notifications-after-the-commit.md) describes the change and what it gives up.

## Before and after

Both versions were measured in turns, three times, 10 seconds each after a warm-up of 3 seconds. The table shows medians.

| Load | Version | Finished per s | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 25 new per s | before | 11.7 | 8,200 ms | 9,550 ms | 9,646 ms |
| | **after** | **24.9** | **201 ms** | **359 ms** | **454 ms** |
| 50 new per s | before | 2.3 | 27,385 ms | 28,487 ms | 28,667 ms |
| | **after** | **50.0** | **211 ms** | **296 ms** | **350 ms** |
| 100 new per s | before | 0.3 | 60,167 ms | 62,047 ms | 62,326 ms |
| | **after** | **95.2** | **439 ms** | **760 ms** | **841 ms** |
| 100 open | before | 19.8 | 6,147 ms | 6,596 ms | 6,787 ms |
| | **after** | **100.0** | **935 ms** | **1,319 ms** | **1,388 ms** |

At the limit, the new version finishes **5 times as many workflows** per second. The sessions now wait for the write-ahead log, which many
commits share, and for the processor.

Why the old version finished almost nothing at 50 and 100 per second: it was overloaded, and the oldest task always goes first. So all
workflows advance together and all of them end late, after the ten seconds that were counted.

### The disk matters

A single small commit took about 3 ms (between 1.1 and 5.1 ms) during these measurements. The disk of this laptop varies a lot. Earlier on the
same day a commit took about 1 ms, and two shorter comparisons gave 70 and 73 workflows per second before, and 149 and 159 after. So the old version
depends directly on the disk. The new one depends on it much less. The factor was 2 with the fast disk and 5 with the slow one.

## Two mistakes on the way

Both would have made the numbers wrong, and both are fixed in the tool.

- **`fsync` was off.** The PostgreSQL module of testcontainers switches it off to make tests faster. With that, the old version reached 127 to 181
  workflows per second, and the bottleneck looked much smaller than it is. The tool now refuses to run without `fsync`.
- **The network was measured, too.** The port forwarding of Docker Desktop took 1.03 ms per round trip, the address of the container 0.08 ms.
  The tool now uses the direct way if there is one.

## What could come next

Not done, because one clear step with its proof was the goal:

- A lease could be stored without waiting for the disk. If PostgreSQL crashed, the lease would be forgotten and the task handed out again. The
  guarantees allow that. It would save about half of all waits for the disk.
- Workers could keep the state of a run in memory, so that not every round reads and replays the whole history.

## Repeat it

```sh
make bench                                        # one round with the default loads
go run ./bench -rates 25,50,100 -open 100 -duration 10s
go run ./bench -statements                        # also shows what PostgreSQL executes per workflow
go run ./bench -binary path/to/another/estafet    # compare with another version of the server
```

The old version is commit `a4107b9`, the new one `108a9f7`. Build the server of each with `go build -o <name> ./server/cmd/estafet`. The logs and a
`result.json` are written to `bench/out`.
