# Estafet

[![CI](https://github.com/Roy-Zidomi/estafet/actions/workflows/ci.yml/badge.svg)](https://github.com/Roy-Zidomi/estafet/actions/workflows/ci.yml)

A small durable execution engine: it runs business processes with many steps to the end, even when servers and workers are killed halfway.
Server in Go, storage in PostgreSQL and nothing else, SDK in TypeScript, dashboard in Next.js.

*Estafet* is Indonesian for relay race. When one runner falls, the next one picks up the baton.

![The dashboard shows a ticket sale whose worker was killed](docs/dashboard.png)

## The problem

Selling a bus ticket means: lock the seat, send a bill, wait up to 15 minutes for the money, issue the ticket, send it by WhatsApp. That
touches four systems, so it does not fit into one database transaction. If the program dies after the payment, somebody has paid and has no
ticket. Repeating everything can bill the customer twice.

With Estafet you write the process as a normal async function:

```ts
export const sellTicket = workflow("sellTicket", async (ctx, order: Order) => {
  const saga = ctx.saga();
  try {
    saga.add(() => ctx.activity(releaseSeat, order)); // before the step: a lost answer may still have locked the seat
    await ctx.activity(lockSeat, order);

    const payment = await ctx.waitForSignal(paid, { timeout: "15m" });
    if (!payment) {
      await saga.compensate();
      return { status: "expired" };
    }
    saga.add(() => ctx.activity(refund, payment));
    return { status: "sold", ticket: await ctx.activity(issueTicket, order) };
  } catch (error) {
    await saga.compensate();
    throw error;
  }
});
```

Every result is stored before the next step begins. If the worker dies, another one runs the function again from the top, gets the recorded
results instead of calling the systems again, and continues where the first one stopped. The complete example, with SMS as a fallback and
refunds for late payments, is in [examples/tiket](examples/tiket/src/workflow.ts).

## Two-minute demo

You need Docker with Compose, and `make`. Without `make`, see [below](#without-make).

```sh
git clone https://github.com/Roy-Zidomi/estafet.git
cd estafet
make demo         # builds and starts everything, then sells some tickets
make demo-crash   # order, pay, kill -9 for all servers and workers, start them again, ticket issued
make demo-stop    # removes everything
```

The first `make demo` took two to four minutes here, most of it for downloads and building. It prints the address and the password of the dashboard.
`make demo-crash` kills everything while the ticket service is working. The service is called twice and issues one ticket, because both
calls carry the same idempotency key.

## What is guaranteed

| | Guarantee | Proof |
| --- | --- | --- |
| J-1 | A run that the server has accepted is not lost. The answer is sent after the commit. | Servers killed right before and right after every commit; chaos runs |
| J-2 | Every run has one history, numbered without gaps or duplicates. | Concurrent writers; chaos runs |
| J-3 | The result of an activity is recorded at most once, even if the activity ran several times. | 3 servers and 10 workers with kills; chaos runs |
| J-4 | A timer never fires early, and still fires after all servers were down. | Restart test; chaos runs |
| J-5 | A worker that has lost its task cannot store a late result. | Stale lease tests; chaos runs, also with this check removed |

**What is not guaranteed:** activities run *at least once*, not exactly once. A worker can die after it has called a payment service and
before it could say so, and then the call is repeated. The effect happens once only if the other system honours the idempotency key that
Estafet passes along. The key is the same for every attempt.

The full list with a test for each requirement is in [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md).

## How it works

```mermaid
flowchart LR
    client["Your app"] -- "start, signal" --> server
    dashboard["Dashboard"] --> server
    subgraph server["Estafet servers (Go), stateless"]
        direction TB
        rules["rules of a run<br/>timers, retries, leases"]
    end
    server --> pg[("PostgreSQL<br/>history, tasks, timers")]
    worker["Workers (TypeScript)<br/>your workflows and activities"] -- "ask for work, report" --> server
    worker -- "with idempotency key" --> outside["Seats, payments,<br/>tickets, WhatsApp"]
```

- **The history is the truth.** Events are only added. The state of a run is whatever a replay of its history gives.
- **One transaction per step.** Events, new tasks and timers are stored together, under the lock of the run.
- **Leases with fencing.** A task is held with a token and a time limit, checked in the transaction that stores the result.
- **No leader.** Every server does everything. PostgreSQL decides who wins, and its clock is the only one that counts.

More in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), which also says what happens if a process dies before and after each commit, and in ten
short [decision records](docs/adr/README.md).

## Results

**Chaos.** 5,000 ticket orders with each of three seeds, while workers, servers and PostgreSQL were killed, paused or cut off 266 times. The checker,
which shares no code with the server, found **0 violations**. The servers turned away 863 late results. With the fencing removed on a
separate branch, a run with 1,500 orders gives 15 violations, so the checker does see them.

**Speed.** A benchmark led to one bottleneck: `NOTIFY` inside the transactions made all commits wait for each other. Sending it after the
commit raised the limit from **20 to 100 workflows per second**, each with five activities. At 50 new workflows per second, the latency is
211 ms (p50), 296 ms (p95) and 350 ms (p99). The disk of the laptop needed about 3 ms per commit.

Everything ran on one laptop, so read the numbers as a comparison and not as a capacity plan. How to repeat them:
[docs/CHAOS.md](docs/CHAOS.md), [docs/BENCHMARK.md](docs/BENCHMARK.md).

## Development

You need Go 1.27, Node.js 24, Docker, `make` and golangci-lint 2.16, or open the folder in its [dev container](.devcontainer).

```sh
make build           # server, SDK, dashboard
make test            # all tests, with a real PostgreSQL in Docker
make lint            # needs golangci-lint
make chaos           # a small chaos run: 300 orders, 20 seconds of trouble
make bench           # workflows per second and latency
```

The tests, the chaos runs and the benchmark need Linux or macOS, or WSL or the dev container on Windows. The demo runs everywhere.

### Without make

```sh
cp .env.example .env            # then set the two secrets in it
docker compose up --build --detach --wait
docker compose run --rm --no-deps -T demo
docker compose --profile demo down --volumes
```

The dashboard is at <http://127.0.0.1:7280>.

### Repository

| Folder | Content |
| --- | --- |
| [proto](proto) | The gRPC contract |
| [server](server) | The server: API, rules, storage, timers |
| [sdk-ts](sdk-ts) | SDK for workflows, workers and clients, with test tools |
| [dashboard](dashboard) | List and details of runs, signals, cancellation |
| [examples/tiket](examples/tiket) | Bus tickets with simulated services |
| [chaos](chaos), [bench](bench) | Fault injection with an independent checker, load test |
| [docs](docs) | Architecture, decisions, results, and a [guide in Indonesian](docs/BELAJAR.md) |

## Limitations

Left out on purpose: several regions, sharding of the database, child workflows, cron schedules, versioning of workflow code (patching),
continue-as-new, sticky caches, SDKs for other languages, and multi-tenancy.

Also good to know:

- One PostgreSQL is the limit of the throughput, and if it is down, nothing moves until it is back.
- A history has at most 10,000 events. A longer run fails with a clear message. Payloads are limited to 1 MiB.
- Every round replays the whole history, so long runs get slower. Split them.
- A run that receives signals faster than it can decide cannot close until the signals pause.
- The protection against non-deterministic code covers `Date.now`, `Math.random` and `setTimeout`. It is not a sandbox. When
  the steps of the code no longer match the history, the run stops until the code is fixed.
- The dashboard has one password and no roles.

## Licence

[MIT](LICENSE). The concepts come from [Temporal](https://temporal.io). The code is written from scratch.
