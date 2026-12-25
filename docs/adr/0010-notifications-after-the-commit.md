# 0010. Notifications are sent after the commit

## Problem

Waiting polls are woken with `LISTEN` / `NOTIFY`. The first version called `pg_notify` inside the transaction that created the work. That
is the obvious way: the message goes out exactly when the commit succeeds.

The benchmark showed what it costs. With 100 open workflows, about 54 of the 60 database connections were waiting for one lock, while the
database had almost nothing to do. `pg_locks` named it: an `AccessExclusiveLock` on object 0 of `pg_database`, held by a session in
`COMMIT`. PostgreSQL takes this lock for every transaction that has sent a notification, to keep the messages in commit order, and holds it
until the commit has reached the disk. So all transactions of all servers committed one after the other, and more servers could not help.

## Options

1. **No notifications, poll more often.** Simple, but every idle poll costs a query, and the interval is added to every step.
2. **Another message broker.** Not allowed here, and one more thing that can fail.
3. **Notify after the commit**, in a transaction of its own.

## Decision

Option 3, and only if it is needed:

- After the commit, the server hands the task to one waiting poll of its own. In most cases that is all.
- If nobody waits here, the key goes to an outbox. One loop per server sends the outbox to the other servers. What comes up while one
  message is on its way goes into the next one.
- The end of a run is always sent to all servers, because a client may be waiting on any of them.

The transaction with the notification writes nothing else, so it does not wait for the disk while it holds the lock.

## Consequences

- The commits of different runs share their disk flushes again. The numbers are in [BENCHMARK.md](../BENCHMARK.md).
- A server that dies between the commit and the message wakes nobody. The work is not lost: every waiting poll looks at the database once a
  second anyway. This was a rule from the start (a notification may only make things faster), and this decision relies on it.
- One new task used to wake one poll on every server, and all but one looked in vain. Now it wakes one.
- A server that shuts down sends its outbox once more, so a rolling restart does not cost that second.
