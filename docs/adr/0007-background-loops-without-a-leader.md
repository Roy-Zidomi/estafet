# 0007. Every server runs every background loop

## Problem

Somebody has to notice that a lease has expired or that a timer is due. With several servers there are two obvious risks: nobody does it,
because the server in charge has died, or two servers do it at the same time.

## Options

1. **Elect a leader**, for example with an advisory lock. One server does the work. It needs a fail-over, and that is one more thing to test.
2. **Partition the rows** between the servers. Scales further, but the servers have to agree on who is alive.
3. **Let every server do everything**, and let the database decide who wins.

## Decision

Option 3. Each server scans every 200 ms with an indexed query. The result is only a hint. For each row the server locks the run, looks at
the row again and acts only if there is still something to do. Each server handles its rows in a random order, so that several servers do
not wait for the same locks one after the other.

## Consequences

- There is no fail-over. As long as one server is up, timers fire and leases expire.
- Every row is looked at by every server. With three servers that is a few cheap queries per second; with fifty it would be a reason to
  choose option 2.
- The second look is what makes this correct, so there are tests that fail without it
  (`TestM06_ServersThatScanAtTheSameTimeCountATimeoutOnce`, `TestM06_AStartInTheLastMomentWinsOrLosesButNeverBoth`).
