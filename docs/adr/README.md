# Architecture decision records

One file per decision that the requirements left open. Format: problem, options, decision, consequences.

| No. | Decision |
| --- | --- |
| [0001](0001-decision-boundaries.md) | Record decision boundaries in the history |
| [0002](0002-json-event-payloads.md) | Store event payloads as `json` text |
| [0003](0003-lease-semantics.md) | A lease is a token plus an expiry, and both are enforced |
| [0004](0004-cancellation-at-safe-points.md) | Cancellation takes effect at safe points |
| [0005](0005-determinism-guards.md) | Guard determinism with async context, not with a sandbox |
| [0006](0006-idempotent-calls.md) | Every mutating call can be retried |
| [0007](0007-background-loops-without-a-leader.md) | Every server runs every background loop |
| [0008](0008-heartbeats-and-shutdown.md) | A heartbeat touches one row, and a shutdown counts as an attempt |
| [0009](0009-dashboard.md) | The dashboard is an ordinary client behind a login |
| [0010](0010-notifications-after-the-commit.md) | Notifications are sent after the commit |
