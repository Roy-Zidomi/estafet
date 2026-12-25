# 0002. Store event payloads as `json` text

## Problem

History events have a type-specific payload, and that payload contains user data. The storage format affects debugging, fidelity and
speed.

## Options

1. **Protobuf in `bytea`.** Compact and fast, but `psql` shows only bytes, and the chaos checker needs the generated code to read it.
2. **`jsonb`.** Readable and indexable, but PostgreSQL rewrites it: key order changes, duplicate keys disappear, and a string that
   contains `\u0000` is rejected. An activity that returns such a string could never report its result, and its run would hang.
3. **`json`.** Readable, and stored exactly as received. Slower to query, because it is parsed on every access.

## Decision

Option 3. User data is embedded as JSON, not as base64, so this works:

```sql
SELECT event_id, type, payload FROM history_events WHERE run_id = '...' ORDER BY event_id;
```

On the wire, payloads are `bytes` that must contain valid JSON. The server checks this and the size, and does not look further.

## Consequences

- An operator can understand a run with nothing but `psql`, and the chaos checker is plain SQL plus a few lines of Go.
- The engine never searches inside payloads, so the missing index support costs nothing.
- Workflows can only pass values that survive JSON. `Date`, `Map` and `BigInt` do not; the SDK types say so.
