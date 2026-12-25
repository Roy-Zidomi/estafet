"use client";

import { useEffect, useRef, useState } from "react";

import { PERIODS, STATUSES, type RunFilter } from "@/lib/views";

const PERIOD_NAMES: Record<keyof typeof PERIODS, string> = {
  "15m": "In the last 15 minutes",
  "1h": "In the last hour",
  "24h": "In the last 24 hours",
  "7d": "In the last 7 days",
};

/** Turns a time into the value of an input field, which has no time zone and means the one of the browser. */
function toField(iso: string | undefined): string {
  if (!iso) return "";
  const date = new Date(iso);
  return new Date(date.getTime() - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 16);
}

export function Filters({
  filter,
  types,
  onChange,
}: {
  filter: RunFilter;
  types: string[];
  onChange: (filter: RunFilter) => void;
}) {
  const [since, setSince] = useState(filter.since ?? "");
  const form = useRef<HTMLFormElement>(null);
  const field = (name: string): string => {
    const value = form.current && new FormData(form.current).get(name);
    return typeof value === "string" ? value.trim() : "";
  };
  const time = (name: string): string | undefined => {
    const value = field(name);
    return value ? new Date(value).toISOString() : undefined;
  };

  // The server does not know the time zone of the browser, so these two fields are filled here.
  useEffect(() => {
    for (const name of ["from", "to"] as const) {
      const input = form.current?.elements.namedItem(name);
      if (input instanceof HTMLInputElement) input.value = toField(filter[name]);
    }
  }, [since, filter]);

  return (
    <form
      ref={form}
      className="filters"
      aria-label="Filter runs"
      onSubmit={(event) => {
        event.preventDefault();
        onChange({
          since: since || undefined,
          ...(since === "custom" ? { from: time("from"), to: time("to") } : {}),
          status: STATUSES.find((s) => s === field("status")),
          type: field("type") || undefined,
          id: field("id") || undefined,
        });
      }}
    >
      <label>
        Started
        <select name="since" value={since} onChange={(event) => setSince(event.target.value)}>
          <option value="">At any time</option>
          {Object.entries(PERIOD_NAMES).map(([value, name]) => (
            <option key={value} value={value}>
              {name}
            </option>
          ))}
          <option value="custom">Between…</option>
        </select>
      </label>
      {since === "custom" && (
        <>
          <label>
            From
            <input type="datetime-local" name="from" />
          </label>
          <label>
            To
            <input type="datetime-local" name="to" />
          </label>
        </>
      )}
      <label>
        Status
        <select name="status" defaultValue={filter.status ?? ""}>
          <option value="">Any</option>
          {STATUSES.map((status) => (
            <option key={status} value={status}>
              {status.charAt(0).toUpperCase() + status.slice(1)}
            </option>
          ))}
        </select>
      </label>
      <label>
        Type
        <input name="type" defaultValue={filter.type} list="types" autoComplete="off" spellCheck={false} />
      </label>
      <datalist id="types">
        {types.map((type) => (
          <option key={type} value={type} />
        ))}
      </datalist>
      <label>
        Workflow id
        <input name="id" defaultValue={filter.id} autoComplete="off" spellCheck={false} />
      </label>
      <button type="submit">Filter</button>
      {Object.values(filter).some((v) => v !== undefined) && (
        <button type="button" className="plain" onClick={() => onChange({})}>
          Clear
        </button>
      )}
    </form>
  );
}
