"use client";

import { useState } from "react";

import { formatDuration } from "@/lib/format";
import { activityNames, describeEvent } from "@/lib/steps";
import type { EventView } from "@/lib/views";

import { Json } from "./json";
import { useTail } from "./tail";
import { When } from "./time";

/** The history: every event, with all of its data. */
export function Events({ events }: { events: readonly EventView[] }) {
  const [rounds, setRounds] = useState(false);
  const names = activityNames(events);
  const start = Date.parse(events[0]?.eventTime ?? "");
  const [shown, more] = useTail(rounds ? events : events.filter((e) => e.type !== "workflowTaskCompleted"), "events");
  return (
    <>
      <label className="check">
        <input type="checkbox" checked={rounds} onChange={(event) => setRounds(event.target.checked)} />
        Show when the workflow code decided
      </label>
      {more}
      <ol className="events">
        {shown.map((event) => {
          const { title, detail } = describeEvent(event, names);
          return (
            <li key={event.eventId}>
              <details>
                <summary>
                  <span className="number">{event.eventId}</span>
                  <span className="number">+{formatDuration(Date.parse(event.eventTime) - start)}</span>
                  <span>
                    {title}
                    {detail && <span className="detail">{detail}</span>}
                  </span>
                </summary>
                <p className="quiet">
                  <When iso={event.eventTime} />
                </p>
                <Json value={event.attributes} label={`Data of event ${event.eventId}`} />
              </details>
            </li>
          );
        })}
      </ol>
    </>
  );
}
