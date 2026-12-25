"use client";

import Link from "next/link";
import { useState } from "react";

import { formatDuration, formatRunning } from "@/lib/format";
import { describeFailure, stepsOf } from "@/lib/steps";
import type { ActivityView, EventView, RunUpdate, RunView } from "@/lib/views";

import { Actions } from "./actions";
import { Events } from "./events";
import { Json } from "./json";
import { Problem } from "./problem";
import { Status } from "./status";
import { Steps } from "./steps";
import { useNow, When } from "./time";
import { getJson, useLive } from "./use-live";

/** Everything about one run. An open run is updated every two seconds. */
export function Run({ runId, initial, problem }: { runId: string; initial: RunUpdate | null; problem: string | null }) {
  const [data, setData] = useState(initial);
  const [message, setMessage] = useState("");
  const live = useLive(
    async (signal) => {
      const after = data?.events.at(-1)?.eventId ?? 0;
      const update = await getJson<RunUpdate>(`/api/runs/${encodeURIComponent(runId)}?after=${after}`, signal);
      setData((old) => ({ run: update.run, events: merge(old?.events ?? [], update.events) }));
    },
    // A closed run never changes again. Read on until all of its events are here.
    { active: data?.run.status !== "running" ? (data?.events.length ?? 0) < (data?.run.events ?? 1) : true, problem },
  );
  return (
    <>
      <p className="back">
        <Link href="/">All runs</Link>
      </p>
      {live.problem && <Problem message={live.problem} since={data?.run.now} onRetry={live.refresh} />}
      <p className="message" role="status">
        {message}
      </p>
      {data && (
        <Content
          {...data}
          onDone={(text) => {
            setMessage(text);
            live.refresh();
          }}
        />
      )}
    </>
  );
}

function merge(old: EventView[], more: EventView[]): EventView[] {
  const last = old.at(-1)?.eventId ?? 0;
  return [...old, ...more.filter((e) => e.eventId > last)];
}

function Content({ run, events, onDone }: RunUpdate & { onDone: (message: string) => void }) {
  const now = useNow(run.now, run.status === "running");
  const start = Date.parse(run.createdAt);
  const end = run.closedAt ? Date.parse(run.closedAt) : now;
  const steps = stepsOf(events, run);
  return (
    <>
      <header className="run">
        <div>
          <h1>{run.workflowId}</h1>
          <p className="summary">
            <Status state={run.status} />
            <span>{run.workflowType}</span>
            <span>{run.closedAt ? `took ${formatDuration(end - start)}` : `running for ${formatRunning(end - start)}`}</span>
          </p>
        </div>
        {run.status === "running" && (
          <Actions
            runId={run.runId}
            workflowId={run.workflowId}
            signals={[...new Set(steps.filter((s) => s.kind === "signal").map((s) => s.name))]}
            cancelRequested={run.cancelRequested}
            onDone={onDone}
          />
        )}
      </header>

      {run.status === "running" && <Waiting run={run} now={now} />}
      {run.failure && (
        <section className="panel failed" aria-labelledby="failure">
          <h2 id="failure">Why it failed</h2>
          <p>{describeFailure(run.failure)}</p>
          {run.failure.details !== null && <Json value={run.failure.details} label="Details of the failure" />}
        </section>
      )}

      <div className="columns">
        <section aria-labelledby="input">
          <h2 id="input">Input</h2>
          <Json value={run.input} label="Input" />
        </section>
        <section aria-labelledby="result">
          <h2 id="result">Result</h2>
          {run.status === "completed" ? (
            <Json value={run.result} label="Result" />
          ) : (
            <p className="quiet">{run.status === "running" ? "Not finished yet" : "None, the run did not complete"}</p>
          )}
        </section>
      </div>

      <section aria-labelledby="steps">
        <h2 id="steps">Steps</h2>
        {steps.length > 0 ? <Steps steps={steps} start={start} end={end} /> : <p className="quiet">None so far</p>}
      </section>

      <section aria-labelledby="history">
        <h2 id="history">History</h2>
        <Events events={events} />
      </section>

      <section aria-labelledby="about">
        <h2 id="about">About this run</h2>
        <dl>
          <dt>Run id</dt>
          <dd>
            <code>{run.runId}</code>
          </dd>
          <dt>Task queue</dt>
          <dd>{run.taskQueue}</dd>
          <dt>Started</dt>
          <dd>
            <When iso={run.createdAt} />
          </dd>
          <dt>Ended</dt>
          <dd>{run.closedAt ? <When iso={run.closedAt} /> : "Still open"}</dd>
          <dt>Events</dt>
          <dd>{run.events} of at most 10,000</dd>
        </dl>
      </section>
    </>
  );
}

/** Why an open run does not go on right now. */
function Waiting({ run, now }: { run: RunView; now: number }) {
  const stuck = run.decision?.lastFailure;
  const nothing = !run.decision && run.activities.length === 0 && run.timers.length === 0;
  return (
    <section className={stuck ? "panel failed" : "panel"} aria-labelledby="waiting">
      <h2 id="waiting">Waiting for</h2>
      {stuck && (
        <p>
          <strong>A fix of the workflow code.</strong> {describeFailure(stuck)} The run stays open and tries again: attempt{" "}
          {run.decision?.attempt}.
        </p>
      )}
      {run.decision && !stuck && (
        <p>
          {run.decision.state === "running"
            ? "The workflow code, which is deciding right now"
            : "A worker that runs the workflow code"}
        </p>
      )}
      {nothing && <p>A signal, or anything else that comes from outside</p>}
      <ul>
        {run.activities.map((a) => (
          <li key={a.activityId}>
            <strong>{a.name}</strong>, <Attempt activity={a} now={now} />
            {a.lastFailure && <span className="note">Last error: {describeFailure(a.lastFailure)}</span>}
          </li>
        ))}
        {run.timers.map((t) => (
          <li key={t.timerId}>
            <strong>Timer {t.timerId}</strong>, {due(Date.parse(t.fireAt) - now, "fires")}
            <span className="note">
              <When iso={t.fireAt} />
            </span>
          </li>
        ))}
      </ul>
    </section>
  );
}

function Attempt({ activity: a, now }: { activity: ActivityView; now: number }) {
  const attempt = `attempt ${a.attempt}${a.maxAttempts ? ` of ${a.maxAttempts}` : ""}`;
  if (a.state === "running") return `${attempt} is running on ${a.workerId}`;
  const pause = a.availableAt ? Date.parse(a.availableAt) - now : 0;
  return pause > 0 ? `${attempt} ${due(pause, "starts")}` : `${attempt} waits for a free worker`;
}

function due(ms: number, verb: string): string {
  return ms > 0 ? `${verb} in ${formatRunning(Math.ceil(ms / 1_000) * 1_000)}` : `${verb} now`;
}
