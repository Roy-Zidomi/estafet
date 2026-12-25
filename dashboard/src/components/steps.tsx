"use client";

import { formatDuration, formatRunning, formatTick, ticks } from "@/lib/format";
import type { Step, StepState } from "@/lib/steps";

import { Status } from "./status";
import { useTail } from "./tail";

const LABELS: Partial<Record<`${Step["kind"]}-${StepState}`, string>> = {
  "timer-completed": "Fired",
  "timer-cancelled": "Dropped",
  "cancel-received": "Requested",
};

/** The steps of a run on a time axis. Everything that the bars show is in the columns, too. */
export function Steps({ steps, start, end }: { steps: readonly Step[]; start: number; end: number }) {
  const [shown, more] = useTail(steps, "steps");
  const total = Math.max(1, end - start);
  const position = (time: number): number => (Math.min(Math.max(time - start, 0), total) / total) * 100;
  return (
    <>
      {more}
      <div className="scroll">
        <table className="steps">
          <caption className="hidden">Steps of this run, in the order in which they began</caption>
          <thead>
            <tr>
              <th scope="col">Step</th>
              <th scope="col">State</th>
              <th scope="col" className="number">
                Began at
              </th>
              <th scope="col" className="number">
                Took
              </th>
              <th scope="col" className="track">
                <span className="hidden">On the time axis</span>
                <span className="axis" aria-hidden="true">
                  {ticks(total).map((tick) => (
                    <span key={tick} style={{ left: `${(tick / total) * 100}%` }}>
                      {formatTick(tick)}
                    </span>
                  ))}
                </span>
              </th>
            </tr>
          </thead>
          <tbody>
            {shown.map((step) => (
              <tr key={step.id}>
                <th scope="row">
                  {step.name}
                  {step.note && <span className="note">{step.note}</span>}
                </th>
                <td>
                  <Status state={step.state} {...label(step)} />
                  {step.attempts !== null && step.attempts > 1 && <span className="note">attempt {step.attempts}</span>}
                </td>
                <td className="number">{formatDuration(step.start - start)}</td>
                <td className="number">{duration(step, end)}</td>
                <td className="track">
                  <span className="lane" aria-hidden="true">
                    <span
                      className={step.end === step.start ? "mark" : "bar"}
                      data-kind={step.kind}
                      data-state={step.state}
                      style={{ left: `${position(step.start)}%`, width: `${position(step.end ?? end) - position(step.start)}%` }}
                    />
                  </span>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}

function duration(step: Step, now: number): string {
  if (step.end === null) return formatRunning(now - step.start);
  return step.end === step.start ? "" : formatDuration(step.end - step.start);
}

function label(step: Step): { label?: string } {
  const text = LABELS[`${step.kind}-${step.state}`];
  return text ? { label: text } : {};
}
