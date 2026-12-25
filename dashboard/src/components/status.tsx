import type { StepState } from "@/lib/steps";
import type { RunStatus } from "@/lib/views";

type State = RunStatus | StepState;

/** One shape per state, so that nobody has to tell the colours apart. */
const SHAPES: Record<State, React.ReactNode> = {
  completed: <path d="M4 8.5l2.7 2.7L12 5.5" />,
  failed: <path d="M5 5l6 6M11 5l-6 6" />,
  cancelled: <path d="M4.5 8h7" />,
  running: <path d="M6.5 5l4.5 3-4.5 3z" className="solid" />,
  waiting: <path d="M8 4.5V8l2.2 1.5" />,
  received: <path d="M8 4.5v6M5.5 8.5L8 11l2.5-2.5" />,
};

const LABELS: Record<State, string> = {
  completed: "Completed",
  failed: "Failed",
  cancelled: "Cancelled",
  running: "Running",
  waiting: "Waiting",
  received: "Received",
};

export function Status({ state, label }: { state: State; label?: string }) {
  return (
    <span className="status" data-state={state}>
      <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true">
        <circle cx="8" cy="8" r="7" />
        {SHAPES[state]}
      </svg>
      {label ?? LABELS[state]}
    </span>
  );
}
