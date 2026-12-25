"use client";

import { useActionState, useEffect, useEffectEvent, useId, useLayoutEffect, useRef, useState } from "react";

import { cancelRun, sendSignal, type Outcome } from "@/app/(app)/runs/[runId]/actions";

/** The two things that an operator can do with an open run. Both ask before they do it. */
export function Actions({
  runId,
  workflowId,
  signals,
  cancelRequested,
  onDone,
}: {
  runId: string;
  workflowId: string;
  /** Names of signals that this run has received before, as suggestions. */
  signals: string[];
  cancelRequested: boolean;
  onDone: (message: string) => void;
}) {
  const [open, setOpen] = useState<"signal" | "cancel" | null>(null);
  const close = (): void => setOpen(null);
  const done = (message: string): void => {
    close();
    onDone(message);
  };
  return (
    <div className="actions">
      <button type="button" onClick={() => setOpen("signal")}>
        Send signal
      </button>
      <button type="button" className="danger" onClick={() => setOpen("cancel")} disabled={cancelRequested}>
        {cancelRequested ? "Cancellation requested" : "Cancel run"}
      </button>
      {open === "signal" && <SignalDialog {...{ runId, workflowId, signals }} onClose={close} onDone={done} />}
      {open === "cancel" && <CancelDialog {...{ runId, workflowId }} onClose={close} onDone={done} />}
    </div>
  );
}

interface DialogProps {
  runId: string;
  workflowId: string;
  onClose: () => void;
  onDone: (message: string) => void;
}

function SignalDialog({ runId, workflowId, signals, onClose, onDone }: DialogProps & { signals: string[] }) {
  const [outcome, send, sending] = useOutcome(sendSignal, onDone);
  const [review, setReview] = useState(false);
  const [name, setName] = useState("");
  const [payload, setPayload] = useState("");
  // Fixed for as long as the dialog is open, so pressing the button twice sends one signal.
  const [signalId, setSignalId] = useState(randomId);
  const invalid = jsonError(payload);
  const list = useId();
  return (
    <Dialog title={review ? "Send this signal?" : "Send a signal"} onClose={onClose}>
      <form
        action={send}
        onSubmit={(event) => {
          if (review) return;
          event.preventDefault();
          if (!invalid) setReview(true);
        }}
      >
        <input type="hidden" name="runId" value={runId} />
        {review ? (
          <>
            <p>
              The run <strong>{workflowId}</strong> receives the signal <strong>{name}</strong> and reacts to it at once. A signal
              cannot be taken back.
            </p>
            <pre className="json">{payload.trim() || "No payload"}</pre>
            <input type="hidden" name="name" value={name} />
            <input type="hidden" name="payload" value={payload} />
            <input type="hidden" name="signalId" value={signalId} />
          </>
        ) : (
          <>
            <label>
              Name
              <input
                value={name}
                onChange={(e) => setName(e.target.value)}
                list={list}
                required
                autoComplete="off"
                spellCheck={false}
              />
            </label>
            <datalist id={list}>
              {signals.map((s) => (
                <option key={s} value={s} />
              ))}
            </datalist>
            <label>
              Payload, as JSON
              <textarea
                value={payload}
                onChange={(e) => setPayload(e.target.value)}
                rows={5}
                spellCheck={false}
                aria-invalid={invalid !== null}
                aria-describedby={`${list}-payload`}
              />
            </label>
            <p id={`${list}-payload`} className={invalid ? "wrong" : "quiet"}>
              {invalid ?? "Leave it empty for a signal without data."}
            </p>
            <label>
              Signal id
              <input
                value={signalId}
                onChange={(e) => setSignalId(e.target.value)}
                required
                autoComplete="off"
                spellCheck={false}
              />
            </label>
            <p className="quiet">The run ignores a signal whose id it already knows.</p>
          </>
        )}
        <Failure outcome={outcome} />
        <div className="buttons">
          <button type="button" className="plain" onClick={review ? () => setReview(false) : onClose}>
            {review ? "Back" : "Close"}
          </button>
          <button key={String(review)} type="submit" disabled={sending || invalid !== null} autoFocus={review}>
            {review ? (sending ? "Sending…" : "Send signal") : "Continue"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

function CancelDialog({ runId, workflowId, onClose, onDone }: DialogProps) {
  const [outcome, cancel, sending] = useOutcome(cancelRun, onDone);
  return (
    <Dialog title="Cancel this run?" onClose={onClose}>
      <form action={cancel}>
        <input type="hidden" name="runId" value={runId} />
        <p>
          The run <strong>{workflowId}</strong> stops at the next safe point. It then undoes what it has done so far, if its code
          says so. This cannot be taken back.
        </p>
        <label>
          Reason (optional)
          <input name="reason" maxLength={500} autoComplete="off" />
        </label>
        <Failure outcome={outcome} />
        <div className="buttons">
          <button type="button" className="plain" onClick={onClose}>
            Keep it running
          </button>
          <button type="submit" className="danger" disabled={sending}>
            {sending ? "Cancelling…" : "Cancel run"}
          </button>
        </div>
      </form>
    </Dialog>
  );
}

/** Calls onDone when the action has succeeded. */
function useOutcome(
  action: (previous: Outcome, form: FormData) => Promise<Outcome>,
  onDone: (message: string) => void,
): [Outcome, (form: FormData) => void, boolean] {
  const [outcome, run, pending] = useActionState(action, null);
  const done = useEffectEvent(onDone);
  useEffect(() => {
    if (outcome?.ok) done(outcome.message);
  }, [outcome]);
  return [outcome, run, pending];
}

function Failure({ outcome }: { outcome: Outcome }) {
  return (
    <p className="wrong" role="alert">
      {outcome && !outcome.ok ? outcome.message : ""}
    </p>
  );
}

/** The browser keeps the focus inside, closes it with Escape, and gives the focus back afterwards. */
function Dialog({ title, onClose, children }: { title: string; onClose: () => void; children: React.ReactNode }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const heading = useId();
  // A layout effect, because the browser only gives the focus back if the dialog is closed while it is still in the page.
  useLayoutEffect(() => {
    const element = dialog.current;
    element?.showModal();
    return () => element?.close();
  }, []);
  return (
    <dialog
      ref={dialog}
      aria-labelledby={heading}
      onCancel={(event) => {
        event.preventDefault();
        onClose();
      }}
    >
      <h2 id={heading}>{title}</h2>
      {children}
    </dialog>
  );
}

function jsonError(text: string): string | null {
  if (text.trim() === "") return null;
  try {
    JSON.parse(text);
    return null;
  } catch (error) {
    return `This is not valid JSON: ${(error as Error).message}`;
  }
}

/** crypto.randomUUID only exists on https and localhost. */
function randomId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(12)), (byte) => byte.toString(16).padStart(2, "0")).join("");
}
