"use server";

import { RunClosedError } from "@estafet/sdk";

import { requireSession } from "@/lib/auth";
import { estafet, explain } from "@/lib/estafet";

/** The outcome of an action. `at` tells two equal messages apart. */
export type Outcome = { ok: boolean; message: string; at: number } | null;

const text = (form: FormData, name: string): string => {
  const value = form.get(name);
  return typeof value === "string" ? value.trim() : "";
};
const outcome = (ok: boolean, message: string): Outcome => ({ ok, message, at: Date.now() });

export async function sendSignal(_: Outcome, form: FormData): Promise<Outcome> {
  await requireSession(`/runs/${text(form, "runId")}`);
  const [name, payload, signalId] = [text(form, "name"), text(form, "payload"), text(form, "signalId")];
  if (!name || !signalId) return outcome(false, "A signal needs a name and an id.");
  let value: unknown = true;
  try {
    if (payload) value = JSON.parse(payload);
  } catch (error) {
    return outcome(false, `The payload is not valid JSON: ${(error as Error).message}`);
  }
  try {
    const { duplicate } = await estafet().run(text(form, "runId")).signal<unknown>({ kind: "signal", name }, value, { signalId });
    return outcome(
      true,
      duplicate ? "The run already has a signal with this id. Nothing has changed." : `Signal ${name} was sent.`,
    );
  } catch (error) {
    return outcome(false, error instanceof RunClosedError ? "The run has ended in the meantime." : explain(error));
  }
}

export async function cancelRun(_: Outcome, form: FormData): Promise<Outcome> {
  await requireSession(`/runs/${text(form, "runId")}`);
  try {
    await estafet().run(text(form, "runId")).cancel(text(form, "reason"));
    return outcome(true, "The run was asked to stop. It ends after its compensations.");
  } catch (error) {
    return outcome(false, error instanceof RunClosedError ? "The run has ended in the meantime." : explain(error));
  }
}
