import { AsyncLocalStorage } from "node:async_hooks";

import { DeterminismError, type EstafetError } from "./errors.js";

/** What the guards need to know about the workflow that is currently running. */
export interface GuardedExecution {
  /** Remembers the violation, so that the workflow task fails even if the workflow code catches the error. */
  reportViolation(error: EstafetError): void;
}

/** The scope in which workflow code runs. It follows the code through every await. */
export interface WorkflowScope {
  readonly execution: GuardedExecution;
  /** True inside ctx.shield: cancelling the run does not interrupt this code. */
  readonly shielded: boolean;
}

export const workflowScope = new AsyncLocalStorage<WorkflowScope>();

function forbid(what: string, instead: string): void {
  const scope = workflowScope.getStore();
  if (!scope) return;
  const error = new DeterminismError(
    `${what} gives a different result on every replay and cannot be used in a workflow. ${instead}`,
  );
  scope.execution.reportViolation(error);
  throw error;
}

/* eslint-disable @typescript-eslint/no-explicit-any */
function guard<T extends object>(target: T, key: keyof T & string, what: string, instead: string): void {
  const original = target[key] as (...args: any[]) => any;
  const guarded = function (this: unknown, ...args: any[]): any {
    forbid(what, instead);
    return Reflect.apply(original, this, args);
  };
  // Keep properties such as setTimeout[util.promisify.custom].
  Object.defineProperties(guarded, Object.getOwnPropertyDescriptors(original));
  target[key] = guarded as T[keyof T & string];
}
/* eslint-enable @typescript-eslint/no-explicit-any */

let installed = false;

/**
 * Wraps global functions that are not deterministic. Outside of workflow code they work as before.
 *
 * This catches the common mistakes, not all of them. It does not see: references that a library saved before the SDK was
 * loaded, modules such as node:fs or node:crypto, process.env, and variables that several runs share.
 */
export function installGuards(): void {
  if (installed) return;
  installed = true;

  const useNow = "Use ctx.now().";
  guard(Date, "now", "Date.now()", useNow);
  guard(performance, "now", "performance.now()", useNow);
  globalThis.Date = new Proxy(Date, {
    construct(target, args, newTarget) {
      if (args.length === 0) forbid("new Date() without arguments", "Use new Date(ctx.now()).");
      return Reflect.construct(target, args, newTarget) as object;
    },
    apply(target, thisArg, args) {
      forbid("Date()", useNow);
      return Reflect.apply(target, thisArg, args) as string;
    },
  });
  guard(Math, "random", "Math.random()", "Use ctx.random().");
  guard(crypto, "randomUUID", "crypto.randomUUID()", "Use ctx.uuid().");
  guard(crypto, "getRandomValues", "crypto.getRandomValues()", "Use ctx.random() or ctx.uuid().");
  guard(globalThis, "setTimeout", "setTimeout()", "Use ctx.sleep().");
  guard(globalThis, "setInterval", "setInterval()", "Use a loop with ctx.sleep().");
  guard(globalThis, "setImmediate", "setImmediate()", "Workflow code does not need it.");
  guard(globalThis, "fetch", "fetch()", "Call other systems from an activity.");
}
