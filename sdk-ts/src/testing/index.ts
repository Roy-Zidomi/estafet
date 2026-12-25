/**
 * Tools for testing workflows without a server.
 *
 * @module
 */
import type { ActivityContext, ActivityDefinition, AnyWorkflow, WorkflowDefinition } from "../define.js";
import { decide } from "../execution.js";
import { installGuards } from "../guards.js";
import { restoreHistory, type RecordedHistory } from "../history-file.js";
import { TestRun, type TestRunOptions } from "./test-run.js";

export { TestRun, type TestRunOptions } from "./test-run.js";
export type { RecordedEvent, RecordedHistory } from "../history-file.js";

/** Starts a workflow in memory. Nothing happens before the test calls settle(), advance() or result(). */
export function startTestRun<I, O>(definition: WorkflowDefinition<I, O>, options: TestRunOptions<I>): TestRun<O> {
  return new TestRun<O>(definition, options);
}

/** Replaces the function of an activity. Its name and its options stay the same. */
export function fake<I, O>(
  definition: ActivityDefinition<I, O>,
  run: (input: I, ctx: ActivityContext) => Promise<O> | O,
): ActivityDefinition<I, O> {
  return { ...definition, run: async (input, ctx) => run(input, ctx) };
}

/**
 * Checks that the current code still fits a recorded history, and throws a NondeterminismError if not. Export some
 * histories from production with RunHandle.exportHistory() and replay them in your tests: this finds a change that would
 * stop open runs before it is deployed.
 */
export async function replayHistory(definition: AnyWorkflow, recorded: RecordedHistory | string): Promise<void> {
  installGuards();
  const history = typeof recorded === "string" ? (JSON.parse(recorded) as RecordedHistory) : recorded;
  const { runId, workflowId } = history;
  await decide(definition, { runId, workflowId }, restoreHistory(history), Date.now());
}
