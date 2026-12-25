import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { test as base, expect, type Page } from "@playwright/test";

import type { RunHandle, WorkflowDefinition } from "../../sdk-ts/src/index.js";
import { Cluster, freePort, waitForOutput } from "../../sdk-ts/test/support/cluster.js";
import { TASK_QUEUE } from "./workflows.js";

export const PASSWORD = "a password for tests";

const DASHBOARD = fileURLToPath(new URL("../.next/standalone/dashboard/server.js", import.meta.url));
const WORKER = fileURLToPath(new URL("worker.ts", import.meta.url));

/** Real servers, a real worker and the dashboard as it is shipped, each in a process of its own. */
export class System {
  private constructor(
    readonly cluster: Cluster,
    readonly url: string,
  ) {}

  static async start(): Promise<System> {
    if (!existsSync(DASHBOARD)) throw new Error(`${DASHBOARD} is missing: run "make build" first`);
    const cluster = await Cluster.create(1);
    const port = await freePort();
    const env = { HOSTNAME: "127.0.0.1", PORT: String(port), DASHBOARD_PASSWORD: PASSWORD };
    await waitForOutput(cluster.startNode("dashboard", DASHBOARD, env), "Ready in");
    cluster.startNode("worker", WORKER);
    return new System(cluster, `http://127.0.0.1:${port}`);
  }

  async run<I, O>(
    definition: WorkflowDefinition<I, O>,
    input: I,
    workflowId = `${definition.name}-${randomUUID()}`,
  ): Promise<Run<O>> {
    const handle = await this.cluster.client.start(definition, { workflowId, taskQueue: TASK_QUEUE, input });
    return Object.assign(handle, { id: workflowId, path: `/runs/${handle.runId}` });
  }

  /** Puts the start of runs into the past. */
  async age(workflowIds: string, days: number): Promise<void> {
    await this.cluster.db.query("UPDATE runs SET created_at = created_at - make_interval(days => $2) WHERE workflow_id LIKE $1", [
      workflowIds,
      days,
    ]);
  }
}

type Run<O> = RunHandle<O> & { id: string; path: string };

/** `system` is shared by the tests of one Playwright process. `operator` is a page with a session. */
export const test = base.extend<{ operator: Page }, { system: System }>({
  system: [
    // eslint-disable-next-line no-empty-pattern -- Playwright reads the names of the needed fixtures from the pattern.
    async ({}, use) => {
      const system = await System.start();
      await use(system);
      await system.cluster.destroy();
    },
    { scope: "worker", timeout: 60_000 },
  ],
  baseURL: ({ system }, use) => use(system.url),
  operator: async ({ page }, use) => {
    await login(page);
    await use(page);
  },
});

export async function login(page: Page, url = "/"): Promise<void> {
  await page.goto(url);
  await page.getByLabel("Password").fill(PASSWORD);
  await page.getByRole("button", { name: "Log in" }).click();
  await expect(page.getByRole("button", { name: "Log out" })).toBeVisible();
}

export { expect };
