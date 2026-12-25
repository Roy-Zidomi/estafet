import { expect, test } from "./system.js";
import { broken, echo, failing, long, order, paid, retrying } from "./workflows.js";

test.describe("D-02 page of a run", () => {
  test("shows input, result, steps and every event, and follows the run while it is open", async ({ system, operator: page }) => {
    const run = await system.run(order, { seat: "7C" });
    await page.goto(run.path);
    await expect(page.getByRole("heading", { level: 1 })).toHaveText(run.id);
    const summary = page.locator(".summary");
    await expect(summary).toContainText("Running");
    await expect(page.getByLabel("Input as JSON")).toHaveText(/"seat": "7C"/);
    await expect(page.getByRole("region", { name: "Result", exact: true })).toContainText("Not finished yet");
    const waiting = page.getByRole("region", { name: "Waiting for" });
    await expect(waiting).toContainText(/Timer 1, fires in 14 min \d+ s/);
    const step = (name: string) => page.getByRole("table").getByRole("row").filter({ hasText: name });
    await expect(step("reserve")).toContainText("Completed");
    await expect(step("Timer, 15 min")).toContainText("Waiting");

    await run.signal(paid, { payment: "P-1" });
    await expect(summary).toContainText("Completed");
    await expect(page.getByLabel("Result as JSON")).toHaveText(/"ticket": "ticket for 7C"/);
    await expect(waiting).toBeHidden();
    await expect(step("Timer, 15 min")).toContainText("Dropped");
    await expect(step("paid")).toContainText("Received");
    await expect(step("issue")).toContainText("Completed");

    const events = page.getByRole("region", { name: "History" }).getByRole("listitem");
    const recorded = await run.events();
    await expect(events).toHaveCount(recorded.filter((e) => e.type !== "workflowTaskCompleted").length);
    await page.getByLabel("Show when the workflow code decided").check();
    await expect(events).toHaveCount(recorded.length);
    await events.filter({ hasText: "Signal received" }).locator("summary").click();
    await expect(events.filter({ hasText: "Signal received" })).toContainText('"payment": "P-1"');
  });

  test("shows an activity that waits for its next attempt, with the last error", async ({ system, operator: page }) => {
    const run = await system.run(retrying, undefined);
    await page.goto(run.path);
    const waiting = page.getByRole("region", { name: "Waiting for" });
    await expect(waiting).toContainText(/call, attempt 2 of 5 starts in \d+ min/);
    await expect(waiting).toContainText("Last error: LineBusy: The line is busy");

    // An update without news keeps everything that is on the page.
    const events = page.getByRole("region", { name: "History" }).getByRole("listitem");
    for (let round = 0; round < 2; round++) {
      await page.waitForResponse("**/api/runs/**");
      await page.waitForTimeout(200);
      expect(await events.allTextContents()).toEqual([
        expect.stringContaining("Run started"),
        expect.stringContaining("Activity scheduled"),
      ]);
    }
  });

  test("shows why a run has failed", async ({ system, operator: page }) => {
    const run = await system.run(failing, { amount: 42 });
    await page.goto(run.path);
    const failure = page.getByRole("region", { name: "Why it failed" });
    await expect(failure).toContainText("CardRefused: The card was refused");
    await expect(failure).toContainText('"amount": 42');
  });

  test("shows workflow code that cannot go on", async ({ system, operator: page }) => {
    const run = await system.run(broken, undefined);
    await page.goto(run.path);
    const waiting = page.getByRole("region", { name: "Waiting for" });
    await expect(waiting).toContainText("A fix of the workflow code. DeterminismError: ");
    await expect(waiting).toContainText("ctx.now()");
  });

  test("shortens long payloads and long histories", async ({ system, operator: page }) => {
    const big = await system.run(echo, "x".repeat(200_000));
    await big.result();
    await page.goto(big.path);
    await expect(page.getByRole("region", { name: "Result", exact: true })).toContainText("The whole value has 200 kB");
    expect((await page.content()).length).toBeLessThan(200_000);

    const many = await system.run(long, { steps: 110 });
    await many.result();
    await page.goto(many.path);
    const events = page.getByRole("region", { name: "History" }).getByRole("listitem");
    await expect(events).toHaveCount(200);
    await page.getByRole("button", { name: "Show 22 earlier events" }).click(); // 1 + 2 * 110 + 1
    await expect(events).toHaveCount(222);
  });

  test("says when there is no such run", async ({ operator: page }) => {
    for (const id of ["00000000-0000-4000-8000-000000000000", "nonsense"]) {
      await page.goto(`/runs/${id}`);
      await expect(page.getByRole("heading", { name: "There is no such run" })).toBeVisible();
    }
  });
});
