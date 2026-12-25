import { expect, test } from "./system.js";
import { order } from "./workflows.js";

test.describe("D-03 signals and cancellation", () => {
  test("sends a signal with the keyboard only, after a confirmation", async ({ system, operator: page }) => {
    const run = await system.run(order, { seat: "3A" });
    await page.goto(run.path);
    await expect(page.getByRole("region", { name: "Waiting for" })).toContainText("Timer 1");
    const press = (...keys: string[]) => keys.reduce((done, key) => done.then(() => page.keyboard.press(key)), Promise.resolve());
    const button = page.getByRole("button", { name: "Send signal" });

    while (!(await button.evaluate((b) => b === document.activeElement))) await press("Tab");
    await press("Enter");
    const dialog = page.getByRole("dialog");
    await expect(dialog).toHaveAccessibleName("Send a signal");
    await page.keyboard.type("paid");
    await press("Tab");
    await page.keyboard.type('{"payment": ');
    await press("Tab", "Enter");
    await expect(dialog).toContainText("This is not valid JSON");
    await press("Shift+Tab");
    await page.keyboard.type('"P-9"}');
    await press("Tab", "Enter");
    await expect(dialog).toHaveAccessibleName("Send this signal?");
    await expect(dialog).toContainText('{"payment": "P-9"}');
    expect((await run.events()).some((e) => e.type === "signalReceived")).toBe(false);
    await press("Enter");

    await expect(dialog).toBeHidden();
    await expect(page.getByRole("status")).toHaveText("Signal paid was sent.");
    await expect(page.locator(".summary")).toContainText("Completed");
    const signals = (await run.events()).filter((e) => e.type === "signalReceived");
    expect(signals.map((e) => e.attributes)).toEqual([
      { signalName: "paid", signalId: expect.stringMatching(/^[0-9a-f]{24}$/), payload: { payment: "P-9" } },
    ]);
  });

  test("closes a dialog with Escape and gives the focus back", async ({ system, operator: page }) => {
    const run = await system.run(order, { seat: "3B" });
    await page.goto(run.path);
    for (const name of ["Send signal", "Cancel run"]) {
      const button = page.getByRole("button", { name });
      await button.click();
      await expect(page.getByRole("dialog")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(page.getByRole("dialog")).toBeHidden();
      await expect(button).toBeFocused();
    }
    expect((await run.describe()).cancelRequested).toBe(false);
  });

  test("cancels a run only after a confirmation, and shows its compensation", async ({ system, operator: page }) => {
    const run = await system.run(order, { seat: "4A" });
    await page.goto(run.path);
    await expect(page.getByRole("region", { name: "Waiting for" })).toContainText("Timer 1");
    await page.getByRole("button", { name: "Cancel run" }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByRole("button", { name: "Keep it running" }).click();
    await expect(dialog).toBeHidden();
    expect((await run.describe()).cancelRequested).toBe(false);

    await page.getByRole("button", { name: "Cancel run" }).click();
    await dialog.getByLabel("Reason").fill("The bus broke down");
    await dialog.getByRole("button", { name: "Cancel run" }).click();
    await expect(page.locator(".summary")).toContainText("Cancelled");
    const steps = page.getByRole("table").getByRole("row");
    await expect(steps.filter({ hasText: "Cancellation" })).toContainText("The bus broke down");
    await expect(steps.filter({ hasText: "release" })).toContainText("Completed");
    await expect(page.getByRole("button", { name: "Cancel run" })).toBeHidden();
  });

  test("explains what went wrong if the run ends before the signal arrives", async ({ system, operator: page }) => {
    const run = await system.run(order, { seat: "4B" });
    await page.goto(run.path);
    await page.getByRole("button", { name: "Send signal" }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Name").fill("paid");
    await dialog.getByRole("button", { name: "Continue" }).click();
    // The page does not hear about the end of the run, as if it had happened just now.
    await page.route("**/api/runs/**", (route) => route.abort());
    await run.cancel();
    await run.result().catch(() => undefined);
    await dialog.getByRole("button", { name: "Send signal" }).click();
    await expect(dialog.getByRole("alert")).toHaveText("The run has ended in the meantime.");
  });
});
