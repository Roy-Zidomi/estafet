import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";

import { expect, login, test } from "./system.js";
import { broken, failing, order } from "./workflows.js";

/** Checks the rules of WCAG 2.2 AA that a program can check, for example contrast, names and roles. */
async function check(page: Page, what: string): Promise<void> {
  const tags = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"];
  const { violations } = await new AxeBuilder({ page }).withTags(tags).analyze();
  expect(
    violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.html).join(", ")}`),
    what,
  ).toEqual([]);
}

for (const colorScheme of ["light", "dark"] as const) {
  test(`all pages and dialogs are accessible in the ${colorScheme} theme`, async ({ system, page }) => {
    const [open, failed, stuck] = await Promise.all([
      system.run(order, { seat: "1A" }),
      system.run(failing, { amount: 1 }),
      system.run(broken, undefined),
    ]);
    await page.emulateMedia({ colorScheme });
    await page.goto("/");
    await check(page, "login");
    await login(page);
    await expect(page.getByRole("table")).toBeVisible();
    await check(page, "list");
    await page.goto(open.path);
    await expect(page.getByRole("region", { name: "Waiting for" })).toContainText("Timer 1");
    await page.getByRole("listitem").filter({ hasText: "Activity completed" }).locator("summary").click();
    await check(page, "open run");
    await page.getByRole("button", { name: "Send signal" }).click();
    await page.getByLabel("Name").fill("paid");
    await page.getByLabel("Payload").fill("{");
    await check(page, "signal dialog");
    await page.getByLabel("Payload").fill("{}");
    await page.getByRole("button", { name: "Continue" }).click();
    await check(page, "confirmation");
    await page.keyboard.press("Escape");
    await page.getByRole("button", { name: "Cancel run" }).click();
    await check(page, "cancel dialog");
    for (const [run, text] of [
      [failed, "CardRefused"],
      [stuck, "DeterminismError"],
    ] as const) {
      await page.goto(run.path);
      await expect(page.getByRole("main")).toContainText(text);
      await check(page, text);
    }
    await page.goto("/runs/nonsense");
    await expect(page.getByRole("heading", { name: "There is no such run" })).toBeVisible();
    await check(page, "no such run");
  });
}
