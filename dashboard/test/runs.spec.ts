import { expect, login, System, test } from "./system.js";
import { echo, failing, order } from "./workflows.js";

test.describe("D-01 list of runs", () => {
  test("filters by status, type, workflow id and time, and keeps the filter in the address", async ({
    system,
    operator: page,
  }) => {
    const [open, failed, done] = await Promise.all([
      system.run(order, { seat: "1A" }, "filter-open"),
      system.run(failing, { amount: 5 }, "filter-failed"),
      system.run(echo, "hello", "filter-done"),
    ]);
    await Promise.all([failed.result().catch(() => undefined), done.result()]);
    await system.age("filter-done", 3);
    const row = (id: string) => page.getByRole("row").filter({ has: page.getByRole("link", { name: id, exact: true }) });
    const filter = async (change: () => Promise<unknown>): Promise<void> => {
      await page.getByRole("button", { name: "Clear" }).click();
      await expect(page).toHaveURL("/");
      await change();
      await page.getByRole("button", { name: "Filter", exact: true }).click();
    };

    await page.goto("/?id=nothing");
    await expect(page.getByRole("heading", { name: "No run matches these filters" })).toBeVisible();

    await filter(() => page.getByLabel("Status").selectOption("Failed"));
    await expect(row(failed.id)).toContainText("Failed");
    await expect(row(open.id)).toBeHidden();
    await expect(page).toHaveURL("/?status=failed");

    await filter(() => page.getByLabel("Type").fill("order"));
    await expect(row(open.id)).toContainText("Running");
    await expect(row(failed.id)).toBeHidden();

    await filter(() => page.getByLabel("Workflow id").fill(done.id));
    await expect(row(done.id)).toContainText("Completed");
    await expect(page.getByRole("row")).toHaveCount(2); // with the header

    await filter(() => page.getByLabel("Started").selectOption("In the last hour"));
    await expect(row(open.id)).toBeVisible();
    await expect(row(done.id)).toBeHidden();

    const day = (ago: number): string => new Date(Date.now() - ago * 86_400_000).toISOString().slice(0, 16);
    await filter(async () => {
      await page.getByLabel("Started").selectOption("Between…");
      await page.getByLabel("From").fill(day(4));
      await page.getByLabel("To", { exact: true }).fill(day(2));
    });
    await expect(row(done.id)).toBeVisible();
    await expect(row(open.id)).toBeHidden();
    await page.reload();
    await expect(page.getByLabel("From")).toHaveValue(day(4));
    await expect(row(done.id)).toBeVisible();
  });

  test("shows 50 runs per page", async ({ system, operator: page }) => {
    const ids = Array.from({ length: 53 }, (_, n) => `page-${String(n).padStart(2, "0")}`);
    for (const id of ids) await system.run(echo, "x", id);
    await page.goto("/?type=echo");
    const names = page.getByRole("rowheader").getByRole("link");
    await expect(names).toHaveCount(50);
    const first = await names.allTextContents();
    await page.getByRole("link", { name: "Older runs" }).click();
    await expect(names).not.toHaveCount(50);
    const all = [...first, ...(await names.allTextContents())].filter((id) => id.startsWith("page-"));
    expect(all).toEqual(ids.toReversed());
    await page.getByRole("link", { name: "Back to the newest" }).click();
    await expect(names).toHaveCount(50);
  });

  test("is updated without a reload", async ({ system, operator: page }) => {
    await page.goto("/?id=live");
    await expect(page.getByRole("heading", { name: "No run matches these filters" })).toBeVisible();
    const run = await system.run(order, { seat: "2B" }, "live");
    await expect(page.getByRole("link", { name: "live" })).toBeVisible();
    await expect(page.getByRole("table")).toContainText("Running");
    await run.cancel();
    await expect(page.getByRole("table")).toContainText("Cancelled");
  });
});

test("the list says when there is nothing, when it is loading, and when Estafet does not answer", async ({ page }) => {
  test.setTimeout(60_000);
  const own = await System.start();
  try {
    const { cluster } = own;
    await login(page, own.url);
    await expect(page.getByRole("heading", { name: "There are no runs yet" })).toBeVisible();

    await own.run(echo, "x", "before");
    await expect(page.getByRole("link", { name: "before" })).toBeVisible();

    // A frozen server: the connection is open, but there is no answer.
    cluster.server(0).child.kill("SIGSTOP");
    await page.reload({ waitUntil: "commit" });
    await expect(page.getByRole("status")).toHaveText("Loading");
    cluster.server(0).child.kill("SIGCONT");
    await expect(page.getByRole("link", { name: "before" })).toBeVisible();

    await cluster.server(0).kill();
    const problem = page.getByRole("alert").filter({ hasText: "The Estafet servers do not answer." });
    await expect(problem).toContainText("This is the state of");
    await expect(page.getByRole("link", { name: "before" })).toBeVisible(); // old data is better than none
    await page.reload();
    await expect(problem).toBeVisible();
    await expect(page.getByRole("link", { name: "before" })).toBeHidden();

    await cluster.startServer(0);
    await page.getByRole("button", { name: "Try again now" }).click();
    await expect(page.getByRole("link", { name: "before" })).toBeVisible();
    await expect(problem).toBeHidden();
  } finally {
    await own.cluster.destroy();
  }
});
