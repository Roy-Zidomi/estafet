import { createHmac } from "node:crypto";

import { API_KEY } from "../../sdk-ts/test/support/cluster.js";
import { expect, login, PASSWORD, test } from "./system.js";
import { order } from "./workflows.js";

test.describe("D-04 login", () => {
  test("nothing can be seen or done without a session", async ({ system, page, request, context }) => {
    const run = await system.run(order, { seat: "5A" });
    for (const path of ["/", "/?status=failed", run.path, "/runs/nonsense", "/anything"]) {
      await page.goto(path);
      await expect(page).toHaveURL(path === "/" ? "/login" : `/login?next=${encodeURIComponent(path)}`);
    }
    for (const path of ["/api/runs", `/api${run.path}`]) {
      const response = await request.get(path);
      expect(response.status()).toBe(401);
      expect(await response.json()).toEqual({ error: "Please log in again" });
    }
    // Calls of server actions go past the first check. Everybody can call the login action, and the answer to an action
    // contains the page that it was sent to.
    await page.goto("/login");
    const [attempt] = await Promise.all([
      page.waitForRequest((r) => r.method() === "POST"),
      page
        .getByLabel("Password")
        .fill("wrong")
        .then(() => page.keyboard.press("Enter")),
    ]);
    const { "next-action": action = "", "content-type": type = "" } = await attempt.allHeaders();
    expect(action).not.toBe("");
    for (const path of ["/", run.path, "/api/runs", `/api${run.path}`]) {
      const response = await request.post(path, {
        headers: { "next-action": action, "content-type": type },
        data: attempt.postDataBuffer() ?? "",
      });
      expect(await response.text(), path).not.toContain(run.id);
    }

    // A real action, but the session ends before it is sent.
    await login(page, run.path);
    await page.getByRole("button", { name: "Cancel run" }).click();
    await context.clearCookies();
    await page.getByRole("dialog").getByRole("button", { name: "Cancel run" }).click();
    await expect(page).toHaveURL(`/login?next=${encodeURIComponent(run.path)}`);
    expect((await run.describe()).cancelRequested).toBe(false);
  });

  test("only the right password opens it, and only for this site", async ({ system, page }) => {
    const run = await system.run(order, { seat: "5B" });
    await page.goto(run.path);
    await page.getByLabel("Password").fill("wrong");
    await page.getByRole("button", { name: "Log in" }).click();
    await expect(page.getByRole("alert").filter({ hasText: "That is not the password." })).toBeVisible();
    await page.getByLabel("Password").fill(PASSWORD);
    await page.getByRole("button", { name: "Log in" }).click();
    await expect(page).toHaveURL(run.path);

    await page.getByRole("button", { name: "Log out" }).click();
    await expect(page).toHaveURL("/login");
    await page.goBack();
    await page.reload();
    await expect(page).toHaveURL(/\/login/);

    for (const next of ["//example.com", "/\\example.com", "https://example.com", "javascript:alert(1)"]) {
      await page.context().clearCookies();
      await login(page, `/login?next=${encodeURIComponent(next)}`);
      await expect(page).toHaveURL("/");
    }
  });

  test("a session cannot be forged or used for ever", async ({ system, page, playwright }) => {
    await login(page);
    const [cookie] = await page.context().cookies();
    expect(cookie).toMatchObject({ httpOnly: true, sameSite: "Lax" });
    const [expires = "", signature = ""] = (cookie?.value ?? "").split(".");
    const later = String(Number(expires) + 86_400_000);
    const sign = (text: string): string =>
      createHmac("sha256", `${API_KEY}\n${PASSWORD}`).update(`estafet dashboard session ${text}`).digest("base64url");
    const status = async (value: string): Promise<number> => {
      const request = await playwright.request.newContext({
        baseURL: system.url,
        extraHTTPHeaders: { cookie: `${cookie?.name}=${value}` },
      });
      const response = await request.get("/api/runs");
      await request.dispose();
      return response.status();
    };
    expect(await status(`${expires}.${signature}`)).toBe(200);
    expect(await status(`${expires}.${sign(expires)}`)).toBe(200);
    expect(await status(`${later}.${signature}`)).toBe(401);
    expect(await status(`${expires}.${signature.slice(0, -4)}AAAA`)).toBe(401);
    expect(await status(`${expires}.`)).toBe(401);
    expect(await status(signature)).toBe(401);
    expect(await status(`1000.${sign("1000")}`)).toBe(401); // a good signature, but over
  });

  test("neither the API key nor the password reaches the browser", async ({ system, page }) => {
    const secrets = [API_KEY, PASSWORD].flatMap((s) => [
      s,
      encodeURIComponent(s),
      Buffer.from(s).toString("base64"),
      Buffer.from(s).toString("hex"),
    ]);
    const seen = new Map<string, Promise<string>>();
    page.on("response", (response) => {
      const text = async (): Promise<string> => {
        const body = await response.body().catch(() => Buffer.alloc(0)); // redirects have none
        return `${JSON.stringify(await response.allHeaders())}\n${body.toString("latin1")}`;
      };
      seen.set(`${seen.size} ${response.request().method()} ${response.url()}`, text());
    });
    const run = await system.run(order, { seat: "6A" });
    await login(page);
    await page.goto(run.path);
    await page.getByRole("button", { name: "Send signal" }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Name").fill("paid");
    await dialog.getByLabel("Payload").fill('{"payment": "P-1"}');
    await dialog.getByRole("button", { name: "Continue" }).click();
    await dialog.getByRole("button", { name: "Send signal" }).click();
    await expect(page.locator(".summary")).toContainText("Completed");
    await page.goto("/runs/nonsense");
    await system.cluster.server(0).kill();
    await page.goto(run.path);
    await expect(page.getByRole("alert").filter({ hasText: "do not answer" })).toBeVisible();
    await system.cluster.startServer(0);

    const kinds = [...seen.keys()].join("\n");
    for (const kind of [/POST .*\/login/, /POST .*\/runs\//, /GET .*\/api\/runs\//, /GET .*\.js/, /GET .*\.css/]) {
      expect(kinds).toMatch(kind);
    }
    for (const [name, text] of seen) {
      for (const secret of secrets) expect((await text).includes(secret), `${name} contains a secret`).toBe(false);
    }
  });
});
