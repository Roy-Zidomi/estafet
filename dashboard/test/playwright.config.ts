import { defineConfig } from "@playwright/test";

process.env.ESTAFET_TEST_FIRST_PORT ??= "26000";

export default defineConfig({
  // PostgreSQL in a container, as for all other tests of this repository.
  globalSetup: "../../sdk-ts/test/support/postgres.ts",
  outputDir: "../test-results",
  workers: 3,
  fullyParallel: true,
  forbidOnly: true,
  reporter: "list",
  use: { browserName: "chromium", trace: "retain-on-failure", viewport: { width: 1280, height: 900 } },
});
