import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    projects: [
      { test: { name: "unit", include: ["test/workflow.test.ts"] } },
      {
        test: {
          name: "e2e",
          include: ["test/kasus.test.ts"],
          globalSetup: ["../../sdk-ts/test/support/postgres.ts"],
          env: { ESTAFET_TEST_FIRST_PORT: "18000" },
          testTimeout: 60_000,
          hookTimeout: 60_000,
          maxConcurrency: 8,
        },
      },
    ],
  },
});
