import { PostgreSqlContainer } from "@testcontainers/postgresql";

/**
 * Global setup of all test suites that need a database. Starts one PostgreSQL server; every test file creates its own
 * database in it. The address goes to the tests as an environment variable.
 */
export default async function setup(): Promise<(() => Promise<void>) | undefined> {
  if (process.env.ESTAFET_TEST_DATABASE_URL) return undefined;
  const container = await new PostgreSqlContainer("postgres:18-alpine")
    .withCommand(["postgres", "-c", "fsync=off", "-c", "max_connections=500"])
    .start();
  process.env.ESTAFET_TEST_DATABASE_URL = container.getConnectionUri();
  return async () => {
    await container.stop();
  };
}
