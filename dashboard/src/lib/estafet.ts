import "server-only";

import { Client, EstafetError, RunNotFoundError, UnavailableError } from "@estafet/sdk";

import { required } from "./env";

let client: Client | undefined;

/** The connection to the Estafet servers. The API key stays in this process. */
export function estafet(): Client {
  client ??= new Client({
    address: process.env.ESTAFET_ADDRESS ?? "ipv4:127.0.0.1:7233",
    apiKey: required("ESTAFET_API_KEY"),
    // Pages ask again on their own, so give up quickly and say what is wrong.
    retryForMs: 2_000,
  });
  return client;
}

/** What a user may read about an error. The details go to the log of the dashboard. */
export function explain(error: unknown): string {
  if (error instanceof UnavailableError) return "The Estafet servers do not answer.";
  if (error instanceof RunNotFoundError) return "There is no such run.";
  if (error instanceof EstafetError) return error.message;
  console.error(error);
  return "Something went wrong in the dashboard. Its log has the details.";
}
