import type { ConnectionOptions } from "@estafet/sdk";

export const TASK_QUEUE = "tiket";

export function koneksi(): ConnectionOptions {
  const apiKey = process.env.ESTAFET_API_KEY;
  if (!apiKey) throw new Error("ESTAFET_API_KEY is not set");
  return { address: process.env.ESTAFET_ADDRESS ?? "ipv4:127.0.0.1:7233", apiKey };
}
