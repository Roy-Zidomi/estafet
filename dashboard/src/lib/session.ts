import { createHash, createHmac, timingSafeEqual } from "node:crypto";

import { required } from "./env";

export const SESSION_COOKIE = "estafet_session";
const SESSION_MS = 12 * 3_600_000;

/**
 * The key that signs sessions. It depends on the password, so a new password ends all sessions. The API key makes it
 * impossible to guess the password from a stolen cookie.
 */
function signature(expires: string): Buffer {
  const secret = `${required("ESTAFET_API_KEY")}\n${required("DASHBOARD_PASSWORD")}`;
  return createHmac("sha256", secret).update(`estafet dashboard session ${expires}`).digest();
}

/** A session is its end and a signature. There is nothing to store on the server. */
export function createSession(now = Date.now()): { value: string; expires: Date } {
  const expires = String(now + SESSION_MS);
  return { value: `${expires}.${signature(expires).toString("base64url")}`, expires: new Date(Number(expires)) };
}

export function isValidSession(cookie: string | undefined, now = Date.now()): boolean {
  const [expires = "", given = ""] = (cookie ?? "").split(".");
  if (!/^\d+$/.test(expires) || Number(expires) < now) return false;
  return equal(Buffer.from(given, "base64url"), signature(expires));
}

export function isPassword(candidate: string): boolean {
  const digest = (text: string): Buffer => createHash("sha256").update(text).digest();
  return equal(digest(candidate), digest(required("DASHBOARD_PASSWORD")));
}

/** Takes the same time whether the first or the last byte differs. */
function equal(a: Buffer, b: Buffer): boolean {
  return a.length === b.length && timingSafeEqual(a, b);
}
