import "server-only";

import { cookies } from "next/headers";
import { redirect } from "next/navigation";

import { isValidSession, SESSION_COOKIE } from "./session";

export async function hasSession(): Promise<boolean> {
  return isValidSession((await cookies()).get(SESSION_COOKIE)?.value);
}

/**
 * Every page and every action calls this before it touches data. proxy.ts turns away most requests without a session, but
 * not all of them, and a mistake in its list of paths must not open the data.
 */
export async function requireSession(comeBackTo: string): Promise<void> {
  if (!(await hasSession())) redirect(`/login?next=${encodeURIComponent(comeBackTo)}`);
}
