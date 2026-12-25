"use server";

import { setTimeout as pause } from "node:timers/promises";

import { cookies, headers } from "next/headers";
import { redirect } from "next/navigation";

import { createSession, isPassword, SESSION_COOKIE } from "@/lib/session";

export async function login(_: string | null, form: FormData): Promise<string | null> {
  const password = form.get("password");
  if (typeof password !== "string" || !isPassword(password)) {
    await pause(500); // makes guessing slow
    return "That is not the password.";
  }
  const { value, expires } = createSession();
  (await cookies()).set(SESSION_COOKIE, value, {
    expires,
    httpOnly: true,
    sameSite: "lax",
    path: "/",
    secure: (await headers()).get("x-forwarded-proto") === "https",
  });
  redirect(safePath(form.get("next")));
}

export async function logout(): Promise<void> {
  (await cookies()).delete(SESSION_COOKIE);
  redirect("/login");
}

/** Only addresses in this app. "//example.com" and "/\example.com" lead to other sites. */
function safePath(next: FormDataEntryValue | null): string {
  return typeof next === "string" && /^\/(?![/\\])/.test(next) ? next : "/";
}
