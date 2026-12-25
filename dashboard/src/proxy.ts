import { NextResponse, type NextRequest } from "next/server";

import { isValidSession, SESSION_COOKIE } from "./lib/session";

/** Sends everybody without a session to the login page. */
export function proxy(request: NextRequest): NextResponse {
  if (isValidSession(request.cookies.get(SESSION_COOKIE)?.value)) return NextResponse.next();
  // The browser cannot follow a redirect from here when it calls a server action. The actions and pages check the
  // session themselves, and a redirect from an action works.
  if (request.method === "POST" && request.headers.has("next-action")) return NextResponse.next();
  const { pathname, search } = request.nextUrl;
  if (pathname.startsWith("/api/")) return NextResponse.json({ error: "Please log in again" }, { status: 401 });
  const login = request.nextUrl.clone();
  login.pathname = "/login";
  login.search = pathname === "/" && search === "" ? "" : `?next=${encodeURIComponent(pathname + search)}`;
  return NextResponse.redirect(login);
}

export const config = { matcher: ["/((?!login$|_next/static/|icon.svg$).*)"] };
