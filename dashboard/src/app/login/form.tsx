"use client";

import { useActionState } from "react";

import { login } from "./actions";

export function LoginForm({ next }: { next: string }) {
  const [problem, action, pending] = useActionState(login, null);
  return (
    <form action={action}>
      <input type="hidden" name="next" value={next} />
      <label>
        Password
        <input type="password" name="password" autoComplete="current-password" required autoFocus aria-describedby="problem" />
      </label>
      <p id="problem" className="wrong" role="alert">
        {problem}
      </p>
      <button type="submit" disabled={pending}>
        {pending ? "Logging in…" : "Log in"}
      </button>
    </form>
  );
}
