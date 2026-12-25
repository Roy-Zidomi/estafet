"use client";

import { useEffect, useEffectEvent, useState } from "react";

const INTERVAL_MS = 2_000;

/** An answer of the dashboard server that explains what is wrong. */
class LoadError extends Error {}

export async function getJson<T>(url: string, signal: AbortSignal): Promise<T> {
  const response = await fetch(url, { signal });
  if (response.status === 401) {
    location.assign(`/login?next=${encodeURIComponent(location.pathname + location.search)}`);
    throw new LoadError("Please log in again.");
  }
  const body = (await response.json()) as T & { error?: string };
  if (!response.ok) throw new LoadError(body.error ?? "The dashboard could not load this page.");
  return body;
}

/**
 * Loads again every two seconds while the page is visible. If that fails, `problem` says why, the page keeps what it
 * has, and the next round tries again.
 */
export function useLive(
  load: (signal: AbortSignal) => Promise<void>,
  options: { active: boolean; problem: string | null },
): { problem: string | null; refresh: () => void } {
  const { active } = options;
  const [problem, setProblem] = useState(options.problem);
  const [requests, setRequests] = useState(0);
  const poll = useEffectEvent(load);

  useEffect(() => {
    if (!active) return undefined;
    const stop = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const round = async (): Promise<void> => {
      if (!document.hidden) {
        try {
          await poll(stop.signal);
          if (!stop.signal.aborted) setProblem(null);
        } catch (error) {
          if (stop.signal.aborted) return;
          setProblem(error instanceof LoadError ? error.message : "The dashboard does not answer.");
        }
      }
      if (!stop.signal.aborted) timer = setTimeout(() => void round(), INTERVAL_MS);
    };
    timer = setTimeout(() => void round(), requests === 0 ? INTERVAL_MS : 0);
    return () => {
      stop.abort();
      clearTimeout(timer);
    };
  }, [active, requests]);

  return { problem, refresh: () => setRequests((n) => n + 1) };
}
