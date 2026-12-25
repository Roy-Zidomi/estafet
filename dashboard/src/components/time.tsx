"use client";

import { useEffect, useState, useSyncExternalStore } from "react";

const never = (): (() => void) => () => undefined;

/** False on the server and during the first render in the browser, which must give the same result. */
function useHydrated(): boolean {
  return useSyncExternalStore(
    never,
    () => true,
    () => false,
  );
}

const LOCAL = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

/** A point in time, in the time zone of the reader. */
export function When({ iso }: { iso: string }) {
  const hydrated = useHydrated();
  return <time dateTime={iso}>{hydrated ? LOCAL.format(new Date(iso)) : `${iso.slice(0, 19).replace("T", " ")} UTC`}</time>;
}

/** The time of the server. It goes on every second for as long as somebody needs it. */
export function useNow(serverNow: string, ticking = true): number {
  const [now, setNow] = useState(() => Date.parse(serverNow));
  useEffect(() => {
    if (!ticking) return undefined;
    const ahead = Date.parse(serverNow) - Date.now();
    const timer = setInterval(() => setNow(Date.now() + ahead), 1_000);
    return () => clearInterval(timer);
  }, [serverNow, ticking]);
  return Math.max(now, Date.parse(serverNow));
}
