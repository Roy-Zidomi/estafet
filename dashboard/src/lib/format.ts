const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

/** 84 ms, 1.24 s, 42 s, 3 min 12 s, 2 h 5 min, 3 d 4 h. */
export function formatDuration(ms: number): string {
  const t = Math.max(0, ms);
  if (t < SECOND) return `${Math.round(t)} ms`;
  if (t < 10 * SECOND) return `${(t / SECOND).toFixed(2)} s`;
  if (t < MINUTE) return `${Math.floor(t / SECOND)} s`;
  const two = (big: number, bigUnit: string, small: number, smallUnit: string): string => {
    const rest = Math.floor((t % big) / small);
    return `${Math.floor(t / big)} ${bigUnit}${rest > 0 ? ` ${rest} ${smallUnit}` : ""}`;
  };
  if (t < HOUR) return two(MINUTE, "min", SECOND, "s");
  if (t < DAY) return two(HOUR, "h", MINUTE, "min");
  return two(DAY, "d", HOUR, "h");
}

/** The same for something that is still going on. Without fractions, because they would change all the time. */
export function formatRunning(ms: number): string {
  return ms < 10 * SECOND ? `${Math.max(0, Math.floor(ms / SECOND))} s` : formatDuration(ms);
}

export function formatBytes(bytes: number): string {
  return bytes < 1_000_000 ? `${Math.round(bytes / 1_000)} kB` : `${(bytes / 1_000_000).toFixed(1)} MB`;
}

const STEPS = [
  ...[1, 2, 5, 10, 20, 50, 100, 200, 500],
  ...[1, 2, 5, 10, 15, 30].map((n) => n * SECOND),
  ...[1, 2, 5, 10, 15, 30].map((n) => n * MINUTE),
  ...[1, 2, 3, 6, 12].map((n) => n * HOUR),
  ...[1, 2, 7, 14, 30, 90, 365].map((n) => n * DAY),
];

/** Round points on a time axis from 0 to `total`, at most six. */
export function ticks(total: number): number[] {
  const step = STEPS.find((s) => total / s <= 5) ?? total / 5;
  return Array.from({ length: Math.floor(total / step) + 1 }, (_, i) => i * step);
}

/** Tick labels: 0, 200 ms, 5 s, 10 min. */
export function formatTick(ms: number): string {
  if (ms === 0) return "0";
  for (const [unit, name] of [
    [DAY, "d"],
    [HOUR, "h"],
    [MINUTE, "min"],
    [SECOND, "s"],
  ] as const) {
    if (ms >= unit) return `${+(ms / unit).toFixed(1)} ${name}`;
  }
  return `${ms} ms`;
}
