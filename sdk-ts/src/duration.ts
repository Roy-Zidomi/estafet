/** A duration: a number of milliseconds, or text such as "500ms", "30s", "15m", "2h" or "7d". */
export type Duration = number | `${number}${"ms" | "s" | "m" | "h" | "d"}`;

const UNITS = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 } as const;
const PATTERN = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/;

/** Converts a duration to milliseconds. Throws a TypeError if the text is not a duration. */
export function toMilliseconds(duration: string | number): number {
  if (typeof duration === "number") {
    if (!Number.isFinite(duration) || duration < 0) {
      throw new TypeError(`Not a duration: ${duration}`);
    }
    return Math.round(duration);
  }
  const match = PATTERN.exec(duration);
  if (!match) {
    throw new TypeError(`Not a duration: "${duration}". Use a number of milliseconds or text such as "30s" or "15m".`);
  }
  return Math.round(Number(match[1]) * UNITS[match[2] as keyof typeof UNITS]);
}
