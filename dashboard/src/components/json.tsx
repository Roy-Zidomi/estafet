import { formatBytes } from "@/lib/format";
import type { Shortened } from "@/lib/views";

function isShortened(value: unknown): value is Shortened {
  return typeof value === "object" && value !== null && "shortened" in value && "bytes" in value;
}

/** Shows a payload. */
export function Json({ value, label }: { value: unknown; label: string }) {
  if (value === null || value === undefined) return <p className="quiet">None</p>;
  return (
    <>
      {/* It can be focused, because a long value scrolls. */}
      <pre className="json" tabIndex={0} role="region" aria-label={`${label} as JSON`}>
        {isShortened(value) ? `${value.shortened} …` : JSON.stringify(value, null, 2)}
      </pre>
      {isShortened(value) && (
        <p className="quiet">Only the beginning is shown. The whole value has {formatBytes(value.bytes)}.</p>
      )}
    </>
  );
}
