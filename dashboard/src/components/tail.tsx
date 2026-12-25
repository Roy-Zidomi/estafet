import { useState } from "react";

const SHOWN = 200;

/**
 * The end of a long list, and a button for the rest. A run has up to 10,000 events, and drawing them all takes a browser
 * seconds.
 */
export function useTail<T>(items: readonly T[], name: string): [items: readonly T[], button: React.ReactNode] {
  const [all, setAll] = useState(false);
  const hidden = all ? 0 : Math.max(0, items.length - SHOWN);
  const button = hidden > 0 && (
    <p className="more">
      <button type="button" className="plain" onClick={() => setAll(true)}>
        Show {hidden} earlier {name}
      </button>
    </p>
  );
  return [items.slice(hidden), button];
}
