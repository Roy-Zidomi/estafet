import { When } from "./time";

/** Says that the page could not be updated. If there is something to show from before, it stays on the page. */
export function Problem({ message, since, onRetry }: { message: string; since?: string | undefined; onRetry: () => void }) {
  return (
    <div className="problem" role="alert">
      <p>
        <strong>{message}</strong>{" "}
        {since ? (
          <>
            This is the state of <When iso={since} />. The page keeps trying.
          </>
        ) : (
          "The page keeps trying."
        )}
      </p>
      <button type="button" onClick={onRetry}>
        Try again now
      </button>
    </div>
  );
}
