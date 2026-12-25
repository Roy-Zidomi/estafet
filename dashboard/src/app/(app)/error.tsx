"use client";

export default function ErrorPage({ retry }: { retry: () => void }) {
  return (
    <div className="empty" role="alert">
      <h1>This page could not be shown</h1>
      <p>The log of the dashboard has the details.</p>
      <button type="button" onClick={() => retry()}>
        Try again
      </button>
    </div>
  );
}
