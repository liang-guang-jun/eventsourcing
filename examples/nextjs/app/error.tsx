"use client";

export default function ErrorPage({
  reset,
}: {
  error: Error & { digest?: string };
  reset: () => void;
}) {
  return (
    <div className="empty card" style={{ padding: "48px 24px" }}>
      <strong>Something went wrong</strong>
      <span>The ledger could not complete this request.</span>
      <button
        className="button button--primary"
        onClick={reset}
        style={{ marginTop: 12, alignSelf: "center" }}
      >
        Try again
      </button>
    </div>
  );
}
