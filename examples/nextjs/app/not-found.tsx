import Link from "next/link";

export default function NotFound() {
  return (
    <div className="empty card" style={{ padding: "48px 24px" }}>
      <strong>Account not found</strong>
      <span>The stream may not exist yet.</span>
      <Link className="text-link" href="/" style={{ marginTop: 12 }}>
        ← Back to accounts
      </Link>
    </div>
  );
}
