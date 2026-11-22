import type { Metadata } from "next";
import Link from "next/link";
import "./globals.css";

export const metadata: Metadata = {
  title: "Ledger · Event Sourcing Demo",
  description:
    "A TypeScript event-sourcing library demo with SQLite/PostgreSQL, aggregates, projections, and process applications.",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  const storage = process.env.LEDGER_DB === "postgres" ? "PostgreSQL" : "SQLite";

  return (
    <html lang="en">
      <body>
        <div className="page-glow" aria-hidden="true" />
        <header className="site-header">
          <div className="container site-header__inner">
            <Link href="/" className="brand">
              <span className="brand__mark">ES</span>
              <span className="brand__text">Ledger</span>
            </Link>
            <nav className="nav" aria-label="Main navigation">
              <Link href="/">Accounts</Link>
              <Link href="/activity">Activity</Link>
            </nav>
            <span className="storage-badge">{storage}</span>
          </div>
        </header>
        <main className="container main">{children}</main>
        <footer className="container footer">
          <span>
            Built with <code>eventsourcing</code> + Next.js
          </span>
          <span>commands → events → projections</span>
        </footer>
      </body>
    </html>
  );
}
