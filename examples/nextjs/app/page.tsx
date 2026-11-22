import Link from "next/link";
import { AccountCard } from "@/components/AccountCard";
import { CreateAccountForm } from "@/components/CreateAccountForm";
import { formatCents } from "@/lib/format";
import { listBalances } from "@/lib/ledger/read-model";
import { getLedgerSystem } from "@/lib/ledger/system";

export const dynamic = "force-dynamic";

export default async function DashboardPage() {
  const system = await getLedgerSystem();
  const accounts = await listBalances(system.ledgerPersistence);
  const maxNotificationId = await system.ledger.notificationLog.maxNotificationId();
  const projectionPosition = (await system.ledgerPersistence.maxTrackingId("AccountBalances")) ?? 0;
  const totalBalance = accounts.reduce((sum, account) => sum + account.balanceCents, 0);
  const lag = Math.max(0, maxNotificationId - projectionPosition);

  return (
    <>
      <section className="hero">
        <div className="hero__copy">
          <p className="eyebrow">Event-sourced banking</p>
          <h1>Every balance has a history.</h1>
          <p className="hero__lede">
            Create accounts, move money, and watch commands become immutable events. The dashboard
            is a projection; the audit trail is a separate process application.
          </p>
        </div>
        <div className="stats">
          <div className="stat">
            <span>Accounts</span>
            <strong>{accounts.length}</strong>
          </div>
          <div className="stat">
            <span>Total balance</span>
            <strong>{formatCents(totalBalance)}</strong>
          </div>
          <div className="stat">
            <span>Events</span>
            <strong>{maxNotificationId}</strong>
          </div>
          <div className="stat">
            <span>Projection lag</span>
            <strong>{lag === 0 ? "caught up" : `${lag} event${lag === 1 ? "" : "s"}`}</strong>
          </div>
        </div>
      </section>

      <section className="card create-card">
        <div className="section-heading">
          <div>
            <h2>Open an account</h2>
            <p className="muted">
              The command writes an <code>AccountOpened</code> event.
            </p>
          </div>
        </div>
        <CreateAccountForm />
      </section>

      <section className="section">
        <div className="section-heading">
          <div>
            <h2>Accounts</h2>
            <p className="muted">
              Read from the <code>balances</code> projection.
            </p>
          </div>
          <Link className="text-link" href="/activity">
            Inspect the event log →
          </Link>
        </div>

        {accounts.length === 0 ? (
          <div className="empty">
            <strong>No accounts yet.</strong>
            <span>Open one above to start the event stream.</span>
          </div>
        ) : (
          <div className="account-grid">
            {accounts.map((account) => (
              <AccountCard key={account.accountId} account={account} />
            ))}
          </div>
        )}
      </section>
    </>
  );
}
