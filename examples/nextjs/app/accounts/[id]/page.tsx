import Link from "next/link";
import { notFound } from "next/navigation";
import { AggregateNotFoundError, topicOfEvent } from "eventsourcing";
import { MoneyForm } from "@/components/MoneyForm";
import { formatCents, formatDateTime } from "@/lib/format";
import { Account } from "@/lib/ledger/domain";
import { getLedgerSystem } from "@/lib/ledger/system";

export const dynamic = "force-dynamic";

interface PageProps {
  params: Promise<{ id: string }>;
}

export default async function AccountPage({ params }: PageProps) {
  const { id } = await params;
  const system = await getLedgerSystem();

  let account: Account;
  try {
    account = await system.ledger.repository.get<Account>(id);
  } catch (error) {
    if (error instanceof AggregateNotFoundError) {
      notFound();
    }
    throw error;
  }

  const events: Array<{
    topic: string;
    version: number;
    at: Date;
    data: unknown;
  }> = [];
  for await (const event of system.ledger.events.get(id)) {
    events.push({
      topic: topicOfEvent(event),
      version: event.meta.originatorVersion,
      at: event.meta.timestamp,
      data: event.data,
    });
  }

  const auditEntries = (await system.audit.entries())
    .filter((entry) => entry.accountId === id)
    .reverse();
  const snapshots = await system.ledgerPersistence.readSnapshots(id);

  return (
    <>
      <Link href="/" className="text-link back-link">
        ← All accounts
      </Link>

      <section className="account-hero card">
        <div>
          <p className="eyebrow">Account</p>
          <h1>{account.state.owner}</h1>
          <p className="muted mono">{account.id}</p>
        </div>
        <div className="account-hero__balance">
          <span>Current balance</span>
          <strong>{formatCents(account.state.balanceCents)}</strong>
          <span className="badge">version {account.currentVersion}</span>
        </div>
      </section>

      <div className="account-detail-grid">
        <section className="card">
          <div className="section-heading">
            <div>
              <h2>Move money</h2>
              <p className="muted">Each command appends one immutable event.</p>
            </div>
          </div>
          <div className="detail-forms">
            <MoneyForm accountId={account.id} kind="deposit" />
            <MoneyForm accountId={account.id} kind="withdraw" />
          </div>

          <dl className="meta-grid">
            <div>
              <dt>Created</dt>
              <dd>{account.createdAt ? formatDateTime(account.createdAt) : "—"}</dd>
            </div>
            <div>
              <dt>Modified</dt>
              <dd>{account.modifiedAt ? formatDateTime(account.modifiedAt) : "—"}</dd>
            </div>
            <div>
              <dt>Events</dt>
              <dd>{events.length}</dd>
            </div>
            <div>
              <dt>Snapshots</dt>
              <dd>{snapshots.length}</dd>
            </div>
          </dl>
        </section>

        <section className="card">
          <div className="section-heading">
            <div>
              <h2>Audit trail</h2>
              <p className="muted">
                Produced by the <code>Audit</code> process application.
              </p>
            </div>
          </div>

          {auditEntries.length === 0 ? (
            <p className="muted">Waiting for the audit process to catch up…</p>
          ) : (
            <ul className="audit-list">
              {auditEntries.map((entry, index) => (
                <li key={`${entry.at}-${index}`}>
                  <span className={`badge badge--${entry.kind}`}>{entry.kind}</span>
                  <span>{formatCents(entry.amountCents)}</span>
                  <time>{formatDateTime(entry.at)}</time>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>

      <section className="section">
        <div className="section-heading">
          <div>
            <h2>Event stream</h2>
            <p className="muted">
              Replayed in order from the event store. Snapshots reduce replay cost for long streams.
            </p>
          </div>
        </div>

        <ol className="timeline">
          {events.map((event) => (
            <li key={event.version} className="timeline__item">
              <div className="timeline__marker">{event.version}</div>
              <div className="timeline__body">
                <div className="timeline__head">
                  <span className="badge">{event.topic.split(".").pop()}</span>
                  <time>{formatDateTime(event.at)}</time>
                </div>
                <pre>{JSON.stringify(event.data, null, 2)}</pre>
              </div>
            </li>
          ))}
        </ol>
      </section>
    </>
  );
}
