import { formatDateTime, shortId } from "@/lib/format";
import { getLedgerSystem } from "@/lib/ledger/system";

export const dynamic = "force-dynamic";

export default async function ActivityPage() {
  const system = await getLedgerSystem();
  const maxNotificationId = await system.ledger.notificationLog.maxNotificationId();
  const notifications = (await system.ledger.notificationLog.select({ limit: 100 })).reverse();

  const rows: Array<{
    id: number;
    topic: string;
    streamId: string;
    version: number;
    at: Date;
    bytes: number;
  }> = [];
  for (const notification of notifications) {
    const event = await system.ledger.mapper.toDomainEvent(notification);
    rows.push({
      id: notification.id,
      topic: notification.topic,
      streamId: notification.originatorId,
      version: notification.originatorVersion,
      at: event.meta.timestamp,
      bytes: notification.state.byteLength,
    });
  }

  const projectionPosition = (await system.ledgerPersistence.maxTrackingId("AccountBalances")) ?? 0;
  const auditPosition = (await system.auditPersistence.maxTrackingId("Audit:Ledger")) ?? 0;

  const auditEntries = (await system.audit.entries()).reverse().slice(0, 30);
  return (
    <>
      <section className="hero hero--compact">
        <div className="hero__copy">
          <p className="eyebrow">Observability</p>
          <h1>The log is the source of truth.</h1>
          <p className="hero__lede">
            Every row below is a committed domain event. Projections and process applications are
            consumers with their own tracking positions.
          </p>
        </div>
      </section>

      <section className="pipeline">
        <div className="pipeline__stage card">
          <span className="pipeline__label">Ledger</span>
          <strong>{maxNotificationId}</strong>
          <span className="muted">notifications</span>
        </div>
        <div className="pipeline__arrow" aria-hidden="true">
          →
        </div>
        <div className="pipeline__stage card">
          <span className="pipeline__label">Balances</span>
          <strong>{projectionPosition}</strong>
          <span className="muted">
            {maxNotificationId - projectionPosition === 0
              ? "caught up"
              : `${maxNotificationId - projectionPosition} behind`}
          </span>
        </div>
        <div className="pipeline__arrow" aria-hidden="true">
          →
        </div>
        <div className="pipeline__stage card">
          <span className="pipeline__label">Audit</span>
          <strong>{auditPosition}</strong>
          <span className="muted">
            {maxNotificationId - auditPosition === 0
              ? "caught up"
              : `${maxNotificationId - auditPosition} behind`}
          </span>
        </div>
      </section>

      <section className="section">
        <div className="section-heading">
          <div>
            <h2>Notification log</h2>
            <p className="muted">Newest first. The id is the global position of the event.</p>
          </div>
        </div>

        {rows.length === 0 ? (
          <div className="empty">
            <strong>No events yet.</strong>
            <span>Create an account to append the first event.</span>
          </div>
        ) : (
          <div className="table-wrap card">
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>Event</th>
                  <th>Stream</th>
                  <th>Version</th>
                  <th>Recorded</th>
                  <th>Size</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((row) => (
                  <tr key={row.id}>
                    <td className="mono">{row.id}</td>
                    <td>
                      <span className="badge">{row.topic.split(".").pop()}</span>
                    </td>
                    <td className="mono">{shortId(row.streamId)}</td>
                    <td>{row.version}</td>
                    <td>{formatDateTime(row.at)}</td>
                    <td className="muted">{row.bytes} B</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="section">
        <div className="section-heading">
          <div>
            <h2>Audit entries</h2>
            <p className="muted">
              Event-sourced output of the <code>Audit</code> process application.
            </p>
          </div>
        </div>

        {auditEntries.length === 0 ? (
          <div className="empty">
            <strong>No audit entries yet.</strong>
            <span>The process application will catch up automatically.</span>
          </div>
        ) : (
          <ul className="audit-list card audit-list--padded">
            {auditEntries.map((entry, index) => (
              <li key={`${entry.at}-${index}`}>
                <span className={`badge badge--${entry.kind}`}>{entry.kind}</span>
                <span>{entry.owner ?? shortId(entry.accountId)}</span>
                <span>{entry.amountCents} cents</span>
                <time>{formatDateTime(entry.at)}</time>
              </li>
            ))}
          </ul>
        )}
      </section>
    </>
  );
}
