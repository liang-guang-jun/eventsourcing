import { sql, type Kysely } from "kysely";

/**
 * Reads the notification ids a commit already produced.
 *
 * `commitId` idempotency is shared by both SQL dialects: the ledger row is written in the same
 * transaction as the events, so a retry either sees the committed row or nothing at all.
 */
export async function readCommit(
  db: Kysely<any>,
  commitsTable: string,
  commitId: string,
): Promise<number[] | undefined> {
  const result = await sql<{ notification_ids: string }>`
    SELECT notification_ids FROM ${sql.id(commitsTable)} WHERE commit_id = ${commitId}
  `.execute(db);

  const row = result.rows[0];
  if (row === undefined) {
    return undefined;
  }

  const parsed: unknown = JSON.parse(row.notification_ids);
  if (!Array.isArray(parsed)) {
    throw new TypeError(`Commit "${commitId}" has a malformed notification id list`);
  }
  return parsed.map((value) => Number(value));
}

/** Inserts the commit ledger row. Must run inside the same transaction as the events. */
export async function writeCommit(
  db: Kysely<any>,
  commitsTable: string,
  commitId: string,
  notificationIds: readonly number[],
): Promise<void> {
  await sql`
    INSERT INTO ${sql.id(commitsTable)} (commit_id, notification_ids)
    VALUES (${commitId}, ${JSON.stringify(notificationIds)})
  `.execute(db);
}
