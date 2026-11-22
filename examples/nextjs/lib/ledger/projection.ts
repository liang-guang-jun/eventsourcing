import { Projection, on, type DomainEvent, type ProjectionContext } from "eventsourcing";
import { sql, type Kysely } from "kysely";
import { AccountOpened, MoneyDeposited, MoneyWithdrawn } from "./domain";

function dbFor(context: ProjectionContext): Kysely<any> {
  if (!context.tx.db) {
    throw new Error("AccountBalances requires a SQL persistence");
  }
  return context.tx.db;
}

/**
 * A read model that is updated in the same transaction as its tracking
 * position, because it lives in the same database as the event store.
 */
export class AccountBalances extends Projection {
  @on(AccountOpened)
  async whenOpened(
    event: DomainEvent<{ owner: string; balanceCents: number }>,
    context: ProjectionContext,
  ): Promise<void> {
    const db = dbFor(context);
    await sql`
      INSERT INTO balances (account_id, owner, balance_cents, updated_at)
      VALUES (
        ${event.meta.originatorId},
        ${event.data.owner},
        ${event.data.balanceCents},
        ${event.meta.timestamp.toISOString()}
      )
      ON CONFLICT (account_id) DO UPDATE
      SET owner = EXCLUDED.owner,
          balance_cents = EXCLUDED.balance_cents,
          updated_at = EXCLUDED.updated_at
    `.execute(db);
  }

  @on(MoneyDeposited)
  async whenDeposited(
    event: DomainEvent<{ amountCents: number }>,
    context: ProjectionContext,
  ): Promise<void> {
    const db = dbFor(context);
    await sql`
      UPDATE balances
      SET balance_cents = balance_cents + ${event.data.amountCents},
          updated_at = ${event.meta.timestamp.toISOString()}
      WHERE account_id = ${event.meta.originatorId}
    `.execute(db);
  }

  @on(MoneyWithdrawn)
  async whenWithdrawn(
    event: DomainEvent<{ amountCents: number }>,
    context: ProjectionContext,
  ): Promise<void> {
    const db = dbFor(context);
    await sql`
      UPDATE balances
      SET balance_cents = balance_cents - ${event.data.amountCents},
          updated_at = ${event.meta.timestamp.toISOString()}
      WHERE account_id = ${event.meta.originatorId}
    `.execute(db);
  }
}

export async function ensureBalancesTable(db: Kysely<any>): Promise<void> {
  await sql
    .raw(
      `
    CREATE TABLE IF NOT EXISTS balances (
      account_id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      balance_cents INTEGER NOT NULL,
      updated_at TEXT NOT NULL
    )
  `,
    )
    .execute(db);
}
