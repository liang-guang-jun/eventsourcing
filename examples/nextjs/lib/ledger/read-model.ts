import type { Persistence } from "eventsourcing";
import { sql } from "kysely";
import { ensureBalancesTable } from "./projection";

export interface BalanceRow {
  readonly accountId: string;
  readonly owner: string;
  readonly balanceCents: number;
  readonly updatedAt: string;
}

interface BalanceRowShape {
  readonly account_id: string;
  readonly owner: string;
  readonly balance_cents: number | string;
  readonly updated_at: string;
}

/** SQLite returns INTEGER as number; PostgreSQL may return BIGINT as string. */
function toBalanceRow(row: BalanceRowShape): BalanceRow {
  return {
    accountId: row.account_id,
    owner: row.owner,
    balanceCents: Number(row.balance_cents),
    updatedAt: row.updated_at,
  };
}

function dbFor(persistence: Persistence) {
  if (!persistence.db) {
    throw new Error("The balances read model requires a SQL persistence");
  }
  return persistence.db;
}

export async function ensureReadModel(persistence: Persistence): Promise<void> {
  await ensureBalancesTable(dbFor(persistence));
}

export async function listBalances(persistence: Persistence): Promise<BalanceRow[]> {
  const result = await sql<BalanceRowShape>`
    SELECT account_id, owner, balance_cents, updated_at
    FROM balances
    ORDER BY owner ASC
  `.execute(dbFor(persistence));

  return result.rows.map(toBalanceRow);
}

export async function getBalance(
  persistence: Persistence,
  accountId: string,
): Promise<BalanceRow | null> {
  const result = await sql<BalanceRowShape>`
    SELECT account_id, owner, balance_cents, updated_at
    FROM balances
    WHERE account_id = ${accountId}
  `.execute(dbFor(persistence));

  const row = result.rows[0];
  return row === undefined ? null : toBalanceRow(row);
}
