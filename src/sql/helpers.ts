import type { StoredEvent } from "../persistence/types.js";
import { normalizeBytes } from "../persistence/mapper.js";

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function assertIdentifier(value: string, label: string): string {
  if (!IDENTIFIER.test(value)) {
    throw new TypeError(`Invalid ${label}: "${value}"`);
  }
  return value;
}

export function assertTablePrefix(prefix: string): string {
  if (prefix !== "") {
    assertIdentifier(prefix, "table prefix");
  }
  return prefix;
}

export function* chunk<T>(items: readonly T[], size: number): Generator<readonly T[]> {
  for (let index = 0; index < items.length; index += size) {
    yield items.slice(index, index + size);
  }
}

export function quoteIdentifier(value: string): string {
  return `"${value.replaceAll('"', '""')}"`;
}

export function rowToStoredEvent(row: Record<string, unknown>): StoredEvent {
  return {
    originatorId: String(row.originator_id),
    originatorVersion: Number(row.originator_version),
    topic: String(row.topic),
    state: normalizeBytes(row.state),
  };
}

export function isSqliteUniqueViolation(error: unknown): boolean {
  if (error === null || typeof error !== "object") {
    return false;
  }
  const code = (error as { code?: unknown }).code;
  const message = (error as { message?: unknown }).message;
  return (
    code === "SQLITE_CONSTRAINT" ||
    code === "SQLITE_CONSTRAINT_UNIQUE" ||
    code === "SQLITE_CONSTRAINT_PRIMARYKEY" ||
    (typeof message === "string" && /UNIQUE constraint failed|constraint failed/i.test(message))
  );
}

export function isPostgresUniqueViolation(error: unknown): boolean {
  return (
    error !== null && typeof error === "object" && (error as { code?: unknown }).code === "23505"
  );
}
