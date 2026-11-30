import type { Persistence } from "./persistence/types.js";
import type { PersistenceHost } from "./persistence/host.js";
import type * as PostgresAdapter from "./postgres.js";
import type * as SqliteAdapter from "./sqlite.js";
import type { PostgresPersistenceConfig } from "./postgres.js";
import type { SqlitePersistenceConfig } from "./sqlite.js";

export type PersistenceConfig =
  | (SqlitePersistenceConfig & { readonly dialect: "sqlite" })
  | (PostgresPersistenceConfig & { readonly dialect: "postgres" });

export type { PersistenceHost, PersistenceNamespaceOptions } from "./persistence/host.js";

/**
 * Creates a persistence adapter from a dialect-based configuration.
 *
 * Adapter dependencies are loaded lazily, so a SQLite-only application does
 * not need `pg` installed (and vice versa).
 */
export async function createPersistence<TSchema = any>(
  config: PersistenceConfig,
): Promise<Persistence<TSchema>> {
  if (config.dialect === "sqlite") {
    const specifier = "./sqlite.js";
    const adapter = (await import(specifier)) as typeof SqliteAdapter;
    return (await adapter.createSqlitePersistence(config)) as Persistence<TSchema>;
  }

  const specifier = "./postgres.js";
  const adapter = (await import(specifier)) as typeof PostgresAdapter;
  return (await adapter.createPostgresPersistence(config)) as Persistence<TSchema>;
}

/**
 * Creates one database connection that can host several independent table namespaces.
 *
 * Use this when a process has several bounded contexts that each need their own
 * event store tables but should share the same pool and connection lifecycle.
 */
export async function createPersistenceHost(config: PersistenceConfig): Promise<PersistenceHost> {
  if (config.dialect === "sqlite") {
    const specifier = "./sqlite.js";
    const adapter = (await import(specifier)) as typeof SqliteAdapter;
    return adapter.createSqlitePersistenceHost(config);
  }

  const specifier = "./postgres.js";
  const adapter = (await import(specifier)) as typeof PostgresAdapter;
  return adapter.createPostgresPersistenceHost(config);
}
