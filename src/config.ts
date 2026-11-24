import type { Persistence } from "./persistence/types.js";
import type * as PostgresAdapter from "./postgres.js";
import type * as SqliteAdapter from "./sqlite.js";
import type { PostgresPersistenceConfig } from "./postgres.js";
import type { SqlitePersistenceConfig } from "./sqlite.js";

export type PersistenceConfig =
  | (SqlitePersistenceConfig & { readonly dialect: "sqlite" })
  | (PostgresPersistenceConfig & { readonly dialect: "postgres" });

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
