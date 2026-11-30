import type { Persistence } from "./types.js";

export interface PersistenceNamespaceOptions {
  /** Create the framework tables for this namespace. Defaults to true. */
  readonly createTables?: boolean;
}

/**
 * Owns one database connection and creates isolated table namespaces on it.
 *
 * Persistences returned by `persistence()` do not own the connection: closing
 * one only releases its own listeners. Call `close()` on the host to destroy
 * the shared connection.
 */
export interface PersistenceHost {
  persistence(prefix: string, options?: PersistenceNamespaceOptions): Promise<Persistence>;
  close(): Promise<void>;
}
