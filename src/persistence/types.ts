import type { Kysely } from "kysely";
import type { DomainEvent } from "../domain/types.js";

export interface StoredEvent {
  readonly originatorId: string;
  readonly originatorVersion: number;
  readonly topic: string;
  readonly state: Uint8Array;
}

export interface Notification extends StoredEvent {
  readonly id: number;
}

export interface Tracking {
  readonly applicationName: string;
  readonly notificationId: number;
}

export interface Recording {
  readonly domainEvent: DomainEvent;
  readonly notification: Notification;
}

export type TrackingResult = "recorded" | "already-processed" | "not-applicable";

export interface AppendResult {
  readonly notificationIds: number[];
  readonly tracking: TrackingResult;
}

export interface ReadOptions {
  readonly gt?: number;
  readonly lte?: number;
  readonly desc?: boolean;
  readonly limit?: number;
}

export interface AppendOptions {
  /** Advance a projection's tracking position in the same transaction. */
  readonly tracking?: Tracking;
  /**
   * Idempotency key for the commit. A retry with the same value must return the rows the first
   * attempt stored instead of appending duplicates.
   */
  readonly commitId?: string;
}

export interface NotificationOptions {
  readonly start?: number;
  readonly limit: number;
  readonly stop?: number;
  readonly topics?: readonly string[];
  readonly inclusiveOfStart?: boolean;
}

export interface NotificationMaxOptions {
  readonly topics?: readonly string[];
}

export interface Tx<TSchema = any> {
  /**
   * The underlying Kysely transaction for SQL adapters. Undefined for the
   * in-memory adapter.
   */
  readonly db?: Kysely<TSchema>;

  /**
   * Advances the tracking position for the given application name.
   * Returns false when the position has already been processed.
   */
  recordTracking(tracking: Tracking): Promise<boolean>;

  /** Appends events inside this transaction. */
  append(events: readonly StoredEvent[], options?: AppendOptions): Promise<AppendResult>;
}

/**
 * Storage for one application.
 *
 * `TSchema` is the *read model*'s Kysely schema (not the framework's own tables): supplying it
 * makes `persistence.db` directly assignable to `Kysely<TSchema>`, so a projection or query
 * module does not need a cast.
 *
 * ```ts
 * interface Balances { balances: { account_id: string; balance_cents: number } }
 * const persistence = await createPersistence<Balances>({ dialect: "sqlite", url });
 * sql<BalanceRow>`SELECT * FROM balances`.execute(persistence.db!);
 * ```
 */
export interface Persistence<TSchema = any> {
  /**
   * The underlying Kysely instance for SQL adapters. Useful for read models
   * that share the same database as the event store.
   */
  readonly db?: Kysely<TSchema>;

  append(events: readonly StoredEvent[], options?: AppendOptions): Promise<AppendResult>;

  read(streamId: string, options?: ReadOptions): Promise<StoredEvent[]>;

  notifications(options: NotificationOptions): Promise<Notification[]>;

  maxNotificationId(options?: NotificationMaxOptions): Promise<number>;

  maxTrackingId(applicationName: string): Promise<number | null>;

  /**
   * Wakes the listener when new notifications have been committed.
   *
   * Adapters may implement this in-process only (memory/SQLite) or with a
   * cross-process database notification mechanism (PostgreSQL LISTEN/NOTIFY).
   */
  subscribe?(listener: () => void): Promise<() => void> | (() => void);

  appendSnapshots(events: readonly StoredEvent[]): Promise<void>;

  readSnapshots(streamId: string, options?: ReadOptions): Promise<StoredEvent[]>;

  transaction<T>(fn: (tx: Tx<TSchema>) => Promise<T>): Promise<T>;

  /** Creates the framework tables. SQL adapters implement this; the memory adapter does not. */
  ensureSchema?(): Promise<void>;

  acquireLock?(name: string): Promise<() => Promise<void>>;

  close(): Promise<void>;
}
