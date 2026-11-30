import { LibsqlDialect, libsql } from "@libsql/kysely-libsql";
import { Kysely, sql } from "kysely";
import { ConcurrencyError, IllegalStateError } from "./domain/errors.js";
import type {
  AppendOptions,
  Notification,
  NotificationMaxOptions,
  NotificationOptions,
  Persistence,
  ReadOptions,
  StoredEvent,
  Tracking,
  TrackingResult,
  Tx,
} from "./persistence/types.js";
import { readCommit, writeCommit } from "./sql/commit-ledger.js";
import type { PersistenceHost, PersistenceNamespaceOptions } from "./persistence/host.js";
import {
  assertTablePrefix,
  chunk,
  isSqliteUniqueViolation,
  quoteIdentifier,
  rowToStoredEvent,
} from "./sql/helpers.js";
import { AsyncMutex } from "./util/async-mutex.js";

export interface SqlitePersistenceConfig {
  /** A libsql URL, for example `file:./data/app.db` or `file::memory:`. */
  readonly url: string;
  readonly tablePrefix?: string;
  readonly createTables?: boolean;
  readonly busyTimeoutMs?: number;
  readonly journalMode?: "WAL" | "DELETE" | "TRUNCATE" | "PERSIST" | "MEMORY" | "OFF";
}

interface Tables {
  readonly events: string;
  readonly snapshots: string;
  readonly tracking: string;
  readonly commits: string;
  readonly eventsIndex: string;
  readonly topicIndex: string;
}

function buildTables(prefix: string): Tables {
  assertTablePrefix(prefix);
  return {
    events: `${prefix}stored_events`,
    snapshots: `${prefix}stored_snapshots`,
    tracking: `${prefix}tracking`,
    commits: `${prefix}stored_commits`,
    eventsIndex: `${prefix}stored_events_originator_idx`,
    topicIndex: `${prefix}stored_events_topic_idx`,
  };
}

class SqliteTx implements Tx {
  constructor(
    readonly db: Kysely<any>,
    private readonly tables: Tables,
    private readonly persistence: SqlitePersistence,
  ) {}

  append(
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    return this.persistence.appendIn(this.db, events, options);
  }

  async recordTracking(tracking: Tracking): Promise<boolean> {
    const result = await sql<{ notification_id: number }>`
      INSERT INTO ${sql.id(this.tables.tracking)}
        (application_name, notification_id)
      VALUES (${tracking.applicationName}, ${tracking.notificationId})
      ON CONFLICT (application_name) DO UPDATE
      SET notification_id = excluded.notification_id
      WHERE ${sql.id(this.tables.tracking)}.notification_id < excluded.notification_id
      RETURNING notification_id
    `.execute(this.db);

    return result.rows.length > 0;
  }
}

export class SqlitePersistence implements Persistence {
  private readonly tables: Tables;
  private readonly writeMutex = new AsyncMutex();
  private readonly listeners = new Set<() => void>();

  constructor(
    readonly db: Kysely<any>,
    private readonly client: libsql.Client,
    prefix = "",
    private readonly ownsConnection = true,
  ) {
    this.tables = buildTables(prefix);
  }

  async ensureSchema(): Promise<void> {
    const events = quoteIdentifier(this.tables.events);
    const snapshots = quoteIdentifier(this.tables.snapshots);
    const tracking = quoteIdentifier(this.tables.tracking);
    const commits = quoteIdentifier(this.tables.commits);
    const index = quoteIdentifier(this.tables.eventsIndex);
    const topicIndex = quoteIdentifier(this.tables.topicIndex);

    const statements = [
      `CREATE TABLE IF NOT EXISTS ${events} (
        notification_id INTEGER PRIMARY KEY AUTOINCREMENT,
        originator_id TEXT NOT NULL,
        originator_version INTEGER NOT NULL,
        topic TEXT NOT NULL,
        state BLOB NOT NULL
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS ${index}
        ON ${events} (originator_id, originator_version)`,
      `CREATE INDEX IF NOT EXISTS ${topicIndex}
        ON ${events} (topic, notification_id)`,
      `CREATE TABLE IF NOT EXISTS ${snapshots} (
        originator_id TEXT NOT NULL,
        originator_version INTEGER NOT NULL,
        topic TEXT NOT NULL,
        state BLOB NOT NULL,
        PRIMARY KEY (originator_id, originator_version)
      ) WITHOUT ROWID`,
      `CREATE TABLE IF NOT EXISTS ${tracking} (
        application_name TEXT PRIMARY KEY,
        notification_id INTEGER NOT NULL
      ) WITHOUT ROWID`,
      `CREATE TABLE IF NOT EXISTS ${commits} (
        commit_id TEXT PRIMARY KEY,
        notification_ids TEXT NOT NULL
      ) WITHOUT ROWID`,
    ];

    for (const statement of statements) {
      await sql.raw(statement).execute(this.db);
    }
  }

  async append(
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    try {
      const result = await this.writeMutex.run(() =>
        this.db.transaction().execute((trx) => this.appendIn(trx, events, options)),
      );
      if (result.notificationIds.length > 0) {
        this.notify();
      }
      return result;
    } catch (error) {
      if (isSqliteUniqueViolation(error)) {
        if (options?.commitId !== undefined) {
          const replay = await readCommit(this.db, this.tables.commits, options.commitId);
          if (replay !== undefined) {
            return {
              notificationIds: replay,
              tracking: options.tracking ? "recorded" : "not-applicable",
            };
          }
        }
        const conflict = events.length === 1 ? events[0]! : await this.findConflict(events);
        throw new ConcurrencyError(conflict.originatorId, conflict.originatorVersion, {
          cause: error,
        });
      }
      throw error;
    }
  }

  /** Appends inside an existing transaction. Used by `Tx.append` and by `append`. */
  async appendIn(
    db: Kysely<any>,
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    // A retried commit returns the first attempt's rows instead of appending again.
    if (options?.commitId !== undefined) {
      const replay = await readCommit(db, this.tables.commits, options.commitId);
      if (replay !== undefined) {
        return {
          notificationIds: replay,
          tracking: options.tracking ? "recorded" : "not-applicable",
        };
      }
    }

    if (options?.tracking) {
      const advanced = await this.recordTracking(db, options.tracking);
      if (!advanced) {
        return { notificationIds: [], tracking: "already-processed" };
      }
    }

    const notificationIds = await this.insertEvents(db, events);

    if (options?.commitId !== undefined) {
      await writeCommit(db, this.tables.commits, options.commitId, notificationIds);
    }

    return {
      notificationIds,
      tracking: options?.tracking ? "recorded" : "not-applicable",
    };
  }

  /** Single-writer SQLite: a multi-row statement allocates rowids in input order. */
  private async insertEvents(trx: Kysely<any>, events: readonly StoredEvent[]): Promise<number[]> {
    if (events.length === 0) {
      return [];
    }
    if (events.length === 1) {
      return this.insertOneByOne(trx, events);
    }

    const notificationIds: number[] = [];
    for (const batch of chunk(events, 100)) {
      const values = sql.join(
        batch.map(
          (event) =>
            sql`(${event.originatorId}, ${event.originatorVersion}, ${event.topic}, ${event.state})`,
        ),
        sql`, `,
      );
      const result = await sql<{ notification_id: number }>`
        INSERT INTO ${sql.id(this.tables.events)}
          (originator_id, originator_version, topic, state)
        VALUES ${values}
        RETURNING notification_id
      `.execute(trx);
      const batchIds = result.rows
        .map((row) => Number(row.notification_id))
        .sort((left, right) => left - right);
      if (batchIds.length !== batch.length) {
        throw new IllegalStateError(`Inserted ${batchIds.length} rows for ${batch.length} events`);
      }
      notificationIds.push(...batchIds);
    }
    return notificationIds;
  }

  private async insertOneByOne(
    trx: Kysely<any>,
    events: readonly StoredEvent[],
  ): Promise<number[]> {
    const notificationIds: number[] = [];
    for (const event of events) {
      const result = await sql<{ notification_id: number }>`
        INSERT INTO ${sql.id(this.tables.events)}
          (originator_id, originator_version, topic, state)
        VALUES (
          ${event.originatorId},
          ${event.originatorVersion},
          ${event.topic},
          ${event.state}
        )
        RETURNING notification_id
      `.execute(trx);
      notificationIds.push(Number(result.rows[0]!.notification_id));
    }
    return notificationIds;
  }

  private async findConflict(events: readonly StoredEvent[]): Promise<StoredEvent> {
    const seen = new Set<string>();
    for (const event of events) {
      const key = `${event.originatorId}:${event.originatorVersion}`;
      if (seen.has(key)) {
        return event;
      }
      seen.add(key);
    }

    const maxByStream = new Map<string, number | null>();
    for (const event of events) {
      if (maxByStream.has(event.originatorId)) {
        continue;
      }
      const result = await sql<{ version: number | null }>`
        SELECT MAX(originator_version) AS version
        FROM ${sql.id(this.tables.events)}
        WHERE originator_id = ${event.originatorId}
      `.execute(this.db);
      const version = result.rows[0]?.version;
      maxByStream.set(
        event.originatorId,
        version !== null && version !== undefined ? Number(version) : null,
      );
    }

    for (const event of events) {
      const max = maxByStream.get(event.originatorId);
      if (max !== null && max !== undefined && max >= event.originatorVersion) {
        return event;
      }
    }

    return events[0]!;
  }

  async read(streamId: string, options: ReadOptions = {}): Promise<StoredEvent[]> {
    let query = sql<Record<string, unknown>>`
      SELECT originator_id, originator_version, topic, state
      FROM ${sql.id(this.tables.events)}
      WHERE originator_id = ${streamId}
    `;

    if (options.gt !== undefined) {
      query = sql`${query} AND originator_version > ${options.gt}`;
    }
    if (options.lte !== undefined) {
      query = sql`${query} AND originator_version <= ${options.lte}`;
    }
    query = sql`${query} ORDER BY originator_version ${sql.raw(options.desc ? "DESC" : "ASC")}`;
    if (options.limit !== undefined) {
      query = sql`${query} LIMIT ${options.limit}`;
    }

    const result = await query.execute(this.db);
    return result.rows.map(rowToStoredEvent);
  }

  async notifications(options: NotificationOptions): Promise<Notification[]> {
    const start = options.start ?? 1;
    const inclusive = options.inclusiveOfStart ?? true;
    let query = sql<Record<string, unknown>>`
      SELECT
        notification_id AS id,
        originator_id,
        originator_version,
        topic,
        state
      FROM ${sql.id(this.tables.events)}
      WHERE notification_id ${sql.raw(inclusive ? ">=" : ">")} ${start}
    `;

    if (options.stop !== undefined) {
      query = sql`${query} AND notification_id <= ${options.stop}`;
    }
    if (options.topics && options.topics.length > 0) {
      query = sql`${query} AND topic IN (${sql.join(
        options.topics.map((topic) => sql`${topic}`),
        sql`, `,
      )})`;
    }
    query = sql`${query} ORDER BY notification_id ASC LIMIT ${options.limit}`;

    const result = await query.execute(this.db);
    return result.rows.map((row) => ({
      ...rowToStoredEvent(row),
      id: Number(row.id),
    }));
  }

  async maxNotificationId(options: NotificationMaxOptions = {}): Promise<number> {
    const topics = options.topics;
    let query = sql<{ max_id: number | null }>`
      SELECT COALESCE(MAX(notification_id), 0) AS max_id
      FROM ${sql.id(this.tables.events)}
    `;
    if (topics && topics.length > 0) {
      query = sql`${query} WHERE topic IN (${sql.join(
        topics.map((topic) => sql`${topic}`),
        sql`, `,
      )})`;
    }
    const result = await query.execute(this.db);
    return Number(result.rows[0]?.max_id ?? 0);
  }

  async maxTrackingId(applicationName: string): Promise<number | null> {
    const result = await sql<{ notification_id: number }>`
      SELECT notification_id
      FROM ${sql.id(this.tables.tracking)}
      WHERE application_name = ${applicationName}
    `.execute(this.db);
    const row = result.rows[0];
    return row ? Number(row.notification_id) : null;
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  private notify(): void {
    for (const listener of [...this.listeners]) {
      listener();
    }
  }

  async appendSnapshots(events: readonly StoredEvent[]): Promise<void> {
    if (events.length === 0) {
      return;
    }
    const unique = new Map<string, StoredEvent>();
    for (const event of events) {
      unique.set(`${event.originatorId}:${event.originatorVersion}`, event);
    }

    await this.writeMutex.run(() =>
      this.db.transaction().execute(async (trx) => {
        for (const batch of chunk([...unique.values()], 100)) {
          const values = sql.join(
            batch.map(
              (event) =>
                sql`(${event.originatorId}, ${event.originatorVersion}, ${event.topic}, ${event.state})`,
            ),
            sql`, `,
          );
          await sql`
            INSERT INTO ${sql.id(this.tables.snapshots)}
              (originator_id, originator_version, topic, state)
            VALUES ${values}
            ON CONFLICT (originator_id, originator_version) DO UPDATE
            SET topic = excluded.topic, state = excluded.state
          `.execute(trx);
        }
      }),
    );
  }

  async readSnapshots(streamId: string, options: ReadOptions = {}): Promise<StoredEvent[]> {
    let query = sql<Record<string, unknown>>`
      SELECT originator_id, originator_version, topic, state
      FROM ${sql.id(this.tables.snapshots)}
      WHERE originator_id = ${streamId}
    `;

    if (options.gt !== undefined) {
      query = sql`${query} AND originator_version > ${options.gt}`;
    }
    if (options.lte !== undefined) {
      query = sql`${query} AND originator_version <= ${options.lte}`;
    }
    query = sql`${query} ORDER BY originator_version ${sql.raw(options.desc ? "DESC" : "ASC")}`;
    if (options.limit !== undefined) {
      query = sql`${query} LIMIT ${options.limit}`;
    }

    const result = await query.execute(this.db);
    return result.rows.map(rowToStoredEvent);
  }

  async transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
    const result = await this.writeMutex.run(() =>
      this.db.transaction().execute((trx) => fn(new SqliteTx(trx, this.tables, this))),
    );
    this.notify();
    return result;
  }

  async acquireLock(): Promise<() => Promise<void>> {
    // SQLite is single-writer. A cross-process runner lock is not meaningful.
    return async () => undefined;
  }

  async close(): Promise<void> {
    this.listeners.clear();
    if (!this.ownsConnection) {
      return;
    }
    await this.db.destroy();
    this.client.close();
  }

  private async recordTracking(trx: Kysely<any>, tracking: Tracking): Promise<boolean> {
    const result = await sql<{ notification_id: number }>`
      INSERT INTO ${sql.id(this.tables.tracking)}
        (application_name, notification_id)
      VALUES (${tracking.applicationName}, ${tracking.notificationId})
      ON CONFLICT (application_name) DO UPDATE
      SET notification_id = excluded.notification_id
      WHERE ${sql.id(this.tables.tracking)}.notification_id < excluded.notification_id
      RETURNING notification_id
    `.execute(trx);
    return result.rows.length > 0;
  }
}

export async function createSqlitePersistence(
  config: SqlitePersistenceConfig,
): Promise<SqlitePersistence> {
  const connection = await openSqlite(config);
  try {
    const persistence = new SqlitePersistence(
      connection.db,
      connection.client,
      config.tablePrefix ?? "",
      true,
    );
    if (config.createTables ?? true) {
      await persistence.ensureSchema();
    }
    return persistence;
  } catch (error) {
    await connection.db.destroy().catch(() => undefined);
    connection.client.close();
    throw error;
  }
}

export async function createSqlitePersistenceHost(
  config: SqlitePersistenceConfig,
): Promise<PersistenceHost> {
  const { db, client } = await openSqlite(config);
  const persistences = new Map<string, Promise<SqlitePersistence>>();

  return {
    persistence(prefix: string, options: PersistenceNamespaceOptions = {}) {
      let persistence = persistences.get(prefix);
      if (persistence === undefined) {
        const created = new SqlitePersistence(db, client, prefix, false);
        persistence = (async () => {
          if (options.createTables ?? true) {
            await created.ensureSchema();
          }
          return created;
        })();
        persistences.set(prefix, persistence);
      }
      return persistence;
    },
    async close() {
      persistences.clear();
      await db.destroy();
      client.close();
    },
  };
}

interface SqliteConnection {
  readonly client: libsql.Client;
  readonly db: Kysely<any>;
}

async function openSqlite(config: SqlitePersistenceConfig): Promise<SqliteConnection> {
  const client = libsql.createClient({ url: config.url });
  const db = new Kysely<any>({
    dialect: new LibsqlDialect({ client }),
  });

  const busyTimeout = Math.max(0, Math.floor(config.busyTimeoutMs ?? 5000));
  try {
    await sql.raw(`PRAGMA busy_timeout = ${busyTimeout}`).execute(db);
    if (!config.url.includes(":memory:")) {
      const journalMode = config.journalMode ?? "WAL";
      const allowedJournalModes = new Set([
        "WAL",
        "DELETE",
        "TRUNCATE",
        "PERSIST",
        "MEMORY",
        "OFF",
      ]);
      if (!allowedJournalModes.has(journalMode)) {
        throw new TypeError(`Invalid SQLite journal mode: "${journalMode}"`);
      }
      await sql.raw(`PRAGMA journal_mode = ${journalMode}`).execute(db);
    }
    return { client, db };
  } catch (error) {
    await db.destroy().catch(() => undefined);
    client.close();
    throw error;
  }
}
