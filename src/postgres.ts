import { Pool, type PoolConfig } from "pg";
import { Kysely, PostgresDialect, sql } from "kysely";
import { ConcurrencyError, IllegalStateError, RunnerLockError } from "./domain/errors.js";
import type {
  AppendOptions,
  Notification,
  NotificationOptions,
  Persistence,
  ReadOptions,
  StoredEvent,
  Tracking,
  TrackingResult,
  Tx,
} from "./persistence/types.js";
import { readCommit, writeCommit } from "./sql/commit-ledger.js";
import {
  assertIdentifier,
  assertTablePrefix,
  chunk,
  isPostgresUniqueViolation,
  quoteIdentifier,
  rowToStoredEvent,
} from "./sql/helpers.js";

export interface PostgresPersistenceConfig {
  readonly connectionString?: string;
  readonly host?: string;
  readonly port?: number;
  readonly user?: string;
  readonly password?: string;
  readonly database?: string;
  readonly schema?: string;
  readonly tablePrefix?: string;
  readonly createTables?: boolean;
  readonly advisoryLock?: boolean;
  readonly lockTimeoutMs?: number;
  readonly pool?: PoolConfig;
}

export interface PostgresPersistenceOptions {
  readonly db: Kysely<any>;
  readonly pool?: Pool;
  readonly schema?: string;
  readonly tablePrefix?: string;
  readonly advisoryLock?: boolean;
  readonly lockTimeoutMs?: number;
}

interface Tables {
  readonly events: string;
  readonly snapshots: string;
  readonly tracking: string;
  readonly commits: string;
  readonly eventsIndex: string;
}

function buildTables(prefix: string): Tables {
  assertTablePrefix(prefix);
  return {
    events: `${prefix}stored_events`,
    snapshots: `${prefix}stored_snapshots`,
    tracking: `${prefix}tracking`,
    commits: `${prefix}stored_commits`,
    eventsIndex: `${prefix}stored_events_notification_id_idx`,
  };
}

class PostgresTx implements Tx {
  constructor(
    readonly db: Kysely<any>,
    private readonly persistence: PostgresPersistence,
  ) {}

  recordTracking(tracking: Tracking): Promise<boolean> {
    return this.persistence.recordTrackingIn(this.db, tracking);
  }

  append(
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    return this.persistence.appendIn(this.db, events, options);
  }
}

export class PostgresPersistence implements Persistence {
  private readonly tables: Tables;
  private readonly schema: string | undefined;
  private readonly advisoryLock: boolean;
  private readonly lockTimeoutMs: number;

  constructor(private readonly options: PostgresPersistenceOptions) {
    this.tables = buildTables(options.tablePrefix ?? "");
    this.schema = options.schema;
    this.advisoryLock = options.advisoryLock ?? true;
    this.lockTimeoutMs = options.lockTimeoutMs ?? 2000;
  }

  get db(): Kysely<any> {
    return this.options.db;
  }

  async ensureSchema(): Promise<void> {
    if (this.schema) {
      assertIdentifier(this.schema, "schema");
      await sql.raw(`CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(this.schema)}`).execute(this.db);
    }

    const events = this.tableSql(this.tables.events);
    const snapshots = this.tableSql(this.tables.snapshots);
    const tracking = this.tableSql(this.tables.tracking);
    const commits = this.tableSql(this.tables.commits);
    const index = quoteIdentifier(this.tables.eventsIndex);

    const statements = [
      `CREATE TABLE IF NOT EXISTS ${events} (
        originator_id text NOT NULL,
        originator_version bigint NOT NULL,
        topic text NOT NULL,
        state bytea NOT NULL,
        notification_id bigserial,
        PRIMARY KEY (originator_id, originator_version)
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS ${index}
        ON ${events} (notification_id ASC)`,
      `CREATE TABLE IF NOT EXISTS ${snapshots} (
        originator_id text NOT NULL,
        originator_version bigint NOT NULL,
        topic text NOT NULL,
        state bytea NOT NULL,
        PRIMARY KEY (originator_id, originator_version)
      )`,
      `CREATE TABLE IF NOT EXISTS ${tracking} (
        application_name text PRIMARY KEY,
        notification_id bigint NOT NULL
      )`,
      `CREATE TABLE IF NOT EXISTS ${commits} (
        commit_id text PRIMARY KEY,
        notification_ids text NOT NULL
      )`,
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
      return await this.db.transaction().execute((trx) => this.appendIn(trx, events, options));
    } catch (error) {
      if (isPostgresUniqueViolation(error)) {
        // A concurrent retry may have written the same commit first: return its rows.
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
    if (this.advisoryLock) {
      if (this.lockTimeoutMs > 0) {
        await sql`
          SELECT set_config('lock_timeout', ${`${Math.floor(this.lockTimeoutMs)}ms`}, true)
        `.execute(db);
      }
      const lockKey = `eventsourcing:${this.schema ?? "public"}.${this.tables.events}`;
      await sql`
        SELECT pg_advisory_xact_lock(hashtextextended(${lockKey}, 0))
      `.execute(db);
    }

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
      const advanced = await this.recordTrackingIn(db, options.tracking);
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

  /**
   * Inserts one statement per chunk when ordering is guaranteed (the advisory lock is held).
   * Sorting the returned ids restores input order: the sequence is allocated row by row inside
   * the statement, so the ids are ascending in the same order.
   */
  private async insertEvents(trx: Kysely<any>, events: readonly StoredEvent[]): Promise<number[]> {
    if (events.length === 0) {
      return [];
    }
    if (!this.advisoryLock || events.length === 1) {
      return this.insertOneByOne(trx, events);
    }

    const notificationIds: number[] = [];
    for (const batch of chunk(events, 500)) {
      const values = sql.join(
        batch.map(
          (event) =>
            sql`(${event.originatorId}, ${event.originatorVersion}, ${event.topic}, ${event.state})`,
        ),
        sql`, `,
      );
      const result = await sql<{ notification_id: string | number }>`
        INSERT INTO ${this.tableId(this.tables.events)}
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
      const result = await sql<{ notification_id: string | number }>`
        INSERT INTO ${this.tableId(this.tables.events)}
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

  /** Finds the event that made a batch fail, after the failed transaction rolled back. */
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
      const result = await sql<{ version: string | number | null }>`
        SELECT MAX(originator_version) AS version
        FROM ${this.tableId(this.tables.events)}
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
      FROM ${this.tableId(this.tables.events)}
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
      FROM ${this.tableId(this.tables.events)}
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

  async maxNotificationId(): Promise<number> {
    const result = await sql<{ max_id: string | number | null }>`
      SELECT COALESCE(MAX(notification_id), 0) AS max_id
      FROM ${this.tableId(this.tables.events)}
    `.execute(this.db);
    return Number(result.rows[0]?.max_id ?? 0);
  }

  async maxTrackingId(applicationName: string): Promise<number | null> {
    const result = await sql<{ notification_id: string | number }>`
      SELECT notification_id
      FROM ${this.tableId(this.tables.tracking)}
      WHERE application_name = ${applicationName}
    `.execute(this.db);
    const row = result.rows[0];
    return row ? Number(row.notification_id) : null;
  }

  async appendSnapshots(events: readonly StoredEvent[]): Promise<void> {
    if (events.length === 0) {
      return;
    }
    // Last write wins, matching the per-row upsert order; dedupe keeps Postgres happy when the
    // same (stream, version) appears twice in one statement.
    const unique = new Map<string, StoredEvent>();
    for (const event of events) {
      unique.set(`${event.originatorId}:${event.originatorVersion}`, event);
    }

    await this.db.transaction().execute(async (trx) => {
      for (const batch of chunk([...unique.values()], 500)) {
        const values = sql.join(
          batch.map(
            (event) =>
              sql`(${event.originatorId}, ${event.originatorVersion}, ${event.topic}, ${event.state})`,
          ),
          sql`, `,
        );
        await sql`
          INSERT INTO ${this.tableId(this.tables.snapshots)}
            (originator_id, originator_version, topic, state)
          VALUES ${values}
          ON CONFLICT (originator_id, originator_version) DO UPDATE
          SET topic = EXCLUDED.topic, state = EXCLUDED.state
        `.execute(trx);
      }
    });
  }

  async readSnapshots(streamId: string, options: ReadOptions = {}): Promise<StoredEvent[]> {
    let query = sql<Record<string, unknown>>`
      SELECT originator_id, originator_version, topic, state
      FROM ${this.tableId(this.tables.snapshots)}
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
    return this.db.transaction().execute((trx) => fn(new PostgresTx(trx, this)));
  }

  async acquireLock(name: string): Promise<() => Promise<void>> {
    if (!this.options.pool) {
      return async () => undefined;
    }

    const client = await this.options.pool.connect();
    const key = `eventsourcing:${name}`;
    try {
      const result = await client.query<{ locked: boolean }>(
        "SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS locked",
        [key],
      );
      if (!result.rows[0]?.locked) {
        throw new RunnerLockError(name);
      }

      let released = false;
      return async () => {
        if (released) {
          return;
        }
        released = true;
        try {
          await client.query("SELECT pg_advisory_unlock(hashtextextended($1, 0))", [key]);
        } finally {
          client.release();
        }
      };
    } catch (error) {
      client.release();
      throw error;
    }
  }

  async close(): Promise<void> {
    await this.db.destroy();
  }

  /** @internal */
  async recordTrackingIn(db: Kysely<any>, tracking: Tracking): Promise<boolean> {
    const result = await sql<{ notification_id: string | number }>`
      INSERT INTO ${this.tableId(this.tables.tracking)}
        (application_name, notification_id)
      VALUES (${tracking.applicationName}, ${tracking.notificationId})
      ON CONFLICT (application_name) DO UPDATE
      SET notification_id = EXCLUDED.notification_id
      WHERE ${sql.id(this.tables.tracking)}.notification_id < EXCLUDED.notification_id
      RETURNING notification_id
    `.execute(db);
    return result.rows.length > 0;
  }

  private tableId(name: string) {
    return this.schema ? sql.id(this.schema, name) : sql.id(name);
  }

  private tableSql(name: string): string {
    return this.schema
      ? `${quoteIdentifier(this.schema)}.${quoteIdentifier(name)}`
      : quoteIdentifier(name);
  }
}

export async function createPostgresPersistence(
  config: PostgresPersistenceConfig,
): Promise<PostgresPersistence> {
  const poolConfig: PoolConfig = {
    ...config.pool,
    ...(config.connectionString !== undefined ? { connectionString: config.connectionString } : {}),
    ...(config.host !== undefined ? { host: config.host } : {}),
    ...(config.port !== undefined ? { port: config.port } : {}),
    ...(config.user !== undefined ? { user: config.user } : {}),
    ...(config.password !== undefined ? { password: config.password } : {}),
    ...(config.database !== undefined ? { database: config.database } : {}),
  };

  const pool = new Pool(poolConfig);
  const db = new Kysely<any>({
    dialect: new PostgresDialect({ pool }),
  });

  const persistence = new PostgresPersistence({
    db,
    pool,
    ...(config.schema !== undefined ? { schema: config.schema } : {}),
    ...(config.tablePrefix !== undefined ? { tablePrefix: config.tablePrefix } : {}),
    ...(config.advisoryLock !== undefined ? { advisoryLock: config.advisoryLock } : {}),
    ...(config.lockTimeoutMs !== undefined ? { lockTimeoutMs: config.lockTimeoutMs } : {}),
  });

  if (config.createTables ?? true) {
    await persistence.ensureSchema();
  }
  return persistence;
}
