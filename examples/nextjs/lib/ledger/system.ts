import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import {
  ProjectionRunner,
  SingleThreadedRunner,
  System,
  createPersistence,
  type Persistence,
} from "eventsourcing";
import { Audit } from "./audit";
import { Account, AccountOpened, AuditLog, MoneyDeposited, MoneyWithdrawn } from "./domain";
import { Ledger } from "./ledger";
import { AccountBalances } from "./projection";
import { ensureReadModel } from "./read-model";

export interface LedgerSystem {
  readonly ledger: Ledger;
  readonly audit: Audit;
  readonly ledgerPersistence: Persistence;
  readonly auditPersistence: Persistence;
  readonly projectionRunner: ProjectionRunner;
  readonly systemRunner: SingleThreadedRunner;
  waitForProjection(notificationId: number, timeoutMs?: number): Promise<void>;
  waitForAudit(notificationId: number, timeoutMs?: number): Promise<void>;
}

async function waitForTracking(
  persistence: Persistence,
  applicationName: string,
  target: number,
  timeoutMs: number,
): Promise<void> {
  const startedAt = Date.now();
  for (;;) {
    const current = await persistence.maxTrackingId(applicationName);
    if (current !== null && current >= target) {
      return;
    }
    if (Date.now() - startedAt > timeoutMs) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

async function createPersistences(): Promise<{
  ledger: Persistence;
  audit: Persistence;
}> {
  if (process.env.LEDGER_DB === "postgres") {
    const connectionString = process.env.LEDGER_DATABASE_URL;
    if (!connectionString) {
      throw new Error("LEDGER_DATABASE_URL is required when LEDGER_DB=postgres");
    }
    const ledger = await createPersistence({
      dialect: "postgres",
      connectionString,
      schema: "public",
    });
    const audit = await createPersistence({
      dialect: "postgres",
      connectionString,
      schema: "audit",
    });
    return { ledger, audit };
  }

  const dataDirectory = process.env.LEDGER_DATA_DIR ?? join(process.cwd(), "data");
  await mkdir(dataDirectory, { recursive: true });
  const url = (name: string) =>
    `file:${join(/* turbopackIgnore: true */ dataDirectory, name).replaceAll("\\", "/")}`;

  const ledger = await createPersistence({
    dialect: "sqlite",
    url: url("ledger.db"),
  });
  const audit = await createPersistence({
    dialect: "sqlite",
    url: url("audit.db"),
  });
  return { ledger, audit };
}

async function seedIfEmpty(
  ledger: Ledger,
  projectionRunner: ProjectionRunner,
  audit: Audit,
): Promise<void> {
  if ((await ledger.notificationLog.maxNotificationId()) > 0) {
    return;
  }

  const alice = Account.create({ owner: "Alice", balanceCents: 125_000 });
  const bob = Account.create({ owner: "Bob", balanceCents: 48_250 });
  const recordings = await ledger.save(alice, bob);
  const lastId = recordings.at(-1)?.notification.id;
  if (lastId === undefined) {
    return;
  }

  await projectionRunner.waitFor(lastId, 10_000).catch(() => undefined);
  await audit.waitFor(lastId, { timeoutMs: 10_000 }).catch(() => undefined);
}

async function createLedgerSystem(): Promise<LedgerSystem> {
  const { ledger: ledgerPersistence, audit: auditPersistence } = await createPersistences();

  await ensureReadModel(ledgerPersistence);

  const ledger = new Ledger({
    name: "Ledger",
    persistence: ledgerPersistence,
    // `aggregates` is enough: every @event/@on topic is registered automatically.
    aggregates: [Account],
  });
  const audit = new Audit({
    name: "Audit",
    persistence: auditPersistence,
    aggregates: [AuditLog],
    followTopics: [AccountOpened.topic, MoneyDeposited.topic, MoneyWithdrawn.topic],
    onError: (error) => console.error("[audit]", error),
  });

  // The tracking rows live in the ledger database, so `persistence` is inferred from the source.
  const projectionRunner = new ProjectionRunner(new AccountBalances(), {
    source: ledger,
    startFrom: "beginning",
    pollIntervalMs: 200,
    onError: (error) => console.error("[projection]", error),
  });

  // Declaring the system with instances means no `createApplication` factory is needed.
  const systemRunner = new SingleThreadedRunner(new System({ pipes: [[ledger, audit]] }), {
    pollIntervalMs: 200,
    runnerLock: false,
    closeApplications: false,
    onError: (error, name) => console.error(`[${name}]`, error),
  });

  await systemRunner.start();
  await projectionRunner.start();
  await seedIfEmpty(ledger, projectionRunner, audit);

  return {
    ledger,
    audit,
    ledgerPersistence,
    auditPersistence,
    projectionRunner,
    systemRunner,
    async waitForProjection(notificationId, timeoutMs = 5_000) {
      await projectionRunner.waitFor(notificationId, timeoutMs).catch(() => undefined);
    },
    // `Follower.waitFor` replaces the hand-rolled polling loop over maxTrackingId().
    async waitForAudit(notificationId, timeoutMs = 5_000) {
      await audit.waitFor(notificationId, { timeoutMs }).catch(() => undefined);
    },
  };
}

const globalForLedger = globalThis as unknown as {
  __ledgerSystem?: Promise<LedgerSystem>;
};

/**
 * Lazily creates the ledger system once per Node process.
 *
 * In development Next.js may re-evaluate modules on hot reload, so the promise
 * is stored on globalThis to avoid starting duplicate runners.
 */
export function getLedgerSystem(): Promise<LedgerSystem> {
  if (!globalForLedger.__ledgerSystem) {
    globalForLedger.__ledgerSystem = createLedgerSystem().catch((error) => {
      delete globalForLedger.__ledgerSystem;
      throw error;
    });
  }
  return globalForLedger.__ledgerSystem;
}
