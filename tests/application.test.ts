import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { NotificationLog } from "../src/application/notification-log.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { AggregateNotFoundError, ConcurrencyError } from "../src/domain/errors.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { ProcessApplication } from "../src/system/process-application.js";
import { waitFor } from "./helpers.js";

const AccountOpened = defineEvent<{ owner: string }>("bank.AccountOpened");
const MoneyDeposited = defineEvent<{ amount: number }>("bank.MoneyDeposited");
const MoneyWithdrawn = defineEvent<{ amount: number }>("bank.MoneyWithdrawn");
const AuditLogCreated = defineEvent<Record<string, never>>("audit.LogCreated");
const AuditRecorded = defineEvent<{ accountId: string; amount: number }>("audit.Recorded");

class Account extends Aggregate {
  static readonly topic = "bank.Account";
  static readonly snapshotEvery = 2;

  owner = "";
  balance = 0;

  constructor(id: string) {
    super(id);
  }

  static open<T extends Account>(this: new (id: string) => T, id: string, owner: string): T {
    const account = new this(id);
    account.trigger(AccountOpened, { owner });
    return account;
  }

  deposit(amount: number): void {
    this.trigger(MoneyDeposited, { amount });
  }

  withdraw(amount: number): void {
    this.trigger(MoneyWithdrawn, { amount });
  }

  toSnapshot(): unknown {
    return { owner: this.owner, balance: this.balance };
  }

  static fromSnapshot<T extends Account>(
    this: new (id: string) => T,
    id: string,
    version: number,
    state: unknown,
    timestamp: Date,
  ): T {
    const snapshot = state as { owner: string; balance: number };
    const account = new this(id);
    account.owner = snapshot.owner;
    account.balance = snapshot.balance;
    account.hydrateMeta(version, timestamp);
    return account;
  }

  @on(AccountOpened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.owner = event.data.owner;
  }

  @on(MoneyDeposited)
  private whenDeposited(event: DomainEvent<{ amount: number }>): void {
    this.balance += event.data.amount;
  }

  @on(MoneyWithdrawn)
  private whenWithdrawn(event: DomainEvent<{ amount: number }>): void {
    this.balance -= event.data.amount;
  }
}

class AuditLog extends Aggregate {
  static readonly topic = "audit.Log";

  entries: Array<{ accountId: string; amount: number }> = [];

  constructor(id: string) {
    super(id);
  }

  static open(id: string): AuditLog {
    const log = new AuditLog(id);
    log.trigger(AuditLogCreated, {});
    return log;
  }

  record(accountId: string, amount: number): void {
    this.trigger(AuditRecorded, { accountId, amount });
  }

  @on(AuditLogCreated)
  private whenCreated(): void {
    this.entries = [];
  }

  @on(AuditRecorded)
  private whenRecorded(event: DomainEvent<{ accountId: string; amount: number }>): void {
    this.entries.push(event.data);
  }
}

class AuditProcess extends ProcessApplication {
  @on(MoneyDeposited)
  async whenDeposited(
    event: DomainEvent<{ amount: number }>,
    context: ProcessingContext,
  ): Promise<void> {
    let log: AuditLog;
    try {
      log = await this.repository.get(AuditLog, "audit");
    } catch (error) {
      if (!(error instanceof AggregateNotFoundError)) {
        throw error;
      }
      log = AuditLog.open("audit");
    }
    log.record(event.meta.originatorId, event.data.amount);
    context.collect(log);
  }
}

function topics(): TopicRegistry {
  return new TopicRegistry([
    AccountOpened,
    MoneyDeposited,
    MoneyWithdrawn,
    AuditLogCreated,
    AuditRecorded,
  ]);
}

function createApp(persistence: MemoryPersistence, name = "Accounts"): Application {
  return new Application({ name, persistence, topics: topics() });
}

describe("Application and Repository", () => {
  it("saves aggregates and loads them from the repository", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");

    const recordings = await app.save(account);
    expect(recordings).toHaveLength(1);
    expect(recordings[0]!.notification.id).toBe(1);

    account.deposit(50);
    await app.save(account);

    const loaded = await app.repository.get(Account, "account-1");
    expect(loaded.owner).toBe("Alice");
    expect(loaded.balance).toBe(50);
    expect(loaded.currentVersion).toBe(2);
  });

  it("uses snapshots and replays only newer events", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");
    await app.save(account);

    account.deposit(10);
    await app.save(account);

    account.deposit(5);
    await app.save(account);

    const snapshots = await persistence.readSnapshots("account-1");
    expect(snapshots.map((snapshot) => snapshot.originatorVersion)).toEqual([2]);

    const loaded = await app.repository.get(Account, "account-1");
    expect(loaded.balance).toBe(15);
    expect(loaded.currentVersion).toBe(3);
  });

  it("loads a historical version", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");
    await app.save(account);

    account.deposit(10);
    await app.save(account);

    account.deposit(5);
    await app.save(account);

    const historical = await app.repository.get(Account, "account-1", {
      version: 2,
    });
    expect(historical.balance).toBe(10);
    expect(historical.currentVersion).toBe(2);
  });

  it("throws AggregateNotFoundError for a missing aggregate", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    await expect(app.repository.get(Account, "missing")).rejects.toBeInstanceOf(
      AggregateNotFoundError,
    );
    expect(await app.repository.exists(Account, "missing")).toBe(false);
  });

  it("detects concurrent appends", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");
    await app.save(account);

    const first = await app.repository.get(Account, "account-1");
    const second = await app.repository.get(Account, "account-1");
    first.deposit(10);
    second.deposit(20);

    await app.save(first);
    await expect(app.save(second)).rejects.toBeInstanceOf(ConcurrencyError);
  });

  it("exposes a notification log", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");
    await app.save(account);
    account.deposit(10);
    await app.save(account);

    const log = new NotificationLog(persistence);
    const notifications = await log.select({ limit: 10 });
    expect(notifications).toHaveLength(2);
    expect(notifications[0]!.topic).toBe("bank.AccountOpened");
    expect(notifications[1]!.topic).toBe("bank.MoneyDeposited");

    const section = await log.section("1,10");
    expect(section.id).toBe("1,2");
    expect(section.items).toHaveLength(2);
  });

  it("returns no recordings when there is nothing to save", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.open("account-1", "Alice");
    await app.save(account);
    expect(await app.save(account)).toEqual([]);
  });
});

describe("ProcessApplication", () => {
  it("follows a leader, records tracking, and is idempotent", async () => {
    const leaderPersistence = new MemoryPersistence();
    const followerPersistence = new MemoryPersistence();
    const leader = createApp(leaderPersistence, "Accounts");
    const follower = new AuditProcess({
      name: "Audit",
      persistence: followerPersistence,
      topics: topics(),
      followTopics: [MoneyDeposited.topic],
    });

    follower.follow({
      name: leader.name,
      log: leader.notificationLog,
      mapper: leader.mapper,
    });
    leader.lead(follower);

    const account = Account.open("account-1", "Alice");
    await leader.save(account);
    account.deposit(10);
    await leader.save(account);

    await waitFor(async () => (await followerPersistence.maxTrackingId("Audit:Accounts")) !== null);

    const auditLog = await follower.repository.get(AuditLog, "audit");
    expect(auditLog.entries).toEqual([{ accountId: "account-1", amount: 10 }]);
    expect(await followerPersistence.maxTrackingId("Audit:Accounts")).toBe(2);

    await follower.pullAndProcess("Accounts");
    const reloaded = await follower.repository.get(AuditLog, "audit");
    expect(reloaded.entries).toHaveLength(1);
    expect(reloaded.currentVersion).toBe(2);
  });

  it("forbids save() inside a policy", async () => {
    let caught: unknown;

    class BadProcess extends ProcessApplication {
      @on(MoneyDeposited)
      async whenDeposited(): Promise<void> {
        await this.save();
      }
    }

    const leaderPersistence = new MemoryPersistence();
    const followerPersistence = new MemoryPersistence();
    const leader = createApp(leaderPersistence, "Accounts");
    const follower = new BadProcess({
      name: "Bad",
      persistence: followerPersistence,
      topics: topics(),
      followTopics: [MoneyDeposited.topic],
      onError: (error) => {
        caught = error;
      },
    });
    follower.follow({ name: leader.name, log: leader.notificationLog });
    leader.lead(follower);

    const account = Account.open("account-1", "Alice");
    await leader.save(account);
    account.deposit(1);
    await leader.save(account);

    await waitFor(() => caught !== undefined);

    expect(caught).toBeInstanceOf(Error);
    expect((caught as Error).message).toContain("Do not call save()");
    expect(await followerPersistence.maxTrackingId("Bad:Accounts")).toBeNull();
  });
});
