import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { createSqlitePersistence } from "../src/sqlite.js";

const directory = await mkdtemp(join(tmpdir(), "eventsourcing-app-"));
let counter = 0;

afterAll(async () => {
  for (let attempt = 0; attempt < 10; attempt += 1) {
    try {
      await rm(directory, { recursive: true, force: true });
      return;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
});

const Opened = defineEvent<{ owner: string }>("sqlite.AccountOpened");
const Deposited = defineEvent<{ amount: number }>("sqlite.MoneyDeposited");

class Account extends Aggregate {
  static readonly topic = "sqlite.Account";
  static readonly snapshotEvery = 2;

  owner = "";
  balance = 0;

  constructor(id: string) {
    super(id);
  }

  static open<T extends Account>(this: new (id: string) => T, id: string, owner: string): T {
    const account = new this(id);
    account.trigger(Opened, { owner });
    return account;
  }

  deposit(amount: number): void {
    this.trigger(Deposited, { amount });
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

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.owner = event.data.owner;
  }

  @on(Deposited)
  private whenDeposited(event: DomainEvent<{ amount: number }>): void {
    this.balance += event.data.amount;
  }
}

describe("Application with SQLite", () => {
  it("saves, snapshots, reloads, and reads the notification log", async () => {
    const persistence = await createSqlitePersistence({
      url: `file:${join(directory, `app-${counter++}.db`).replaceAll("\\", "/")}`,
    });

    try {
      const app = new Application({
        name: "Accounts",
        persistence,
        topics: new TopicRegistry([Opened, Deposited]),
      });

      const account = Account.open("account-1", "Alice");
      await app.save(account);
      account.deposit(10);
      await app.save(account);
      account.deposit(5);
      await app.save(account);

      const snapshots = await persistence.readSnapshots("account-1");
      expect(snapshots.map((snapshot) => snapshot.originatorVersion)).toEqual([2]);

      const loaded = await app.repository.get(Account, "account-1");
      expect(loaded.owner).toBe("Alice");
      expect(loaded.balance).toBe(15);
      expect(loaded.currentVersion).toBe(3);

      const notifications = await app.notificationLog.select({ limit: 10 });
      expect(notifications).toHaveLength(3);
      expect(notifications.map((notification) => notification.topic)).toEqual([
        "sqlite.AccountOpened",
        "sqlite.MoneyDeposited",
        "sqlite.MoneyDeposited",
      ]);

      const historical = await app.repository.get(Account, "account-1", {
        version: 2,
      });
      expect(historical.balance).toBe(10);
    } finally {
      await persistence.close();
    }
  });
});
