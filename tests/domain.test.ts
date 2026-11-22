import { describe, expect, it } from "vitest";
import { Aggregate } from "../src/domain/aggregate.js";
import { OriginatorIdError, OriginatorVersionError } from "../src/domain/errors.js";
import { on } from "../src/domain/handlers.js";
import { defineEvent, type DomainEvent, type EventMeta } from "../src/domain/types.js";

const Opened = defineEvent<{ balance: number }>("test.AccountOpened");
const Deposited = defineEvent<{ amount: number }>("test.MoneyDeposited");
const Withdrawn = defineEvent<{ amount: number }>("test.MoneyWithdrawn");

function meta(version: number): EventMeta {
  return {
    originatorId: "account-1",
    originatorVersion: version,
    timestamp: new Date("2026-01-01T00:00:00.000Z"),
  };
}

class Account extends Aggregate {
  balance = 0;

  constructor(id: string) {
    super(id);
  }

  static open<T extends Account>(this: new (id: string) => T, id: string, balance: number): T {
    const account = new this(id);
    account.trigger(Opened, { balance });
    return account;
  }

  deposit(amount: number): void {
    this.trigger(Deposited, { amount });
  }

  withdraw(amount: number): void {
    this.trigger(Withdrawn, { amount });
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ balance: number }>): void {
    this.balance = event.data.balance;
  }

  @on(Deposited)
  private whenDeposited(event: DomainEvent<{ amount: number }>): void {
    this.balance += event.data.amount;
  }
}

class SavingsAccount extends Account {
  @on(Withdrawn)
  private whenWithdrawn(event: DomainEvent<{ amount: number }>): void {
    this.balance -= event.data.amount;
  }
}

class ExplodingAccount extends Aggregate {
  constructor(id: string) {
    super(id);
  }

  static open(id: string): ExplodingAccount {
    const account = new ExplodingAccount(id);
    account.trigger(Opened, { balance: 0 });
    return account;
  }

  explode(): void {
    this.trigger(Deposited, { amount: 1 });
  }

  @on(Opened)
  private whenOpened(): void {
    // fine
  }

  @on(Deposited)
  private whenDeposited(): void {
    throw new Error("boom");
  }
}

describe("defineEvent", () => {
  it("exposes stable topic and schema version", () => {
    expect(Opened.topic).toBe("test.AccountOpened");
    expect(Opened.schemaVersion).toBe(1);
  });

  it("constructs a domain event with meta and data", () => {
    const event = new Opened(meta(1), { balance: 10 });
    expect(event.meta.originatorId).toBe("account-1");
    expect(event.meta.originatorVersion).toBe(1);
    expect(event.data.balance).toBe(10);
  });
});

describe("Aggregate", () => {
  it("triggers events, applies them, and tracks pending events", () => {
    const account = Account.open("account-1", 100);
    expect(account.currentVersion).toBe(1);
    expect(account.balance).toBe(100);
    expect(account.pendingEvents).toHaveLength(1);
    expect(account.pendingEvents[0]?.constructor).toBe(Opened);

    account.deposit(25);
    expect(account.currentVersion).toBe(2);
    expect(account.balance).toBe(125);
    expect(account.pendingEvents).toHaveLength(2);
  });

  it("drains pending events in order", () => {
    const account = Account.open("account-1", 100);
    account.deposit(5);
    account.deposit(6);

    const events = account.collectEvents();
    expect(events).toHaveLength(3);
    expect(events.map((event) => event.meta.originatorVersion)).toEqual([1, 2, 3]);
    expect(account.pendingEvents).toHaveLength(0);
    expect(account.collectEvents()).toHaveLength(0);
  });

  it("rehydrates from events without leaving pending events", () => {
    const events = [
      new Opened(meta(1), { balance: 100 }),
      new Deposited(meta(2), { amount: 20 }),
      new Deposited(meta(3), { amount: 3 }),
    ];

    const account = Account.rehydrate("account-1", events);
    expect(account.balance).toBe(123);
    expect(account.currentVersion).toBe(3);
    expect(account.pendingEvents).toHaveLength(0);
    expect(account.createdAt?.toISOString()).toBe("2026-01-01T00:00:00.000Z");
  });

  it("supports handlers defined on subclasses", () => {
    const account = SavingsAccount.open("account-1", 100);
    account.deposit(50);
    account.withdraw(30);
    expect(account.balance).toBe(120);
  });

  it("does not advance version when a handler throws", () => {
    const account = ExplodingAccount.open("account-1");
    account.collectEvents();
    const before = account.currentVersion;
    expect(() => account.explode()).toThrow("boom");
    expect(account.currentVersion).toBe(before);
    expect(account.pendingEvents).toHaveLength(0);
  });

  it("rejects events from another aggregate", () => {
    const account = Account.open("account-1", 0);
    const event = new Deposited(
      {
        originatorId: "other",
        originatorVersion: 2,
        timestamp: new Date(),
      },
      { amount: 1 },
    );
    expect(() => account.apply(event)).toThrow(OriginatorIdError);
  });

  it("rejects out-of-sequence versions", () => {
    const account = Account.open("account-1", 0);
    const event = new Deposited(meta(3), { amount: 1 });
    expect(() => account.apply(event)).toThrow(OriginatorVersionError);
  });
});
