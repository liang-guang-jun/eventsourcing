import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { AggregateState } from "../src/domain/aggregate-state.js";
import { ConfigurationError } from "../src/domain/errors.js";
import { event } from "../src/domain/event-command.js";
import { on } from "../src/domain/handlers.js";
import { SnapshotAggregate } from "../src/domain/snapshot-aggregate.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string }>("snap.AccountOpened");
const Deposited = defineEvent<{ amount: number }>("snap.MoneyDeposited");

class AccountState extends AggregateState {
  owner = "";
  balance = 0;
}

@aggregate({ topic: "snap.Account", created: "open", state: AccountState })
class Account extends SnapshotAggregate<AccountState> {
  static readonly snapshotEvery = 2;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }

  @event(Deposited)
  deposit(payload: { amount: number }): void {
    this.state.balance += payload.amount;
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.state.owner = event.data.owner;
  }

  @on(Deposited)
  private whenDeposited(event: DomainEvent<{ amount: number }>): void {
    this.state.balance += event.data.amount;
  }
}

/** An aggregate that forgot the state anchor, to prove the error is actionable. */
@aggregate({ topic: "snap.Forgetful", created: "open" })
class Forgetful extends SnapshotAggregate<AccountState> {
  static readonly snapshotEvery = 2;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.state.owner = event.data.owner;
  }
}

describe("SnapshotAggregate", () => {
  it("takes snapshots and restores a concrete subclass instance", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Account] });

    const account = Account.create({ owner: "Alice" });
    await app.save(account);
    account.deposit({ amount: 10 });
    await app.save(account);
    account.deposit({ amount: 5 });
    await app.save(account);

    const snapshots = await persistence.readSnapshots(account.id);
    expect(snapshots.map((snapshot) => snapshot.originatorVersion)).toEqual([2]);

    const loaded = await app.repository.get(Account, account.id);
    // A concrete type, so state members stay available after a snapshot restore.
    expect(loaded).toBeInstanceOf(Account);
    expect(loaded.state).toBeInstanceOf(AccountState);
    expect(loaded.state.owner).toBe("Alice");
    expect(loaded.state.balance).toBe(15);
    expect(loaded.currentVersion).toBe(3);

    // Command methods remain callable on a restored instance.
    loaded.deposit({ amount: 1 });
    expect(loaded.state.balance).toBe(16);
  });

  it("replays only the events newer than the snapshot", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Account] });

    const account = Account.create({ owner: "Bob" });
    await app.save(account);
    account.deposit({ amount: 3 });
    await app.save(account);

    const asOfOne = await app.repository.get(Account, account.id, { version: 1 });
    expect(asOfOne.state.balance).toBe(0);
    expect(asOfOne.currentVersion).toBe(1);
  });

  it("hydrates version and timestamps from the snapshot", () => {
    const createdAt = new Date("2024-01-01T00:00:00.000Z");
    const restored = Account.fromSnapshot(
      "account-x",
      7,
      { owner: "Carol", balance: 42 },
      createdAt,
    );

    expect(restored.state.balance).toBe(42);
    expect(restored.currentVersion).toBe(7);
    expect(restored.createdAt?.toISOString()).toBe(createdAt.toISOString());
  });

  it("rejects a snapshot that is not an object", () => {
    expect(() => Account.fromSnapshot("bad", 1, "nope", new Date())).toThrow(ConfigurationError);
  });

  it("explains the missing state anchor", () => {
    expect(() => Forgetful.create({ owner: "Dave" })).toThrow(/state: AccountState/);
  });
});
