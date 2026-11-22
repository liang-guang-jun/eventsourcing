import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { AggregateState } from "../src/domain/aggregate-state.js";
import { DomainInvariantError } from "../src/domain/errors.js";
import { event } from "../src/domain/event-command.js";
import { on } from "../src/domain/handlers.js";
import { SnapshotAggregate } from "../src/domain/snapshot-aggregate.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string; balanceCents: number }>("state.AccountOpened");
const Deposited = defineEvent<{ amountCents: number }>("state.MoneyDeposited");
const Withdrawn = defineEvent<{ amountCents: number }>("state.MoneyWithdrawn");

class InsufficientFunds extends DomainInvariantError {
  override readonly code = "INSUFFICIENT_FUNDS";
}

/** Data only: no methods, no rules, no snapshot hooks. */
class AccountState extends AggregateState {
  owner = "";
  balanceCents = 0;
}

/**
 * Behaviour and rules live on the aggregate; the state is just its data.
 *
 * The aggregate still gets snapshotting for free, and `assertValid()` runs after every
 * applied event — including replay.
 */
@aggregate({ topic: "state.Account", created: "open", state: AccountState })
class Account extends SnapshotAggregate<AccountState> {
  static readonly snapshotEvery = 2;

  get owner(): string {
    return this.state.owner;
  }

  get balanceCents(): number {
    return this.state.balanceCents;
  }

  @event(Opened)
  open(payload: { owner: string; balanceCents: number }): void {
    const trimmed = payload.owner.trim();
    if (!trimmed) throw new DomainInvariantError("Owner is required");
    if (!Number.isSafeInteger(payload.balanceCents) || payload.balanceCents < 0) {
      throw new DomainInvariantError("Initial balance must be a non-negative integer of cents");
    }
    this.state.owner = trimmed;
    this.state.balanceCents = payload.balanceCents;
  }

  @event(Deposited)
  deposit(payload: { amountCents: number }): void {
    assertPositiveCents(payload.amountCents);
    this.state.balanceCents += payload.amountCents;
  }

  @event(Withdrawn)
  withdraw(payload: { amountCents: number }): void {
    assertPositiveCents(payload.amountCents);
    if (payload.amountCents > this.state.balanceCents) {
      throw new InsufficientFunds(
        `Insufficient funds: balance ${this.state.balanceCents}, requested ${payload.amountCents}`,
      );
    }
    this.state.balanceCents -= payload.amountCents;
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string; balanceCents: number }>): void {
    this.state.owner = event.data.owner.trim();
    this.state.balanceCents = event.data.balanceCents;
  }

  @on(Deposited)
  private whenDeposited(event: DomainEvent<{ amountCents: number }>): void {
    this.state.balanceCents += event.data.amountCents;
  }

  @on(Withdrawn)
  private whenWithdrawn(event: DomainEvent<{ amountCents: number }>): void {
    this.state.balanceCents -= event.data.amountCents;
  }

  /** Cross-event rule, declared on the aggregate (it owns the invariants). */
  protected override assertValid(): void {
    if (this.state.balanceCents < 0) {
      throw new DomainInvariantError(`Balance cannot be negative (${this.state.balanceCents})`);
    }
  }
}

function assertPositiveCents(amountCents: number): void {
  if (!Number.isSafeInteger(amountCents) || amountCents <= 0) {
    throw new DomainInvariantError("Amount must be a positive integer number of cents");
  }
}

function freshApp(): Application {
  return new Application({ persistence: new MemoryPersistence(), aggregates: [Account] });
}

describe("AggregateState holds data only", () => {
  it("is a plain data instance with no behaviour", () => {
    const state = new AccountState();

    expect(state).toBeInstanceOf(AggregateState);
    expect(Object.keys(state)).toEqual(["owner", "balanceCents"]);
    expect(typeof (state as unknown as { deposit?: unknown }).deposit).toBe("undefined");
    expect(typeof (state as unknown as { assertValid?: unknown }).assertValid).toBe("undefined");
  });

  it("keeps the aggregate's behaviour on the aggregate", () => {
    // Business methods belong to the aggregate, not the state class.
    expect(typeof Account.prototype.deposit).toBe("function");
    expect(typeof Account.prototype.withdraw).toBe("function");
    expect(typeof (AccountState.prototype as unknown as { deposit?: unknown }).deposit).toBe(
      "undefined",
    );
  });

  it("still exposes state data through the aggregate", () => {
    const account = Account.create({ owner: "Alice", balanceCents: 100 });

    expect(account.state).toBeInstanceOf(AccountState);
    expect(account.state.owner).toBe("Alice");
    expect(account.state.balanceCents).toBe(100);
  });

  it("snapshots plain data", () => {
    const account = Account.create({ owner: "Alice", balanceCents: 100 });

    expect(account.toSnapshot()).toEqual({ owner: "Alice", balanceCents: 100 });
  });

  it("restores a snapshot into a real state instance", () => {
    const restored = Account.fromSnapshot(
      "account-x",
      7,
      { owner: "Carol", balanceCents: 4200 },
      new Date("2024-01-01T00:00:00.000Z"),
    );

    expect(restored.state).toBeInstanceOf(AccountState);
    expect(restored.state.balanceCents).toBe(4200);
    expect(restored.currentVersion).toBe(7);
  });
});

describe("invariants declared on the aggregate", () => {
  it("rejects a command that violates a rule", () => {
    const account = Account.create({ owner: "Alice", balanceCents: 100 });

    expect(() => account.withdraw({ amountCents: 500 })).toThrow(InsufficientFunds);
    expect(account.state.balanceCents).toBe(100);
  });

  it("re-validates after every applied event", () => {
    const account = Account.create({ owner: "Alice", balanceCents: 100 });
    const event = new Withdrawn(
      { originatorId: account.id, originatorVersion: 2, timestamp: new Date() },
      { amountCents: 500 },
    );

    // The projector has no guard of its own, so this proves `assertValid()` caught it.
    expect(() => account.apply(event)).toThrow(DomainInvariantError);
    expect(account.currentVersion).toBe(1);
  });

  it("rejects a snapshot that violates the aggregate's invariant", () => {
    expect(() =>
      Account.fromSnapshot("broken", 3, { owner: "Bob", balanceCents: -1 }, new Date()),
    ).toThrow(/negative/i);
  });

  it("persists, replays and survives a snapshot boundary", async () => {
    const app = freshApp();
    const account = Account.create({ owner: "Alice", balanceCents: 1000 });
    await app.save(account);

    account.deposit({ amountCents: 500 });
    await app.save(account);
    expect(await app.persistence.readSnapshots(account.id)).toHaveLength(1);

    account.withdraw({ amountCents: 200 });
    await app.save(account);

    const loaded = await app.repository.get(Account, account.id);
    expect(loaded.state.balanceCents).toBe(1300);
    expect(loaded.currentVersion).toBe(3);
  });
});
