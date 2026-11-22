import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { AggregateState } from "../src/domain/aggregate-state.js";
import { event } from "../src/domain/event-command.js";
import { on } from "../src/domain/handlers.js";
import { SnapshotAggregate } from "../src/domain/snapshot-aggregate.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string }>("getter.Opened");

class GetterState extends AggregateState {
  owner = "";
}

/**
 * Getters are a normal way to read state, so decoration must not invoke them: at decoration
 * time no instance exists, so `this.state` is undefined and the getter would throw.
 */
@aggregate({ topic: "getter.Account", created: "open", state: GetterState })
class Account extends SnapshotAggregate<GetterState> {
  static readonly snapshotEvery = 5;

  get owner(): string {
    return this.state.owner;
  }

  /** A getter that would explode if it ran during metadata scanning. */
  get upperOwner(): string {
    return this.state.owner.toUpperCase();
  }

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.state.owner = event.data.owner;
  }
}

describe("prototype scanning never invokes getters", () => {
  it("decorates and creates an aggregate that declares getters", () => {
    expect(() => Account.create({ owner: "Alice" })).not.toThrow();

    const account = Account.create({ owner: "Alice" });
    expect(account.owner).toBe("Alice");
    expect(account.upperOwner).toBe("ALICE");
  });

  it("builds the application without triggering getters", () => {
    expect(
      () => new Application({ persistence: new MemoryPersistence(), aggregates: [Account] }),
    ).not.toThrow();
  });

  it("keeps getters out of a snapshot", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Account] });

    const account = Account.create({ owner: "Bob" });
    await app.save(account);

    // Only declared state fields are snapshotted — never derived getters.
    expect(account.toSnapshot()).toEqual({ owner: "Bob" });
    const loaded = await app.repository.get(Account, account.id);
    expect(loaded.owner).toBe("Bob");
  });
});
