import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { AggregateState } from "../src/domain/aggregate-state.js";
import { ConfigurationError, UpcastError } from "../src/domain/errors.js";
import { event } from "../src/domain/event-command.js";
import { SnapshotAggregate } from "../src/domain/snapshot-aggregate.js";
import { defineEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string }>("snapup.Opened");

class AccountState extends AggregateState {
  owner = "";
  balanceCents = 0;
}

@aggregate({ topic: "snapup.Account", created: "open" })
class Account extends SnapshotAggregate<AccountState> {
  static readonly stateClass = AccountState;
  static readonly snapshotEvery = 1;
  static readonly snapshotSchemaVersion = 2;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }

  static upcastSnapshot(data: unknown): unknown {
    const old = data as { owner: string; balance: number };
    return { owner: old.owner, balanceCents: old.balance };
  }
}

@aggregate({ topic: "snapup.NoUpcast", created: "open" })
class NoUpcast extends SnapshotAggregate<AccountState> {
  static readonly stateClass = AccountState;
  static readonly snapshotSchemaVersion = 2;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }
}

@aggregate({ topic: "snapup.OldCode", created: "open" })
class OldCode extends SnapshotAggregate<AccountState> {
  static readonly stateClass = AccountState;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.state.owner = payload.owner;
  }
}

async function seedSnapshot(
  app: Application,
  topic: string,
  schemaVersion: number,
  state: unknown,
): Promise<void> {
  const stored = await app.mapper.toStoredSnapshot({
    originatorId: "stream-1",
    originatorVersion: 5,
    topic,
    schemaVersion,
    state,
    timestamp: new Date("2026-01-01T00:00:00.000Z"),
  });
  await app.persistence.appendSnapshots([stored]);
}

describe("snapshot upcasting", () => {
  it("migrates an old snapshot payload before restoring it", async () => {
    const app = new Application({ persistence: new MemoryPersistence(), aggregates: [Account] });
    await seedSnapshot(app, "snapup.Account", 1, { owner: "Alice", balance: 4200 });

    const loaded = await app.repository.get(Account, "stream-1");
    expect(loaded.state).toBeInstanceOf(AccountState);
    expect(loaded.state.owner).toBe("Alice");
    expect(loaded.state.balanceCents).toBe(4200);
    expect(loaded.currentVersion).toBe(5);
  });

  it("writes the aggregate's snapshot schema version", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Account] });

    const account = Account.create({ owner: "Bob" });
    await app.save(account);

    const [snapshot] = await persistence.readSnapshots(account.id);
    const decoded = await app.mapper.fromStoredSnapshot(snapshot!);
    expect(decoded.schemaVersion).toBe(2);
    expect(decoded.state).toEqual({ owner: "Bob", balanceCents: 0 });
  });

  it("fails when an old snapshot has no upcaster", async () => {
    const app = new Application({
      persistence: new MemoryPersistence(),
      aggregates: [NoUpcast],
    });
    await seedSnapshot(app, "snapup.NoUpcast", 1, { owner: "Alice", balance: 10 });

    await expect(app.repository.get(NoUpcast, "stream-1")).rejects.toBeInstanceOf(UpcastError);
  });

  it("refuses a snapshot newer than the code understands", async () => {
    const app = new Application({ persistence: new MemoryPersistence(), aggregates: [OldCode] });
    await seedSnapshot(app, "snapup.OldCode", 2, { owner: "Alice", balanceCents: 10 });

    await expect(app.repository.get(OldCode, "stream-1")).rejects.toBeInstanceOf(
      ConfigurationError,
    );
  });
});
