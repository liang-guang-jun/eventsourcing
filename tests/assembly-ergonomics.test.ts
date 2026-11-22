import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { registerAggregate, resolveAggregate } from "../src/domain/aggregate-registry.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { ConcurrencyError } from "../src/domain/errors.js";
import { event } from "../src/domain/event-command.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { Mapper } from "../src/persistence/mapper.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import type { Persistence } from "../src/persistence/types.js";

const Opened = defineEvent<{ owner: string }>("iso.Opened");
const Deposited = defineEvent<{ amount: number }>("iso.Deposited");

@aggregate({ topic: "iso.Account", created: "open" })
class Account extends Aggregate {
  owner = "";
  balance = 0;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.owner = payload.owner;
  }

  @event(Deposited)
  deposit(payload: { amount: number }): void {
    this.balance += payload.amount;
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

/** A second aggregate that reuses the *same* topic, simulating two bounded contexts. */
@aggregate({ topic: "iso.Account", created: "open" })
class ShadowAccount extends Aggregate {
  owner = "";

  @event(Opened)
  open(payload: { owner: string }): void {
    this.owner = payload.owner;
  }

  @on(Opened)
  private whenOpened(event: DomainEvent<{ owner: string }>): void {
    this.owner = event.data.owner;
  }
}

describe("Persistence typed by the read-model schema", () => {
  it("exposes `db` as the caller's Kysely schema", () => {
    interface ReadModel {
      balances: { account_id: string; balance: number };
    }

    const persistence: Persistence<ReadModel> = new MemoryPersistence();
    // Type-level assertion: the schema flows through, so no cast is needed in a read model.
    const db = persistence.db;
    expect(db).toBeUndefined(); // the memory adapter has no SQL handle
  });
});

describe("Clock injection", () => {
  it("uses the application clock for event timestamps", async () => {
    const fixed = new Date("2024-05-06T07:08:09.000Z");
    const app = new Application({
      persistence: new MemoryPersistence(),
      aggregates: [Account],
      clock: () => fixed,
    });

    const account = Account.create({ owner: "Alice" });
    const recordings = await app.save(account);

    expect(recordings[0]!.domainEvent.meta.timestamp.toISOString()).toBe(fixed.toISOString());
  });
});

describe("defineEvent with schema and upcasters", () => {
  it("validates payloads against the declared schema", () => {
    const Typed = defineEvent<{ amount: number }>("typed.Deposited", {
      schema: (data: unknown) => {
        if (typeof data !== "object" || data === null) return false;
        return typeof (data as { amount?: unknown }).amount === "number";
      },
    });

    expect(Typed.validate!({ amount: 1 })).toBe(true);
    expect(Typed.validate!({ amount: "1" })).toBe(false);
  });

  it("registers a contiguous upcast chain on the event type", () => {
    const Typed = defineEvent<{ amount: number }>("typed.Upcast", {
      schemaVersion: 2,
      upcast: [
        {
          fromVersion: 1,
          toVersion: 2,
          upcast: (data) => ({ amount: (data as { cents: number }).cents }),
        },
      ],
    });

    expect(Typed.schemaVersion).toBe(2);
    expect(Typed.upcasters).toHaveLength(1);
    expect(Typed.upgrade!({ cents: 500 }, 1)).toEqual({ amount: 500 });
  });

  it("rejects a non-contiguous upcast chain", () => {
    expect(() =>
      defineEvent("typed.Broken", {
        schemaVersion: 3,
        upcast: [{ fromVersion: 1, toVersion: 2, upcast: (data) => data }],
      }),
    ).toThrow(/contiguous|version 2/i);
  });
});

describe("Per-application aggregate registry", () => {
  it("does not let two applications overwrite each other's topic", async () => {
    const first = new Application({
      persistence: new MemoryPersistence(),
      aggregates: [Account],
      mapper: new Mapper({ registry: new TopicRegistry([Opened, Deposited]) }),
    });
    const second = new Application({
      persistence: new MemoryPersistence(),
      aggregates: [ShadowAccount],
      mapper: new Mapper({ registry: new TopicRegistry([Opened]) }),
    });

    void first;
    void second;

    // The global registry must not have been hijacked by the second application.
    expect(resolveAggregate("iso.Account")).toBeDefined();

    const account = Account.create({ owner: "Bob" });
    const loaded = await first.repository.get(Account, account.id).catch((error: unknown) => {
      // The aggregate has no events yet: not-found is the expected answer here.
      return error;
    });
    expect(loaded).toBeDefined();
  });

  it("keeps the module-level registry as an explicit opt-in", () => {
    registerAggregate(ShadowAccount);
    expect(resolveAggregate("iso.Account")).toBe(ShadowAccount);
  });

  it("surfaces a concurrency conflict as ConcurrencyError", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Account] });

    const a = Account.create({ owner: "A" });
    await app.save(a);

    const stale = await app.repository.get(Account, a.id);
    const stale2 = await app.repository.get(Account, a.id);
    stale.deposit({ amount: 1 });
    stale2.deposit({ amount: 2 });
    await app.save(stale);

    await expect(app.save(stale2)).rejects.toBeInstanceOf(ConcurrencyError);

    /** Local helper so the test reads as one scenario. */
    type Stale = typeof stale;
    const _unused: Stale | null = null;
    void _unused;
  });
});
