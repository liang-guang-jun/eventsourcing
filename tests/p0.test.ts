import { describe, expect, it } from "vitest";
import {
  Aggregate,
  AggregateCreated,
  Application,
  TopicRegistry,
  aggregate,
  defineCreatedEvent,
  defineEvent,
  event,
  topicOfEvent,
  type DomainEvent,
} from "../src/index.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Registered = defineEvent<{ name: string }>("p0.Registered");

@aggregate({ topic: "p0.Account", created: "open" })
class Account extends Aggregate {
  owner = "";
  balance = 0;

  @event("Opened")
  open(payload: { owner: string; balance: number }): void {
    this.owner = payload.owner;
    this.balance = payload.balance;
  }

  @event({ name: "Deposited", fields: ["amount"] })
  deposit(amount: number): void {
    this.balance += amount;
  }

  @event({ name: "Withdrawn", fields: ["amount"] })
  withdraw(amount: number): void {
    if (amount > this.balance) {
      throw new Error("Insufficient funds");
    }
    this.balance -= amount;
  }
}

@aggregate({ topic: "p0.Timed", created: "open" })
class Timed extends Aggregate {
  at: string | undefined;

  @event("Opened")
  open(_: Record<string, never>): void {
    this.at = this.currentEvent?.meta.timestamp.toISOString();
  }
}

@aggregate({ topic: "p0.Zero", created: "open", initialVersion: 0 })
class ZeroVersion extends Aggregate {
  @event("Opened")
  open(_: Record<string, never>): void {
    // no state
  }
}

@aggregate({
  topic: "p0.Fixed",
  created: "open",
  createId: () => "fixed-id",
})
class FixedId extends Aggregate {
  @event("Opened")
  open(_: Record<string, never>): void {
    // no state
  }
}

type BrandedId = string & { readonly __brand: "BrandedId" };

@aggregate({ topic: "p0.Branded", created: "open" })
class Branded extends Aggregate<BrandedId> {
  @event("Opened")
  open(_: Record<string, never>): void {
    // no state
  }
}

class Manual extends Aggregate {
  static readonly topic = "p0.Manual";

  value = 0;

  @event({ created: true })
  open(payload: { value: number }): void {
    this.value = payload.value;
  }
}

@aggregate({ topic: "p0.Dog", created: "register" })
class Dog extends Aggregate {
  name = "";

  @event(Registered)
  register(payload: { name: string }): void {
    this.name = payload.name;
  }
}

function createApp(
  persistence = new MemoryPersistence(),
  topics = new TopicRegistry(),
): Application {
  return new Application({ name: "P0", persistence, topics });
}

describe("P0 declarative syntax", () => {
  it("creates, saves, reloads, and auto-resolves an aggregate by id", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);

    const account = Account.create({ owner: "Alice", balance: 100 });
    expect(account.currentVersion).toBe(1);
    expect(account.id).toBeTruthy();

    await app.save(account);
    account.deposit(25);
    await app.save(account);

    const loaded = await app.repository.get(Account, account.id);
    expect(loaded.balance).toBe(125);

    const auto = await app.repository.get<Account>(account.id);
    expect(auto).toBeInstanceOf(Account);
    expect(auto.balance).toBe(125);
    expect(auto.owner).toBe("Alice");
  });

  it("stores the aggregate topic on the created event", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.create({ owner: "Alice", balance: 10 });
    await app.save(account);

    const events: DomainEvent[] = [];
    for await (const event of app.events.get(account.id)) {
      events.push(event);
    }

    expect(events[0]?.meta.originatorTopic).toBe("p0.Account");
    expect(events[0]).toBeInstanceOf(AggregateCreated);
    expect(topicOfEvent(events[0]!)).toBe("p0.Account.Opened");
    expect(events[0]?.data).toEqual({ owner: "Alice", balance: 10 });

    account.deposit(5);
    await app.save(account);
    const all: DomainEvent[] = [];
    for await (const event of app.events.get(account.id)) {
      all.push(event);
    }
    expect(all[1]?.meta.originatorTopic).toBeUndefined();
    expect(topicOfEvent(all[1]!)).toBe("p0.Account.Deposited");
    expect(all[1]?.data).toEqual({ amount: 5 });
  });

  it("replays the command body as the projector", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.create({ owner: "Alice", balance: 100 });
    account.withdraw(40);
    await app.save(account);

    const loaded = await app.repository.get(Account, account.id);
    expect(loaded.balance).toBe(60);

    const auto = await app.repository.get<Account>(account.id);
    expect(auto.balance).toBe(60);
  });

  it("does not advance or queue events when a projector throws", () => {
    const account = Account.create({ owner: "Alice", balance: 10 });
    account.collectEvents();

    expect(() => account.withdraw(100)).toThrow("Insufficient funds");
    expect(account.currentVersion).toBe(1);
    expect(account.pendingEvents).toHaveLength(0);
  });

  it("exposes the current event to projectors", () => {
    const timed = Timed.create({});
    expect(typeof timed.at).toBe("string");
    expect(timed.at).toBeTruthy();
  });

  it("supports initialVersion 0", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const entity = ZeroVersion.create({}, { id: "zero-1" });

    expect(entity.currentVersion).toBe(0);
    await app.save(entity);

    const loaded = await app.repository.get(ZeroVersion, "zero-1");
    expect(loaded.currentVersion).toBe(0);
  });

  it("uses createId when no id is provided", () => {
    const entity = FixedId.create({});
    expect(entity.id).toBe("fixed-id");
  });

  it("supports branded string ids", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const entity = Branded.create({}, { id: "branded-1" as BrandedId });
    await app.save(entity);

    const loaded = await app.repository.get(Branded, entity.id);
    expect(loaded.id).toBe("branded-1");
  });

  it("supports explicit event classes", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence, new TopicRegistry([Registered]));
    const dog = Dog.create({ name: "Fido" }, { id: "dog-1" });
    await app.save(dog);

    const loaded = await app.repository.get(Dog, "dog-1");
    expect(loaded.name).toBe("Fido");

    const auto = await app.repository.get<Dog>("dog-1");
    expect(auto.name).toBe("Fido");
  });

  it("supports undecorated classes with aggregates and created:true", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({
      name: "P0",
      persistence,
      topics: new TopicRegistry(),
      aggregates: [Manual],
    });
    const manual = Manual.create({ value: 42 }, { id: "manual-1" });
    await app.save(manual);

    const loaded = await app.repository.get<Manual>("manual-1");
    expect(loaded.value).toBe(42);
  });

  it("supports bare @event with inferred names", async () => {
    @aggregate({ topic: "p0.Bare", created: "start" })
    class Bare extends Aggregate {
      value = 0;

      @event({ created: true })
      start(payload: { value: number }): void {
        this.value = payload.value;
      }

      @event
      increment(payload: { by: number }): void {
        this.value += payload.by;
      }
    }

    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const bare = Bare.create({ value: 1 }, { id: "bare-1" });
    bare.increment({ by: 2 });
    await app.save(bare);

    expect(bare.value).toBe(3);

    const loaded = await app.repository.get<Bare>("bare-1");
    expect(loaded.value).toBe(3);

    const events: DomainEvent[] = [];
    for await (const event of app.events.get("bare-1")) {
      events.push(event);
    }
    expect(events.map(topicOfEvent)).toEqual(["p0.Bare.Start", "p0.Bare.Increment"]);
  });

  it("supports explicit created event classes", async () => {
    const ExplicitCreated = defineCreatedEvent<{ value: number }>("p0.ExplicitCreated");

    @aggregate({ topic: "p0.Explicit", created: "open" })
    class Explicit extends Aggregate {
      value = 0;

      @event(ExplicitCreated)
      open(payload: { value: number }): void {
        this.value = payload.value;
      }
    }

    const persistence = new MemoryPersistence();
    const app = createApp(persistence, new TopicRegistry([ExplicitCreated]));
    const entity = Explicit.create({ value: 7 }, { id: "explicit-1" });
    await app.save(entity);

    const events: DomainEvent[] = [];
    for await (const event of app.events.get("explicit-1")) {
      events.push(event);
    }
    expect(events[0]).toBeInstanceOf(AggregateCreated);
    expect(events[0]?.meta.originatorTopic).toBe("p0.Explicit");
    expect((await app.repository.get<Explicit>("explicit-1")).value).toBe(7);
  });

  it("throws when a created method is missing", () => {
    @aggregate({ topic: "p0.NoCreated" })
    class NoCreated extends Aggregate {
      @event("Opened")
      open(_: Record<string, never>): void {}
    }

    expect(() => NoCreated.create({})).toThrow(/no created method/);
  });
});
