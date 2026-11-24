import { describe, expect, it } from "vitest";
import {
  Aggregate,
  AggregateTopicError,
  Application,
  aggregate,
  defineEvent,
  event,
  topicOfEvent,
  type AggregateConstructor,
  type DomainEvent,
} from "../src/index.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string; balance: number }>("p0.Opened");
const Deposited = defineEvent<{ amount: number }>("p0.Deposited");
const Withdrawn = defineEvent<{ amount: number }>("p0.Withdrawn");

@aggregate({ topic: "p0.Account", created: "open" })
class Account extends Aggregate {
  owner = "";
  balance = 0;

  @event(Opened)
  open(payload: { owner: string; balance: number }): void {
    this.owner = payload.owner;
    this.balance = payload.balance;
  }

  @event(Deposited)
  deposit(payload: { amount: number }): void {
    this.balance += payload.amount;
  }

  @event(Withdrawn)
  withdraw(payload: { amount: number }): void {
    if (payload.amount > this.balance) {
      throw new Error("Insufficient funds");
    }
    this.balance -= payload.amount;
  }
}

const Ticked = defineEvent<Record<string, never>>("p0.Ticked");

@aggregate({ topic: "p0.Timed", created: "open" })
class Timed extends Aggregate {
  at: string | undefined;

  @event(Ticked)
  open(): void {
    this.at = this.currentEvent?.meta.timestamp.toISOString();
  }
}

const ZeroOpened = defineEvent<Record<string, never>>("p0.ZeroOpened");

@aggregate({ topic: "p0.Zero", created: "open", initialVersion: 0 })
class ZeroVersion extends Aggregate {
  @event(ZeroOpened)
  open(): void {
    // no state
  }
}

const FixedOpened = defineEvent<Record<string, never>>("p0.FixedOpened");

@aggregate({
  topic: "p0.Fixed",
  created: "open",
  createId: () => "fixed-id",
})
class FixedId extends Aggregate {
  @event(FixedOpened)
  open(): void {
    // no state
  }
}

type BrandedId = string & { readonly __brand: "BrandedId" };

const BrandedOpened = defineEvent<Record<string, never>>("p0.BrandedOpened");

@aggregate({ topic: "p0.Branded", created: "open" })
class Branded extends Aggregate<BrandedId> {
  @event(BrandedOpened)
  open(): void {
    // no state
  }
}

const Registered = defineEvent<{ name: string }>("p0.Registered");

@aggregate({ topic: "p0.Dog", created: "register" })
class Dog extends Aggregate {
  name = "";

  @event(Registered)
  register(payload: { name: string }): void {
    this.name = payload.name;
  }
}

const NoCreatedOpened = defineEvent<Record<string, never>>("p0.NoCreatedOpened");

@aggregate({ topic: "p0.NoCreated" })
class NoCreated extends Aggregate {
  @event(NoCreatedOpened)
  open(): void {}
}

function createApp(
  persistence = new MemoryPersistence(),
  aggregates: AggregateConstructor<any, any>[] = [Account],
): Application {
  return new Application({ name: "P0", persistence, aggregates });
}

describe("Declarative aggregates", () => {
  it("creates, saves, reloads, and auto-resolves an aggregate by id", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);

    const account = Account.create({ owner: "Alice", balance: 100 });
    expect(account.currentVersion).toBe(1);
    expect(account.id).toBeTruthy();

    await app.save(account);
    account.deposit({ amount: 25 });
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
    expect(topicOfEvent(events[0]!)).toBe("p0.Opened");
    expect(events[0]?.data).toEqual({ owner: "Alice", balance: 10 });

    account.deposit({ amount: 5 });
    await app.save(account);
    const all: DomainEvent[] = [];
    for await (const event of app.events.get(account.id)) {
      all.push(event);
    }
    expect(all[1]?.meta.originatorTopic).toBeUndefined();
    expect(topicOfEvent(all[1]!)).toBe("p0.Deposited");
    expect(all[1]?.data).toEqual({ amount: 5 });
  });

  it("replays the command body as the projector", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence);
    const account = Account.create({ owner: "Alice", balance: 100 });
    account.withdraw({ amount: 40 });
    await app.save(account);

    const loaded = await app.repository.get(Account, account.id);
    expect(loaded.balance).toBe(60);

    const auto = await app.repository.get<Account>(account.id);
    expect(auto.balance).toBe(60);
  });

  it("does not advance or queue events when a projector throws", () => {
    const account = Account.create({ owner: "Alice", balance: 10 });
    account.collectEvents();

    expect(() => account.withdraw({ amount: 100 })).toThrow("Insufficient funds");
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
    const app = createApp(persistence, [ZeroVersion]);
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
    const app = createApp(persistence, [Branded]);
    const entity = Branded.create({}, { id: "branded-1" as BrandedId });
    await app.save(entity);

    const loaded = await app.repository.get(Branded, entity.id);
    expect(loaded.id).toBe("branded-1");
  });

  it("resolves an aggregate by id after save", async () => {
    const persistence = new MemoryPersistence();
    const app = createApp(persistence, [Dog]);
    const dog = Dog.create({ name: "Fido" }, { id: "dog-1" });
    await app.save(dog);

    const loaded = await app.repository.get(Dog, "dog-1");
    expect(loaded.name).toBe("Fido");

    const auto = await app.repository.get<Dog>("dog-1");
    expect(auto.name).toBe("Fido");
  });

  it("throws when a created method is missing", () => {
    expect(() => NoCreated.create({})).toThrow(/no created method/);
  });

  it("rejects loading a stream through the wrong aggregate type", async () => {
    const app = createApp(new MemoryPersistence(), [Account, Dog]);
    const account = Account.create({ owner: "Alice", balance: 1 });
    await app.save(account);

    await expect(app.repository.get(Dog, account.id)).rejects.toBeInstanceOf(AggregateTopicError);
  });
});
