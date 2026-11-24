import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { event } from "../src/domain/event-command.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<{ owner: string }>("shop-opened.Opened");
const ItemAdded = defineEvent<{ sku: string }>("shop-opened.ItemAdded");

@aggregate({ topic: "shop-opened.Basket", created: "open" })
class Basket extends Aggregate {
  owner = "";
  items: string[] = [];

  @event(Opened)
  open(payload: { owner: string }): void {
    this.owner = payload.owner;
  }

  @event(ItemAdded)
  add(payload: { sku: string }): void {
    this.items.push(payload.sku);
  }
}

describe("Application derives its topic registry from aggregates", () => {
  it("accepts only `aggregates` and can save and reload", async () => {
    const persistence = new MemoryPersistence();
    // No `topics`: the events are declared on the aggregate itself.
    const app = new Application({ persistence, aggregates: [Basket] });

    const basket = Basket.create({ owner: "Alice" });
    basket.add({ sku: "SKU-1" });
    await app.save(basket);

    const loaded = await app.repository.get(Basket, basket.id);
    expect(loaded.owner).toBe("Alice");
    expect(loaded.items).toEqual(["SKU-1"]);
    expect(loaded.currentVersion).toBe(2);
  });

  it("merges an explicit TopicRegistry with the aggregates' own events", async () => {
    const persistence = new MemoryPersistence();
    const extra = defineEvent<{ note: string }>("extra.Note");
    const app = new Application({
      persistence,
      aggregates: [Basket],
      topics: new TopicRegistry([extra]),
    });

    // Both the derived topic and the explicitly registered one resolve.
    expect(app.mapper).toBeDefined();
    expect(app.notificationLog).toBeDefined();
    const basket = Basket.create({ owner: "Carol" });
    await app.save(basket);
    expect((await app.repository.get(Basket, basket.id)).owner).toBe("Carol");
  });

  it("still rejects a configuration with neither aggregates nor topics nor mapper", () => {
    expect(() => new Application({ persistence: new MemoryPersistence() })).toThrow(TypeError);
    expect(() => new Application({ persistence: new MemoryPersistence() })).toThrow(
      /aggregates|topics|mapper/,
    );
  });
});
