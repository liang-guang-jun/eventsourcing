import { describe, expect, it, vi } from "vitest";
import { Application } from "../src/application/application.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { Projection } from "../src/projection/projection.js";
import { ProjectionRunner } from "../src/projection/runner.js";

const Placed = defineEvent<{ id: string }>("perf.Placed");

class Orders extends Application {
  place(id: string, version: number): Promise<unknown> {
    return this.saveEvents([
      new Placed({ originatorId: id, originatorVersion: version, timestamp: new Date() }, { id }),
    ]);
  }
}

class Seen extends Projection {
  readonly ids: string[] = [];

  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>): void {
    this.ids.push(event.data.id);
  }
}

class PoisonAt extends Projection {
  readonly ids: string[] = [];

  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>): void {
    if (event.data.id === "poison") {
      throw new Error("poison");
    }
    this.ids.push(event.data.id);
  }
}

function createOrders(): Orders {
  return new Orders({
    name: "Orders",
    persistence: new MemoryPersistence(),
    topics: new TopicRegistry([Placed]),
  });
}

describe("ProjectionRunner push and batching", () => {
  it("wakes immediately instead of waiting for the poll interval", async () => {
    const orders = createOrders();
    const persistence = new MemoryPersistence();
    const projection = new Seen();
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 60_000,
    });
    await runner.start();

    try {
      await orders.place("one", 1);
      await runner.waitFor(1, 1_000);
      expect(projection.ids).toEqual(["one"]);
    } finally {
      await runner.stop();
    }
  });

  it("processes a batch in one transaction", async () => {
    const orders = createOrders();
    const persistence = new MemoryPersistence();
    const transaction = vi.spyOn(persistence, "transaction");
    const projection = new Seen();
    for (const [index, id] of ["one", "two", "three", "four", "five"].entries()) {
      await orders.place(id, index + 1);
    }

    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 5,
      batchTransactionSize: 3,
    });
    await runner.start();

    try {
      await runner.waitFor(5, 2_000);
      expect(projection.ids).toEqual(["one", "two", "three", "four", "five"]);
      expect(transaction).toHaveBeenCalledTimes(2);
      expect(await persistence.maxTrackingId("Seen")).toBe(5);
    } finally {
      await runner.stop();
    }
  });

  it("falls back to per-event processing when a batch contains a poison event", async () => {
    const orders = createOrders();
    const persistence = new MemoryPersistence();
    const projection = new PoisonAt();
    const skipped: number[] = [];
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 5,
      batchTransactionSize: 3,
      onPoison: (_error, failure) => {
        skipped.push(failure.notificationId);
        return "skip";
      },
    });
    await runner.start();

    try {
      await orders.place("one", 1);
      await orders.place("poison", 2);
      await orders.place("two", 3);
      await runner.waitFor(3, 2_000);
      expect(projection.ids).toEqual(["one", "two"]);
      expect(skipped).toEqual([2]);
      expect(await persistence.maxTrackingId("PoisonAt")).toBe(3);
    } finally {
      await runner.stop();
    }
  });
});
