import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { Projection } from "../src/projection/projection.js";
import { ProjectionRunner, type ProjectionStart } from "../src/projection/runner.js";
import { waitFor } from "./helpers.js";

const OrderPlaced = defineEvent<{ orderId: string; amount: number }>("projection.OrderPlaced");
const OrderCancelled = defineEvent<{ orderId: string }>("projection.OrderCancelled");

function topics(): TopicRegistry {
  return new TopicRegistry([OrderPlaced, OrderCancelled]);
}

class Orders extends Application {
  place(orderId: string, amount: number): Promise<unknown> {
    return this.saveEvents([
      new OrderPlaced(
        {
          originatorId: orderId,
          originatorVersion: 1,
          timestamp: new Date(),
        },
        { orderId, amount },
      ),
    ]);
  }

  cancel(orderId: string): Promise<unknown> {
    return this.saveEvents([
      new OrderCancelled(
        {
          originatorId: orderId,
          originatorVersion: 2,
          timestamp: new Date(),
        },
        { orderId },
      ),
    ]);
  }
}

class OrderProjection extends Projection {
  readonly seen: string[] = [];

  constructor(options: { name?: string; topics?: readonly string[] } = {}) {
    super(options);
  }

  @on(OrderPlaced)
  whenPlaced(event: DomainEvent<{ orderId: string; amount: number }>): void {
    this.seen.push(event.data.orderId);
  }
}

class FlakyProjection extends Projection {
  readonly seen: string[] = [];

  @on(OrderPlaced)
  whenPlaced(event: DomainEvent<{ orderId: string; amount: number }>): void {
    if (event.data.orderId === "poison") {
      throw new Error("poison event");
    }
    this.seen.push(event.data.orderId);
  }
}

class RetryOnceProjection extends Projection {
  attempts = 0;
  readonly seen: string[] = [];

  @on(OrderPlaced)
  whenPlaced(event: DomainEvent<{ orderId: string; amount: number }>): void {
    this.attempts += 1;
    if (this.attempts === 1) {
      throw new Error("transient");
    }
    this.seen.push(event.data.orderId);
  }
}

function createOrders(persistence = new MemoryPersistence()): Orders {
  return new Orders({ name: "Orders", persistence, topics: topics() });
}

describe("ProjectionRunner", () => {
  it("catches up from the beginning and records tracking", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);
    await orders.place("order-2", 20);

    const persistence = new MemoryPersistence();
    const projection = new OrderProjection();
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      startFrom: "beginning",
      pollIntervalMs: 10,
    });
    await runner.start();

    try {
      await waitFor(() => projection.seen.length === 2);
      expect(projection.seen).toEqual(["order-1", "order-2"]);
      expect(await persistence.maxTrackingId("OrderProjection")).toBe(2);
    } finally {
      await runner.stop();
    }
  });

  it("resumes from tracking after a restart without duplicates", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);

    const persistence = new MemoryPersistence();
    const firstProjection = new OrderProjection();
    const firstRunner = new ProjectionRunner(firstProjection, {
      source: orders,
      persistence,
      pollIntervalMs: 10,
    });
    await firstRunner.start();
    await waitFor(() => firstProjection.seen.length === 1);
    await firstRunner.stop();

    await orders.place("order-2", 20);

    const secondProjection = new OrderProjection();
    const secondRunner = new ProjectionRunner(secondProjection, {
      source: orders,
      persistence,
      pollIntervalMs: 10,
    });
    await secondRunner.start();

    try {
      await waitFor(() => secondProjection.seen.length === 1);
      expect(secondProjection.seen).toEqual(["order-2"]);
      expect(await persistence.maxTrackingId("OrderProjection")).toBe(2);
    } finally {
      await secondRunner.stop();
    }
  });

  it("can start from the current position", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);
    await orders.place("order-2", 20);

    const persistence = new MemoryPersistence();
    const projection = new OrderProjection();
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      startFrom: "now" as ProjectionStart,
      pollIntervalMs: 10,
    });
    await runner.start();

    try {
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(projection.seen).toEqual([]);

      await orders.place("order-3", 30);
      await waitFor(() => projection.seen.length === 1);
      expect(projection.seen).toEqual(["order-3"]);
    } finally {
      await runner.stop();
    }
  });

  it("skips a permanently bad notification and continues", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);
    await orders.place("poison", 0);
    await orders.place("order-2", 20);

    const persistence = new MemoryPersistence();
    const projection = new FlakyProjection();
    const skipped: number[] = [];
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 5,
      onPoison: (_error, failure) => {
        skipped.push(failure.notificationId);
        return "skip";
      },
    });
    await runner.start();

    try {
      await runner.waitFor(3, 2_000);
      expect(projection.seen).toEqual(["order-1", "order-2"]);
      expect(skipped).toEqual([2]);
      expect(await persistence.maxTrackingId("FlakyProjection")).toBe(3);
    } finally {
      await runner.stop();
    }
  });

  it("retries a transient failure and then advances", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);

    const persistence = new MemoryPersistence();
    const projection = new RetryOnceProjection();
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 5,
      onPoison: () => "retry",
    });
    await runner.start();

    try {
      await runner.waitFor(1, 2_000);
      expect(projection.seen).toEqual(["order-1"]);
      expect(projection.attempts).toBe(2);
    } finally {
      await runner.stop();
    }
  });

  it("filters by topics", async () => {
    const orders = createOrders();
    await orders.place("order-1", 10);
    await orders.cancel("order-1");

    const persistence = new MemoryPersistence();
    const projection = new OrderProjection({
      topics: [OrderPlaced.topic],
    });
    const runner = new ProjectionRunner(projection, {
      source: orders,
      persistence,
      pollIntervalMs: 10,
    });
    await runner.start();

    try {
      await waitFor(() => projection.seen.length === 1);
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(projection.seen).toEqual(["order-1"]);
    } finally {
      await runner.stop();
    }
  });
});
