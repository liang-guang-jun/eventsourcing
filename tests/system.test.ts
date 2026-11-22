import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import type { Recording } from "../src/persistence/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { ProcessApplication } from "../src/system/process-application.js";
import { SingleThreadedRunner } from "../src/system/runner.js";
import { System } from "../src/system/system.js";
import type { ApplicationConstructor } from "../src/system/system.js";
import { waitFor } from "./helpers.js";

const OrderPlaced = defineEvent<{ orderId: string; amount: number }>("orders.OrderPlaced");
const FulfillmentStarted = defineEvent<{ orderId: string }>("fulfillment.Started");
const ShipmentScheduled = defineEvent<{ orderId: string }>("shipping.Scheduled");

function topics(): TopicRegistry {
  return new TopicRegistry([OrderPlaced, FulfillmentStarted, ShipmentScheduled]);
}

class Orders extends Application {
  place(orderId: string, amount: number): Promise<Recording[]> {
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
}

class Fulfillment extends ProcessApplication {
  @on(OrderPlaced)
  whenPlaced(
    event: DomainEvent<{ orderId: string; amount: number }>,
    context: ProcessingContext,
  ): void {
    context.emit(
      new FulfillmentStarted(
        {
          originatorId: event.meta.originatorId,
          originatorVersion: 1,
          timestamp: new Date(),
        },
        { orderId: event.data.orderId },
      ),
    );
  }
}

class Shipping extends ProcessApplication {
  shipped: string[] = [];

  @on(FulfillmentStarted)
  whenStarted(event: DomainEvent<{ orderId: string }>, context: ProcessingContext): void {
    this.shipped.push(event.data.orderId);
    context.emit(
      new ShipmentScheduled(
        {
          originatorId: event.meta.originatorId,
          originatorVersion: 1,
          timestamp: new Date(),
        },
        { orderId: event.data.orderId },
      ),
    );
  }
}

function createRunner(
  system: System,
  persistences: Map<ApplicationConstructor, MemoryPersistence>,
  options: { closeApplications?: boolean; pollIntervalMs?: number } = {},
): SingleThreadedRunner {
  return new SingleThreadedRunner(system, {
    pollIntervalMs: options.pollIntervalMs ?? 10,
    closeApplications: options.closeApplications ?? true,
    createApplication: (ctor) => {
      const persistence = new MemoryPersistence();
      persistences.set(ctor, persistence);
      return new ctor({
        name: ctor.name,
        persistence,
        topics: topics(),
      });
    },
  });
}

describe("System and SingleThreadedRunner", () => {
  it("propagates events through a leader -> process -> follower chain", async () => {
    const system = new System({
      pipes: [[Orders, Fulfillment, Shipping]],
    });
    expect(system.leaders).toEqual([Orders]);
    expect(system.processors).toEqual([Fulfillment]);
    expect(system.followers).toEqual([Shipping]);

    const persistences = new Map<ApplicationConstructor, MemoryPersistence>();
    const runner = createRunner(system, persistences);
    await runner.start();

    try {
      const orders = runner.get(Orders);
      await orders.place("order-1", 100);

      const shipping = runner.get(Shipping);
      await waitFor(() => shipping.shipped.length === 1);
      expect(shipping.shipped).toEqual(["order-1"]);

      const fulfillmentPersistence = persistences.get(Fulfillment)!;
      const shippingPersistence = persistences.get(Shipping)!;
      expect(await fulfillmentPersistence.maxTrackingId("Fulfillment:Orders")).toBe(1);
      expect(await shippingPersistence.maxTrackingId("Shipping:Fulfillment")).toBe(1);
    } finally {
      await runner.stop();
    }
  });

  it("processes multiple events in order", async () => {
    const system = new System({ pipes: [[Orders, Fulfillment, Shipping]] });
    const persistences = new Map<ApplicationConstructor, MemoryPersistence>();
    const runner = createRunner(system, persistences);
    await runner.start();

    try {
      const orders = runner.get(Orders);
      await orders.place("order-1", 10);
      await orders.place("order-2", 20);
      await orders.place("order-3", 30);

      const shipping = runner.get(Shipping);
      await waitFor(() => shipping.shipped.length === 3);
      expect(shipping.shipped).toEqual(["order-1", "order-2", "order-3"]);
    } finally {
      await runner.stop();
    }
  });

  it("resumes from tracking after a restart", async () => {
    const system = new System({ pipes: [[Orders, Fulfillment, Shipping]] });
    const persistences = new Map<ApplicationConstructor, MemoryPersistence>();

    const firstRunner = createRunner(system, persistences, {
      closeApplications: false,
    });
    await firstRunner.start();
    const firstOrders = firstRunner.get(Orders);
    await firstOrders.place("order-1", 10);
    const firstShipping = firstRunner.get(Shipping);
    await waitFor(() => firstShipping.shipped.length === 1);
    await firstRunner.stop();

    // Reuse the persistences, but create fresh application instances.
    const secondRunner = new SingleThreadedRunner(system, {
      pollIntervalMs: 10,
      createApplication: (ctor) =>
        new ctor({
          name: ctor.name,
          persistence: persistences.get(ctor)!,
          topics: topics(),
        }),
    });
    await secondRunner.start();

    try {
      const secondShipping = secondRunner.get(Shipping);
      expect(secondShipping.shipped).toEqual([]);

      const secondOrders = secondRunner.get(Orders);
      await secondOrders.place("order-2", 20);

      await waitFor(() => secondShipping.shipped.length === 1);
      expect(secondShipping.shipped).toEqual(["order-2"]);
    } finally {
      await secondRunner.stop();
    }
  });

  it("rejects followers that do not extend Follower", () => {
    expect(() => new System({ pipes: [[Orders, Orders]] })).toThrow(/must extend Follower/);
  });
});
