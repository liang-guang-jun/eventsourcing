import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { Projection } from "../src/projection/projection.js";
import { ProcessApplication } from "../src/system/process-application.js";
import { SingleThreadedRunner } from "../src/system/runner.js";
import { System } from "../src/system/system.js";
import { waitFor } from "./helpers.js";

const Placed = defineEvent<{ id: string }>("sys.Placed");
const Handled = defineEvent<{ id: string }>("sys.Handled");

function topics(): TopicRegistry {
  return new TopicRegistry([Placed, Handled]);
}

class Source extends Application {}

class Recorder extends Projection {
  readonly seen: string[] = [];

  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>): void {
    this.seen.push(event.data.id);
  }
}

class Sink extends ProcessApplication {
  readonly handled: string[] = [];

  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>, context: ProcessingContext): void {
    this.handled.push(event.data.id);
    context.emit(
      new Handled(
        { originatorId: event.meta.originatorId, originatorVersion: 1, timestamp: new Date() },
        { id: event.data.id },
      ),
    );
  }
}

describe("System with instances", () => {
  it("runs from instances alone, without a createApplication factory", async () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const sink = new Sink({
      name: "Sink",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });

    const system = new System({ pipes: [[source, sink]] });
    // No `createApplication`: the instances are already built.
    const runner = new SingleThreadedRunner(system, { pollIntervalMs: 5 });
    await runner.start();

    try {
      await source.saveEvents([
        new Placed(
          { originatorId: "p-1", originatorVersion: 1, timestamp: new Date() },
          { id: "p-1" },
        ),
      ]);

      await waitFor(() => sink.handled.length === 1);
      expect(sink.handled).toEqual(["p-1"]);
      expect(runner.get(Source)).toBe(source);
      expect(runner.get(Sink)).toBe(sink);
    } finally {
      await runner.stop();
    }
  });

  it("still accepts a createApplication factory for classes", async () => {
    const created: string[] = [];
    const system = new System({ pipes: [[Source, Sink]] });
    const runner = new SingleThreadedRunner(system, {
      pollIntervalMs: 5,
      createApplication: (ctor) => {
        created.push(ctor.name);
        return new ctor({
          name: ctor.name,
          persistence: new MemoryPersistence(),
          topics: topics(),
        });
      },
    });
    await runner.start();
    try {
      expect(created).toEqual(["Source", "Sink"]);
    } finally {
      await runner.stop();
    }
  });

  it("rejects mixing classes and instances in one pipe", () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    expect(() => new System({ pipes: [[source, Sink]] })).toThrow(/mix/i);
  });

  it("explains a class node when no factory is supplied", async () => {
    const runner = new SingleThreadedRunner(new System({ pipes: [[Source, Sink]] }), {});
    await expect(runner.start()).rejects.toThrow(/createApplication/);
  });

  it("rejects cyclic pipes", () => {
    const first = new Sink({
      name: "First",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const second = new Sink({
      name: "Second",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });

    expect(
      () =>
        new System({
          pipes: [
            [first, second],
            [second, first],
          ],
        }),
    ).toThrow(/acyclic/i);
  });

  it("rejects the same application declared as both class and instance", () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    expect(() => new System({ pipes: [[Source], [source]] })).toThrow(/both as a class/i);
  });

  it("rejects duplicate application names", async () => {
    const leader = new Source({
      name: "Same",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const follower = new Sink({
      name: "Same",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const runner = new SingleThreadedRunner(new System({ pipes: [[leader, follower]] }), {});

    await expect(runner.start()).rejects.toThrow(/Duplicate application name/);
  });

  it("rejects duplicate projection names", async () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const first = new Recorder({ name: "Same" });
    const second = new Recorder({ name: "Same" });
    const runner = new SingleThreadedRunner(
      new System({
        pipes: [[source]],
        projections: [
          { projection: first, source },
          { projection: second, source },
        ],
      }),
      {},
    );

    await expect(runner.start()).rejects.toThrow(/Tracking position "Same"/);
  });

  it("rejects followers that would share a tracking position", async () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const first = new Sink({
      name: "First",
      persistence: new MemoryPersistence(),
      topics: topics(),
      trackingNameFor: () => "shared",
    });
    const second = new Sink({
      name: "Second",
      persistence: new MemoryPersistence(),
      topics: topics(),
      trackingNameFor: () => "shared",
    });
    const runner = new SingleThreadedRunner(
      new System({
        pipes: [
          [source, first],
          [source, second],
        ],
      }),
      {},
    );

    await expect(runner.start()).rejects.toThrow(/Tracking position "shared"/);
  });

  it("starts and exposes a projection declared in the system", async () => {
    const source = new Source({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: topics(),
    });
    const projection = new Recorder();
    const system = new System({
      pipes: [[source]],
      projections: [{ projection, source, startFrom: "beginning", pollIntervalMs: 5 }],
    });
    const runner = new SingleThreadedRunner(system, { pollIntervalMs: 5 });
    await runner.start();

    try {
      await source.saveEvents([
        new Placed(
          { originatorId: "p-1", originatorVersion: 1, timestamp: new Date() },
          { id: "p-1" },
        ),
      ]);

      await runner.getProjection(projection).waitFor(1, 2_000);
      expect(projection.seen).toEqual(["p-1"]);
    } finally {
      await runner.stop();
    }
  });
});
