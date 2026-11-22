import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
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
});
