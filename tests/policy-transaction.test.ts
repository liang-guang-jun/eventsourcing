import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { on } from "../src/domain/handlers.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { ProcessApplication } from "../src/system/process-application.js";

const Placed = defineEvent<{ id: string }>("policy.Placed");
const Emitted = defineEvent<{ id: string }>("policy.Emitted");

function topics(): TopicRegistry {
  return new TopicRegistry([Placed, Emitted]);
}

class Hooked extends ProcessApplication {
  hookRan = false;

  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>, context: ProcessingContext): void {
    context.emit(
      new Emitted(
        { originatorId: event.meta.originatorId, originatorVersion: 1, timestamp: new Date() },
        { id: event.data.id },
      ),
    );
    context.atomically(() => {
      this.hookRan = true;
    });
  }
}

class FailingHook extends ProcessApplication {
  @on(Placed)
  whenPlaced(event: DomainEvent<{ id: string }>, context: ProcessingContext): void {
    context.emit(
      new Emitted(
        { originatorId: event.meta.originatorId, originatorVersion: 1, timestamp: new Date() },
        { id: event.data.id },
      ),
    );
    context.atomically(() => {
      throw new Error("hook failed");
    });
  }
}

function leader(): Application {
  return new Application({
    name: "Source",
    persistence: new MemoryPersistence(),
    topics: topics(),
  });
}

function seed(source: Application): Promise<unknown> {
  return source.saveEvents([
    new Placed(
      { originatorId: "stream-1", originatorVersion: 1, timestamp: new Date() },
      { id: "p-1" },
    ),
  ]);
}

describe("ProcessingContext.atomically", () => {
  it("runs hooks inside the commit transaction", async () => {
    const source = leader();
    const follower = new Hooked({
      name: "Hooked",
      persistence: new MemoryPersistence(),
      topics: topics(),
      followTopics: [Placed.topic],
    });
    follower.follow({ name: source.name, log: source.notificationLog, mapper: source.mapper });
    await seed(source);

    await follower.pullAndProcess(source.name);

    expect(follower.hookRan).toBe(true);
    expect(await follower.persistence.maxTrackingId(follower.trackingName(source.name))).toBe(1);
    expect(await follower.persistence.notifications({ limit: 10 })).toHaveLength(1);
  });

  it("rolls back output events and tracking when a hook fails", async () => {
    const source = leader();
    const follower = new FailingHook({
      name: "Failing",
      persistence: new MemoryPersistence(),
      topics: topics(),
      followTopics: [Placed.topic],
    });
    follower.follow({ name: source.name, log: source.notificationLog, mapper: source.mapper });
    await seed(source);

    await expect(follower.pullAndProcess(source.name)).rejects.toThrow("hook failed");

    expect(await follower.persistence.maxTrackingId(follower.trackingName(source.name))).toBeNull();
    expect(await follower.persistence.notifications({ limit: 10 })).toEqual([]);
  });
});
