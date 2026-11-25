import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import type { ProcessingContext } from "../src/application/processing.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { WaitTimeoutError } from "../src/domain/errors.js";
import { on } from "../src/domain/handlers.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";
import { ProcessApplication } from "../src/system/process-application.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";

const Raised = defineEvent<{ amount: number }>("follower.Raised");
const Seen = defineEvent<{ amount: number }>("follower.Seen");
const MirrorOpened = defineEvent<Record<string, never>>("follower.MirrorOpened");

class Source extends Aggregate {
  static readonly topic = "follower.Source";

  amount = 0;

  static raise(id: string, amount: number): Source {
    const source = new Source(id);
    source.amount = amount;
    source.trigger(Raised, { amount });
    return source;
  }

  @on(Raised)
  private whenRaised(event: DomainEvent<{ amount: number }>): void {
    this.amount = event.data.amount;
  }
}

class Mirror extends Aggregate {
  static readonly topic = "follower.Mirror";

  total = 0;

  static open(id: string): Mirror {
    const mirror = new Mirror(id);
    mirror.trigger(MirrorOpened, {});
    return mirror;
  }

  record(amount: number): void {
    this.trigger(Seen, { amount });
  }

  @on(MirrorOpened)
  private whenOpened(): void {
    this.total = 0;
  }

  @on(Seen)
  private whenSeen(event: DomainEvent<{ amount: number }>): void {
    this.total += event.data.amount;
  }
}

class Collector extends ProcessApplication {
  readonly seen: number[] = [];

  @on(Raised)
  whenRaised(event: DomainEvent<{ amount: number }>): void {
    this.seen.push(event.data.amount);
  }
}

class MirrorProcess extends ProcessApplication {
  @on(Raised)
  async whenRaised(
    event: DomainEvent<{ amount: number }>,
    context: ProcessingContext,
  ): Promise<void> {
    const mirror = Mirror.open("mirror");
    mirror.record(event.data.amount);
    context.collect(mirror);
  }
}

describe("Follower.waitFor", () => {
  it("resolves once the follower has processed up to a notification id", async () => {
    const leaderPersistence = new MemoryPersistence();
    const followerPersistence = new MemoryPersistence();

    const leader = new Application({ persistence: leaderPersistence, aggregates: [Source] });
    const follower = new MirrorProcess({
      name: "Mirror",
      persistence: followerPersistence,
      aggregates: [Mirror],
      followTopics: [Raised.topic],
    });
    follower.follow({ name: leader.name, log: leader.notificationLog, mapper: leader.mapper });
    leader.lead(follower);

    const source = Source.raise("source-1", 5);
    const recordings = await leader.save(source);
    const lastId = recordings.at(-1)!.notification.id;

    await follower.waitFor(lastId, { timeoutMs: 3_000 });

    expect(await followerPersistence.maxTrackingId(follower.trackingName(leader.name))).toBe(
      lastId,
    );
    const mirror = await follower.repository.get(Mirror, "mirror");
    expect(mirror.total).toBe(5);
  });

  it("returns immediately when the position is already reached", async () => {
    const followerPersistence = new MemoryPersistence();
    const follower = new MirrorProcess({
      name: "Mirror",
      persistence: followerPersistence,
      aggregates: [Mirror],
    });

    await expect(
      follower.waitFor(0, { timeoutMs: 50, leaderName: "Source" }),
    ).resolves.toBeUndefined();
  });

  it("throws a typed WaitTimeoutError instead of a bare Error", async () => {
    const followerPersistence = new MemoryPersistence();
    const follower = new MirrorProcess({
      name: "Mirror",
      persistence: followerPersistence,
      aggregates: [Mirror],
    });

    const error = await follower
      .waitFor(999, { timeoutMs: 30, leaderName: "Source" })
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(WaitTimeoutError);
    expect((error as WaitTimeoutError).target).toBe(999);
  });

  it("names the tracking position it waited on", async () => {
    const followerPersistence = new MemoryPersistence();
    const follower = new MirrorProcess({
      name: "Mirror",
      persistence: followerPersistence,
      aggregates: [Mirror],
    });

    await expect(follower.waitFor(5, { timeoutMs: 20, leaderName: "Missing" })).rejects.toThrow(
      /Missing/,
    );
  });

  it("gap-fills missed notifications before processing the pushed batch", async () => {
    const leader = new Application({
      name: "Source",
      persistence: new MemoryPersistence(),
      topics: new TopicRegistry([Raised]),
    });
    const follower = new Collector({
      name: "Collector",
      persistence: new MemoryPersistence(),
      topics: new TopicRegistry([Raised]),
      followTopics: [Raised.topic],
    });
    follower.follow({ name: leader.name, log: leader.notificationLog, mapper: leader.mapper });
    leader.lead(follower);

    // Write without publishing: the follower never hears about notification 1.
    await leader.record([
      new Raised(
        { originatorId: "source-1", originatorVersion: 1, timestamp: new Date() },
        { amount: 5 },
      ),
    ]);
    // This save pushes notification 2; the follower must pull 1 first.
    await leader.saveEvents([
      new Raised(
        { originatorId: "source-1", originatorVersion: 2, timestamp: new Date() },
        { amount: 7 },
      ),
    ]);

    await follower.waitFor(2, { timeoutMs: 3_000 });
    expect(follower.seen).toEqual([5, 7]);
  });
});
