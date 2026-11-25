import { describe, expect, it } from "vitest";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent } from "../src/domain/types.js";
import { EventStore } from "../src/persistence/event-store.js";
import { Mapper } from "../src/persistence/mapper.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Happened = defineEvent<{ index: number }>("stream.Happened");

function store(): { store: EventStore; persistence: MemoryPersistence } {
  const persistence = new MemoryPersistence();
  const mapper = new Mapper({ registry: new TopicRegistry([Happened]) });
  return { store: new EventStore(mapper, persistence), persistence };
}

async function seed(
  store: EventStore,
  persistence: MemoryPersistence,
  count: number,
): Promise<void> {
  const mapper = store.mapper;
  const stored = await Promise.all(
    Array.from({ length: count }, (_value, index) =>
      mapper.toStoredEvent(
        new Happened(
          {
            originatorId: "stream-1",
            originatorVersion: index + 1,
            timestamp: new Date("2026-01-01T00:00:00.000Z"),
          },
          { index },
        ),
      ),
    ),
  );
  await persistence.append(stored);
}

async function collect(iterable: AsyncIterable<{ meta: { originatorVersion: number } }>) {
  const versions: number[] = [];
  for await (const event of iterable) {
    versions.push(event.meta.originatorVersion);
  }
  return versions;
}

describe("EventStore.get streaming", () => {
  it("pages through a stream longer than one page", async () => {
    const { store: eventStore, persistence } = store();
    await seed(eventStore, persistence, 1201);

    const versions = await collect(eventStore.get("stream-1"));
    expect(versions).toHaveLength(1201);
    expect(versions[0]).toBe(1);
    expect(versions.at(-1)).toBe(1201);
    expect(versions[499]).toBe(500);
    expect(versions[500]).toBe(501);
  });

  it("honours gt, lte and limit across pages", async () => {
    const { store: eventStore, persistence } = store();
    await seed(eventStore, persistence, 1201);

    const afterThousand = await collect(eventStore.get("stream-1", { gt: 1000 }));
    expect(afterThousand).toHaveLength(201);
    expect(afterThousand[0]).toBe(1001);
    expect(afterThousand.at(-1)).toBe(1201);

    expect(await collect(eventStore.get("stream-1", { lte: 3 }))).toEqual([1, 2, 3]);
    expect(await collect(eventStore.get("stream-1", { limit: 7 }))).toEqual([1, 2, 3, 4, 5, 6, 7]);
    expect(await collect(eventStore.get("stream-1", { gt: 1198, limit: 2 }))).toEqual([1199, 1200]);
  });

  it("keeps single-query behaviour for descending reads", async () => {
    const { store: eventStore, persistence } = store();
    await seed(eventStore, persistence, 10);

    expect(await collect(eventStore.get("stream-1", { desc: true, limit: 3 }))).toEqual([10, 9, 8]);
  });
});
