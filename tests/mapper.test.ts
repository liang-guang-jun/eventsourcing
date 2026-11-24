import { describe, expect, it } from "vitest";
import { DeserializationError, EventValidationError } from "../src/domain/errors.js";
import { TopicRegistry } from "../src/domain/topic-registry.js";
import { defineEvent, DomainEvent } from "../src/domain/types.js";
import { Mapper } from "../src/persistence/mapper.js";
import { JsonTranscoder } from "../src/persistence/transcoder.js";
import type { StoredEvent } from "../src/persistence/types.js";

const Opened = defineEvent<{
  balance: number;
  at: Date;
  big: bigint;
}>("test.v2.Opened", { schemaVersion: 2 });

const Deposited = defineEvent<{ amount: number }>("test.Deposited");

class CustomEvent extends DomainEvent<{ value: string }> {
  static readonly topic = "test.Custom";
  static readonly schemaVersion = 1;
}

function stored(topic: string, version: number, data: unknown, schemaVersion = 1): StoredEvent {
  return {
    originatorId: "stream-1",
    originatorVersion: version,
    topic,
    state: new JsonTranscoder().encode({
      schemaVersion,
      timestamp: "2026-01-01T00:00:00.000Z",
      data,
    }),
  };
}

describe("Mapper", () => {
  it("round-trips an event with Date and bigint data", async () => {
    const registry = new TopicRegistry([Opened, Deposited]);
    const mapper = new Mapper({ registry });
    const event = new Opened(
      {
        originatorId: "stream-1",
        originatorVersion: 1,
        timestamp: new Date("2026-02-03T04:05:06.000Z"),
      },
      {
        balance: 10,
        at: new Date("2026-02-03T04:05:06.000Z"),
        big: 9007199254740993n,
      },
    );

    const storedEvent = await mapper.toStoredEvent(event);
    expect(storedEvent.topic).toBe("test.v2.Opened");
    expect(storedEvent.originatorId).toBe("stream-1");
    expect(storedEvent.originatorVersion).toBe(1);

    const decoded = await mapper.toDomainEvent(storedEvent);
    expect(decoded).toBeInstanceOf(Opened);
    expect(decoded.data).toEqual({
      balance: 10,
      at: new Date("2026-02-03T04:05:06.000Z"),
      big: 9007199254740993n,
    });
    expect(decoded.meta.timestamp.toISOString()).toBe("2026-02-03T04:05:06.000Z");
  });

  it("upcasts older schema versions from the event type", async () => {
    const UpcastOpened = defineEvent<{
      balance: number;
      at: Date;
      big: bigint;
    }>("test.upcast.Opened", {
      schemaVersion: 2,
      upcast: [
        {
          fromVersion: 1,
          toVersion: 2,
          upcast: (data) => {
            const old = data as { balance: number };
            return {
              balance: old.balance,
              at: new Date("2026-01-01T00:00:00.000Z"),
              big: 1n,
            };
          },
        },
      ],
    });
    const mapper = new Mapper({ registry: new TopicRegistry([UpcastOpened]) });
    const decoded = await mapper.toDomainEvent(
      stored("test.upcast.Opened", 1, { balance: 42 }, 1),
    );

    expect(decoded.data).toEqual({
      balance: 42,
      at: new Date("2026-01-01T00:00:00.000Z"),
      big: 1n,
    });
  });

  it("validates payloads before writing", async () => {
    const Validated = defineEvent<{ amount: number }>("test.Validated", {
      schema: (data) =>
        typeof data === "object" &&
        data !== null &&
        typeof (data as { amount?: unknown }).amount === "number",
    });
    const mapper = new Mapper({ registry: new TopicRegistry([Validated]) });
    const event = new Validated(
      { originatorId: "s", originatorVersion: 1, timestamp: new Date() },
      { amount: "nope" as unknown as number },
    );

    await expect(mapper.toStoredEvent(event)).rejects.toBeInstanceOf(EventValidationError);
  });

  it("validates a payload after upcasting", async () => {
    const Validated = defineEvent<{ amount: number }>("test.ValidatedUpcast", {
      schemaVersion: 2,
      schema: (data) => typeof (data as { amount?: unknown }).amount === "number",
      upcast: [
        {
          fromVersion: 1,
          toVersion: 2,
          upcast: (data) => ({ amount: String((data as { amount: unknown }).amount) }),
        },
      ],
    });
    const mapper = new Mapper({ registry: new TopicRegistry([Validated]) });

    await expect(
      mapper.toDomainEvent(stored("test.ValidatedUpcast", 1, { amount: 3 }, 1)),
    ).rejects.toBeInstanceOf(DeserializationError);
  });

  it("fails when an upcaster is missing", async () => {
    const registry = new TopicRegistry([Opened]);
    const mapper = new Mapper({ registry });
    await expect(
      mapper.toDomainEvent(stored("test.v2.Opened", 1, { balance: 1 }, 1)),
    ).rejects.toBeInstanceOf(DeserializationError);
  });

  it("fails for an unknown topic", async () => {
    const mapper = new Mapper({ registry: new TopicRegistry() });
    await expect(mapper.toDomainEvent(stored("unknown.Topic", 1, {}))).rejects.toBeInstanceOf(
      DeserializationError,
    );
  });

  it("supports custom event classes", async () => {
    const registry = new TopicRegistry([CustomEvent]);
    const mapper = new Mapper({ registry });
    const decoded = await mapper.toDomainEvent(stored("test.Custom", 2, { value: "hello" }));

    expect(decoded).toBeInstanceOf(CustomEvent);
    expect(decoded.data).toEqual({ value: "hello" });
    expect(decoded.meta.originatorVersion).toBe(2);
  });

  it("round-trips snapshots", async () => {
    const mapper = new Mapper({ registry: new TopicRegistry() });
    const storedSnapshot = await mapper.toStoredSnapshot({
      originatorId: "stream-1",
      originatorVersion: 7,
      topic: "test.Account",
      state: { balance: 99 },
      timestamp: new Date("2026-03-04T05:06:07.000Z"),
    });

    const decoded = await mapper.fromStoredSnapshot(storedSnapshot);
    expect(decoded.topic).toBe("test.Account");
    expect(decoded.version).toBe(7);
    expect(decoded.state).toEqual({ balance: 99 });
    expect(decoded.timestamp.toISOString()).toBe("2026-03-04T05:06:07.000Z");
  });

  it("normalizes ArrayBuffer state", async () => {
    const registry = new TopicRegistry([Deposited]);
    const mapper = new Mapper({ registry });
    const storedEvent = stored("test.Deposited", 1, { amount: 3 });
    const buffer = storedEvent.state.buffer.slice(
      storedEvent.state.byteOffset,
      storedEvent.state.byteOffset + storedEvent.state.byteLength,
    ) as ArrayBuffer;

    const decoded = await mapper.toDomainEvent({
      ...storedEvent,
      state: new Uint8Array(buffer),
    });
    expect(decoded.data).toEqual({ amount: 3 });
  });
});
