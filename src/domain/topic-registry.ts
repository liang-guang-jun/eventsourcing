import { TopicNotFoundError, UpcastError } from "./errors.js";
import { generatedEventType } from "./event-generation.js";
import type { DomainEvent, EventType } from "./types.js";

export type Upcaster = (data: unknown) => unknown;

export interface EventDescriptor {
  readonly topic: string;
  readonly schemaVersion: number;
}

/**
 * Per-application registry of event topics and schema upcasters.
 *
 * Topics are persisted in the event store, so they must be stable strings.
 */
export class TopicRegistry {
  private readonly types = new Map<string, EventType<any>>();
  private readonly upcasters = new Map<string, Map<number, Upcaster>>();

  constructor(types: Iterable<EventType<any>> = []) {
    for (const type of types) {
      this.register(type);
    }
  }

  register(type: EventType<any>): this {
    if (!type.topic) {
      throw new TypeError("Event type topic must not be empty");
    }
    const existing = this.types.get(type.topic);
    if (existing && existing !== type) {
      throw new TypeError(`Topic "${type.topic}" is already registered`);
    }
    this.types.set(type.topic, type);
    return this;
  }

  has(topic: string): boolean {
    return this.types.has(topic) || generatedEventType(topic) !== undefined;
  }

  resolve(topic: string): EventType<any> {
    const type = this.types.get(topic) ?? generatedEventType(topic);
    if (!type) {
      throw new TopicNotFoundError(topic);
    }
    return type;
  }

  describe(event: DomainEvent): EventDescriptor {
    const ctor = event.constructor as Partial<EventType<any>>;
    if (typeof ctor.topic !== "string" || ctor.topic.length === 0) {
      throw new TopicNotFoundError(event.constructor.name);
    }
    return {
      topic: ctor.topic,
      schemaVersion: typeof ctor.schemaVersion === "number" ? ctor.schemaVersion : 1,
    };
  }

  upcast(topic: string, fromVersion: number, upcaster: Upcaster): this {
    let byVersion = this.upcasters.get(topic);
    if (!byVersion) {
      byVersion = new Map();
      this.upcasters.set(topic, byVersion);
    }
    byVersion.set(fromVersion, upcaster);
    return this;
  }

  applyUpcasters(topic: string, data: unknown, fromVersion: number, toVersion: number): unknown {
    let value = data;
    for (let version = fromVersion; version < toVersion; version += 1) {
      const upcaster = this.upcasters.get(topic)?.get(version);
      if (!upcaster) {
        throw new UpcastError(topic, version, version + 1);
      }
      value = upcaster(value);
    }
    return value;
  }
}
