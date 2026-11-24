import { TopicNotFoundError } from "./errors.js";
import type { DomainEvent, EventType } from "./types.js";

export interface EventDescriptor {
  readonly topic: string;
  readonly schemaVersion: number;
}

/**
 * Per-application registry of event topics.
 *
 * Topics are persisted in the event store, so they must be stable strings. Validation and
 * upcasting live on the `EventType` itself (see `defineEvent`); this registry only resolves
 * a topic to its type.
 */
export class TopicRegistry {
  private readonly types = new Map<string, EventType<any>>();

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
    return this.types.has(topic);
  }

  resolve(topic: string): EventType<any> {
    const type = this.types.get(topic);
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
}
