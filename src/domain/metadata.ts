import type { EventType } from "./types.js";

export const AGGREGATE_METADATA = Symbol.for("eventsourcing.aggregate.metadata");
export const EVENT_COMMAND = Symbol.for("eventsourcing.event.command");
/** Internal entry point used by the `@event` wrapper to emit an event. */
export const EMIT_EVENT = Symbol.for("eventsourcing.emit.event");

export interface EventCommandMetadata {
  readonly type: EventType<any>;
  readonly projector: (this: any, ...args: any[]) => unknown;
}

export interface AggregateMetadata {
  readonly topic: string;
  readonly initialVersion: number;
  readonly createdMethod?: string;
  readonly createId?: (data: unknown) => string;
  readonly prepared?: boolean;
}

export function setAggregateMetadata(ctor: object, metadata: AggregateMetadata): void {
  Object.defineProperty(ctor, AGGREGATE_METADATA, {
    value: metadata,
    configurable: true,
    writable: true,
  });
}

export function getAggregateMetadata(ctor: object): AggregateMetadata | undefined {
  return (ctor as Record<symbol, AggregateMetadata | undefined>)[AGGREGATE_METADATA];
}

export function aggregateTopicOf(ctor: object): string {
  const staticTopic = (ctor as { topic?: unknown }).topic;
  if (typeof staticTopic === "string" && staticTopic.length > 0) {
    return staticTopic;
  }

  const metadata = getAggregateMetadata(ctor);
  if (metadata?.topic) {
    return metadata.topic;
  }

  return (ctor as { name?: string }).name ?? "Aggregate";
}
