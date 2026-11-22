import type { AggregateStateConstructor } from "./aggregate-state.js";
import type { EventType } from "./types.js";

export const AGGREGATE_METADATA = Symbol.for("eventsourcing.aggregate.metadata");
export const EVENT_COMMAND = Symbol.for("eventsourcing.event.command");

export interface EventCommandMetadata {
  readonly name: string;
  readonly topic?: string;
  readonly fields?: readonly string[];
  created?: boolean;
  type?: EventType<any>;
  readonly projector: (this: any, ...args: any[]) => unknown;
}

export interface AggregateMetadata {
  readonly topic: string;
  readonly initialVersion: number;
  readonly createdMethod?: string;
  readonly createId?: (data: unknown) => string;
  /** The `AggregateState` subclass declared through `@aggregate({ state })`. */
  readonly state?: AggregateStateConstructor;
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
