import type { AggregateConstructor } from "./aggregate.js";
import { registerAggregate } from "./aggregate-registry.js";
import {
  EVENT_COMMAND,
  getAggregateMetadata,
  setAggregateMetadata,
  type AggregateMetadata,
  type EventCommandMetadata,
} from "./metadata.js";

export interface AggregateOptions {
  /** Stable topic persisted with every event of this aggregate. Required. */
  readonly topic: string;
  /** Instance method name of the created event. */
  readonly created?: string;
  readonly initialVersion?: number;
  readonly createId?: (data: unknown) => string;
}

function collectEventMethods(
  ctor: AggregateConstructor<any, any>,
): Map<string, EventCommandMetadata> {
  const methods = new Map<string, EventCommandMetadata>();
  let prototype: object | null = ctor.prototype;
  while (prototype && prototype !== Object.prototype) {
    for (const key of Object.getOwnPropertyNames(prototype)) {
      if (key === "constructor") {
        continue;
      }
      // Read the descriptor, never the property: a getter would run here, and at decoration
      // time the aggregate has no instance yet (so `this.state` does not exist).
      const descriptor = Object.getOwnPropertyDescriptor(prototype, key);
      const member = descriptor?.value as unknown;
      if (typeof member !== "function") {
        continue;
      }
      const meta = (member as unknown as Record<symbol, EventCommandMetadata | undefined>)[
        EVENT_COMMAND
      ];
      if (meta && !methods.has(key)) {
        methods.set(key, meta);
      }
    }
    prototype = Object.getPrototypeOf(prototype) as object | null;
  }
  return methods;
}

/**
 * Resolves the created-event method and aggregate metadata.
 *
 * Safe to call multiple times. Every `@event` method must already carry an explicit event
 * type; there are no generated topics.
 */
export function prepareAggregate(ctor: AggregateConstructor<any, any>): AggregateMetadata {
  const existing = getAggregateMetadata(ctor);
  if (existing?.prepared) {
    return existing;
  }

  const topic = (ctor as { topic?: string }).topic ?? existing?.topic;
  if (typeof topic !== "string" || topic.length === 0) {
    throw new TypeError(
      `Aggregate "${ctor.name}" has no topic; declare it with @aggregate({ topic: "..." })`,
    );
  }

  const initialVersion =
    (ctor as { initialVersion?: number }).initialVersion ?? existing?.initialVersion ?? 1;
  const createId =
    (ctor as { createId?: (data: unknown) => string }).createId ?? existing?.createId;

  const methods = collectEventMethods(ctor);
  const createdMethod = existing?.createdMethod;

  if (createdMethod !== undefined && !methods.has(createdMethod)) {
    throw new TypeError(`Aggregate "${topic}" created method "${createdMethod}" was not found`);
  }

  const metadata: AggregateMetadata = {
    topic,
    initialVersion,
    ...(createdMethod !== undefined ? { createdMethod } : {}),
    ...(createId !== undefined ? { createId } : {}),
    prepared: true,
  };

  setAggregateMetadata(ctor, metadata);
  registerAggregate(ctor);
  return metadata;
}

function applyAggregateDecorator(
  ctor: AggregateConstructor<any, any>,
  options: AggregateOptions,
): AggregateConstructor<any, any> {
  if (typeof options?.topic !== "string" || options.topic.length === 0) {
    throw new TypeError("@aggregate({ topic }) requires a non-empty stable topic");
  }

  const existing = getAggregateMetadata(ctor);

  Object.defineProperty(ctor, "topic", {
    value: options.topic,
    configurable: true,
    writable: true,
  });

  if (options.initialVersion !== undefined) {
    Object.defineProperty(ctor, "initialVersion", {
      value: options.initialVersion,
      configurable: true,
      writable: true,
    });
  }

  if (options.createId !== undefined) {
    Object.defineProperty(ctor, "createId", {
      value: options.createId,
      configurable: true,
      writable: true,
    });
  }

  setAggregateMetadata(ctor, {
    topic: options.topic,
    initialVersion:
      options.initialVersion ??
      existing?.initialVersion ??
      (ctor as { initialVersion?: number }).initialVersion ??
      1,
    ...(options.created !== undefined
      ? { createdMethod: options.created }
      : existing?.createdMethod !== undefined
        ? { createdMethod: existing.createdMethod }
        : {}),
    ...(options.createId !== undefined
      ? { createId: options.createId }
      : existing?.createId !== undefined
        ? { createId: existing.createId }
        : {}),
    prepared: false,
  });

  prepareAggregate(ctor);
  return ctor;
}

/**
 * Declares an aggregate and its stable topic.
 *
 * This is the only way to make an aggregate persistable: `topic` and `created` are explicit,
 * and each command must use `@event(EventType)`.
 */
export function aggregate(
  options: AggregateOptions,
): (ctor: AggregateConstructor<any, any>) => any {
  return (ctor: AggregateConstructor<any, any>) => applyAggregateDecorator(ctor, options);
}
