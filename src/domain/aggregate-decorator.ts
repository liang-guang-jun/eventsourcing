import type { AggregateConstructor } from "./aggregate.js";
import type { AggregateStateConstructor } from "./aggregate-state.js";
import { registerAggregate } from "./aggregate-registry.js";
import { getOrCreateEventType } from "./event-generation.js";
import {
  EVENT_COMMAND,
  aggregateTopicOf,
  getAggregateMetadata,
  setAggregateMetadata,
  type AggregateMetadata,
  type EventCommandMetadata,
} from "./metadata.js";

export interface AggregateOptions {
  readonly topic?: string;
  /** Instance method name, or generated event name, of the created event. */
  readonly created?: string;
  readonly initialVersion?: number;
  readonly createId?: (data: unknown) => string;
  /**
   * The state class, when the aggregate keeps its data in an `AggregateState`.
   *
   * This is the runtime anchor for `SnapshotAggregate<TState>`: generics are erased, so the
   * framework cannot construct the state without being told which class to use.
   */
  readonly state?: AggregateStateConstructor;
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
 * Resolves generated event types, the created-event method, and aggregate
 * metadata. Safe to call multiple times.
 */
export function prepareAggregate(ctor: AggregateConstructor<any, any>): AggregateMetadata {
  const existing = getAggregateMetadata(ctor);
  if (existing?.prepared) {
    return existing;
  }

  const topic = aggregateTopicOf(ctor);
  if (!(ctor as { topic?: string }).topic) {
    Object.defineProperty(ctor, "topic", {
      value: topic,
      configurable: true,
      writable: true,
    });
  }
  const initialVersion =
    (ctor as { initialVersion?: number }).initialVersion ?? existing?.initialVersion ?? 1;
  const createId =
    (ctor as { createId?: (data: unknown) => string }).createId ?? existing?.createId;
  const state = (ctor as { stateClass?: AggregateStateConstructor }).stateClass ?? existing?.state;

  const methods = collectEventMethods(ctor);
  let createdMethod = existing?.createdMethod;

  if (createdMethod !== undefined) {
    const match = [...methods.entries()].find(
      ([key, meta]) => key === createdMethod || meta.name === createdMethod,
    );
    if (!match) {
      throw new TypeError(`Aggregate "${topic}" created method "${createdMethod}" was not found`);
    }
    createdMethod = match[0];
  } else {
    const match = [...methods.entries()].find(([, meta]) => meta.created === true);
    if (match) {
      createdMethod = match[0];
    }
  }

  for (const [key, meta] of methods) {
    if (!meta.type) {
      const eventTopic = meta.topic ?? `${topic}.${meta.name}`;
      meta.type = getOrCreateEventType(eventTopic, key === createdMethod || meta.created === true);
    }
    if (key === createdMethod) {
      meta.created = true;
    }
  }

  const metadata: AggregateMetadata = {
    topic,
    initialVersion,
    ...(createdMethod !== undefined ? { createdMethod } : {}),
    ...(createId !== undefined ? { createId } : {}),
    ...(state !== undefined ? { state } : {}),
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
  const existing = getAggregateMetadata(ctor);
  const topic =
    options.topic ??
    (ctor as { topic?: string }).topic ??
    (ctor as { name?: string }).name ??
    "Aggregate";

  if (!topic) {
    throw new TypeError("Aggregate topic must not be empty");
  }

  Object.defineProperty(ctor, "topic", {
    value: topic,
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

  const state = options.state ?? existing?.state;
  if (state !== undefined) {
    Object.defineProperty(ctor, "stateClass", {
      value: state,
      configurable: true,
      writable: true,
    });
  }

  setAggregateMetadata(ctor, {
    topic,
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
    ...(state !== undefined ? { state } : {}),
    prepared: false,
  });

  prepareAggregate(ctor);
  return ctor;
}

export function aggregate(
  optionsOrTarget?: AggregateOptions | AggregateConstructor<any, any>,
): any {
  if (typeof optionsOrTarget === "function") {
    return applyAggregateDecorator(optionsOrTarget, {});
  }

  return (ctor: AggregateConstructor<any, any>) =>
    applyAggregateDecorator(ctor, optionsOrTarget ?? {});
}
