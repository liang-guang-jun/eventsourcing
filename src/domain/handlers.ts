import { TopicNotFoundError } from "./errors.js";
import { getOrCreateEventType } from "./event-generation.js";
import { EVENT_COMMAND, aggregateTopicOf, type EventCommandMetadata } from "./metadata.js";
import type { DomainEvent, EventType } from "./types.js";

const HANDLER_TOPIC = Symbol.for("eventsourcing.handler.topic");
/** The `EventType` itself, so an application can build its registry from aggregates. */
const HANDLER_TYPE = Symbol.for("eventsourcing.handler.type");

type OnHandler = (event: DomainEvent, context?: unknown) => unknown;
type Projector = (this: unknown, ...args: unknown[]) => unknown;

type HandlerEntry =
  | { readonly kind: "on"; readonly handler: OnHandler }
  | {
      readonly kind: "event";
      readonly projector: Projector;
      readonly fields?: readonly string[];
    };

type AnyMethodDecoratorContext = {
  readonly kind: string;
  readonly name: string | symbol;
};

/**
 * Marks a method as the projector for an event type.
 *
 * Supports both TypeScript standard decorators and the legacy
 * `experimentalDecorators` transform.
 */
export function on<TData>(type: EventType<TData>) {
  return function (
    target: unknown,
    keyOrContext: string | symbol | AnyMethodDecoratorContext,
    descriptor?: PropertyDescriptor,
  ): any {
    const isStandard = typeof keyOrContext === "object" && keyOrContext !== null;
    const method = isStandard ? target : descriptor?.value;
    if (typeof method !== "function") {
      throw new TypeError("@on() can only be used on methods");
    }
    Object.defineProperty(method, HANDLER_TOPIC, {
      value: type.topic,
      configurable: true,
    });
    Object.defineProperty(method, HANDLER_TYPE, {
      value: type,
      configurable: true,
    });
    return isStandard ? method : undefined;
  };
}

const handlerCache = new WeakMap<object, Map<string, HandlerEntry>>();

function buildHandlerMap(ctor: { prototype: object }): Map<string, HandlerEntry> {
  const handlers = new Map<string, HandlerEntry>();
  const aggregateTopic = aggregateTopicOf(ctor);

  let prototype: object | null = ctor.prototype;
  while (prototype && prototype !== Object.prototype) {
    for (const name of Object.getOwnPropertyNames(prototype)) {
      if (name === "constructor") {
        continue;
      }
      // Descriptor, not property access: a getter would execute during the scan.
      const descriptor = Object.getOwnPropertyDescriptor(prototype, name);
      const member = descriptor?.value as unknown;
      if (typeof member !== "function") {
        continue;
      }

      const onTopic = (member as unknown as Record<symbol, unknown>)[HANDLER_TOPIC];
      if (typeof onTopic === "string" && !handlers.has(onTopic)) {
        handlers.set(onTopic, { kind: "on", handler: member as OnHandler });
      }

      const meta = (member as unknown as Record<symbol, EventCommandMetadata | undefined>)[
        EVENT_COMMAND
      ];
      if (meta) {
        const type =
          meta.type ??
          getOrCreateEventType(
            meta.topic ?? `${aggregateTopic}.${meta.name}`,
            meta.created === true,
          );
        if (!handlers.has(type.topic)) {
          handlers.set(type.topic, {
            kind: "event",
            projector: meta.projector,
            ...(meta.fields !== undefined ? { fields: meta.fields } : {}),
          });
        }
      }
    }
    prototype = Object.getPrototypeOf(prototype) as object | null;
  }

  return handlers;
}

export function handlerFor(instance: object, topic: string): HandlerEntry | undefined {
  const ctor = instance.constructor as { prototype: object };
  let handlers = handlerCache.get(ctor);
  if (!handlers) {
    handlers = buildHandlerMap(ctor);
    handlerCache.set(ctor, handlers);
  }
  return handlers.get(topic);
}

export function topicOfEvent(event: DomainEvent): string {
  const ctor = event.constructor as Partial<EventType<any>>;
  if (typeof ctor.topic !== "string" || ctor.topic.length === 0) {
    throw new TopicNotFoundError(event.constructor.name);
  }
  return ctor.topic;
}

/**
 * Every event type an aggregate declares, through `@event` commands and `@on` projectors.
 *
 * An `Application` uses this to build its `TopicRegistry` from `aggregates` alone, so a new
 * event never has to be registered in a second, parallel list.
 */
export function declaredEventTypes(ctor: { prototype: object }): EventType<any>[] {
  const types = new Map<string, EventType<any>>();
  const aggregateTopic = aggregateTopicOf(ctor);

  let prototype: object | null = ctor.prototype;
  while (prototype && prototype !== Object.prototype) {
    for (const name of Object.getOwnPropertyNames(prototype)) {
      if (name === "constructor") continue;
      // Descriptor, not property access: a getter would execute during the scan.
      const descriptor = Object.getOwnPropertyDescriptor(prototype, name);
      const member = descriptor?.value as unknown;
      if (typeof member !== "function") continue;

      const onType = (member as unknown as Record<symbol, EventType<any> | undefined>)[
        HANDLER_TYPE
      ];
      if (onType && !types.has(onType.topic)) {
        types.set(onType.topic, onType);
      }

      const meta = (member as unknown as Record<symbol, EventCommandMetadata | undefined>)[
        EVENT_COMMAND
      ];
      if (meta) {
        const type =
          meta.type ??
          getOrCreateEventType(
            meta.topic ?? `${aggregateTopic}.${meta.name}`,
            meta.created === true,
          );
        if (!types.has(type.topic)) {
          types.set(type.topic, type);
        }
      }
    }
    prototype = Object.getPrototypeOf(prototype) as object | null;
  }

  return [...types.values()];
}

/**
 * Dispatches an event to the matching `@on` or `@event` method, if one exists.
 * Returns the handler's return value, or undefined when no handler exists.
 */
export function dispatch(instance: object, event: DomainEvent, context?: unknown): unknown {
  const entry = handlerFor(instance, topicOfEvent(event));
  if (!entry) {
    return undefined;
  }

  if (entry.kind === "on") {
    return entry.handler.call(instance, event, context);
  }

  const data = event.data;
  if (entry.fields) {
    const record = (data ?? {}) as Record<string, unknown>;
    return entry.projector.apply(
      instance,
      entry.fields.map((field) => record[field]),
    );
  }

  if (entry.projector.length === 0) {
    return entry.projector.call(instance);
  }

  return entry.projector.call(instance, data);
}
