import { EVENT_COMMAND, EMIT_EVENT, type EventCommandMetadata } from "./metadata.js";
import type { EventType } from "./types.js";

type AggregateLike = {
  [EMIT_EVENT]?<T>(type: EventType<T>, data: T): void;
};

function isEventType(value: unknown): value is EventType<any> {
  return (
    typeof value === "function" &&
    typeof (value as { topic?: unknown }).topic === "string" &&
    typeof (value as { schemaVersion?: unknown }).schemaVersion === "number"
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function buildPayload(name: string, args: readonly unknown[]): unknown {
  if (args.length === 0) {
    return {};
  }
  if (args.length === 1 && isRecord(args[0])) {
    return args[0];
  }
  throw new TypeError(
    `@event("${name}") commands take a single object payload; received ${args.length} argument(s)`,
  );
}

function applyEventDecorator(type: EventType<any>) {
  return function (
    target: unknown,
    keyOrContext: string | symbol | { readonly kind: string; readonly name: string | symbol },
    descriptor?: PropertyDescriptor,
  ): any {
    const isStandard =
      typeof keyOrContext === "object" && keyOrContext !== null && "kind" in keyOrContext;

    if (isStandard && keyOrContext.kind !== "method") {
      throw new TypeError("@event() can only be used on methods");
    }

    const key = isStandard ? keyOrContext.name : keyOrContext;
    if (typeof key !== "string") {
      throw new TypeError("@event() requires a string method name");
    }

    const original = isStandard ? target : descriptor?.value;
    if (typeof original !== "function") {
      throw new TypeError("@event() can only be used on methods");
    }

    if (!isStandard && (descriptor?.get || descriptor?.set)) {
      throw new TypeError("@event() can only be used on methods");
    }

    if (original.length > 1) {
      throw new TypeError(
        `@event("${type.topic}") has multiple parameters; take a single object payload instead`,
      );
    }

    const meta: EventCommandMetadata = { type, projector: original };

    const wrapper = function (this: AggregateLike, ...args: unknown[]): void {
      const emit = this[EMIT_EVENT];
      if (typeof emit !== "function") {
        throw new TypeError(
          "@event() can only be used on aggregates; the method must be declared on an Aggregate subclass",
        );
      }
      emit.call(this, type, buildPayload(type.topic, args));
    };

    Object.defineProperty(wrapper, EVENT_COMMAND, {
      value: meta,
      configurable: true,
    });

    if (isStandard) {
      return wrapper;
    }

    descriptor!.value = wrapper;
    return descriptor;
  };
}

/**
 * Marks a command method as the projector for an event type.
 *
 * The method body is the projector: it is called with a single object payload when the command
 * runs and again when the stream is replayed. Always pass the explicit type returned by
 * `defineEvent`, so the persisted topic stays stable.
 */
export function event<TData>(type: EventType<TData>) {
  if (!isEventType(type)) {
    throw new TypeError("@event() requires an EventType returned by defineEvent()");
  }
  // Standard decorators: the command takes the event payload (or no argument) and returns
  // void. Legacy decorators cannot see parameter types, so the overload stays loose.
  function decorator<This, Args extends [] | [TData], Return extends void>(
    value: (this: This, ...args: Args) => Return,
    context: ClassMethodDecoratorContext<This, (this: This, ...args: Args) => Return>,
  ): void;
  function decorator(
    target: unknown,
    keyOrContext: string | symbol | object,
    descriptor?: PropertyDescriptor,
  ): any;
  function decorator(
    target: unknown,
    keyOrContext: string | symbol | object,
    descriptor?: PropertyDescriptor,
  ): any {
    return applyEventDecorator(type)(target, keyOrContext as any, descriptor);
  }
  return decorator;
}
