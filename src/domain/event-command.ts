import { getOrCreateEventType } from "./event-generation.js";
import { EVENT_COMMAND, aggregateTopicOf, type EventCommandMetadata } from "./metadata.js";
import type { EventType } from "./types.js";

export interface EventOptions {
  readonly name?: string;
  readonly topic?: string;
  readonly fields?: readonly string[];
  readonly created?: boolean;
  readonly type?: EventType<any>;
}

type AggregateLike = {
  readonly constructor: object;
  triggerEvent<T>(type: EventType<T>, data: T): void;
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

function pascalCase(value: string): string {
  const words = value
    .replace(/[_\-.]+/g, " ")
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .split(" ")
    .filter(Boolean);

  return words.map((word) => word[0]!.toUpperCase() + word.slice(1)).join("");
}

function buildPayload(meta: EventCommandMetadata, args: readonly unknown[]): unknown {
  if (meta.fields) {
    if (args.length !== meta.fields.length) {
      throw new TypeError(
        `@event("${meta.name}") expects ${meta.fields.length} arguments but received ${args.length}`,
      );
    }
    return Object.fromEntries(meta.fields.map((field, index) => [field, args[index]]));
  }

  if (args.length === 0) {
    return {};
  }

  if (args.length === 1 && isRecord(args[0])) {
    return args[0];
  }

  throw new TypeError(`@event("${meta.name}") requires a single object payload or explicit fields`);
}

function applyEventDecorator(options: EventOptions) {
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

    if (!options.fields && original.length > 1) {
      throw new TypeError(
        `@event("${options.name ?? pascalCase(key)}") has multiple parameters; pass a single object payload or specify fields`,
      );
    }

    const meta: EventCommandMetadata = {
      name: options.name ?? pascalCase(key),
      ...(options.topic !== undefined ? { topic: options.topic } : {}),
      ...(options.fields !== undefined ? { fields: options.fields } : {}),
      ...(options.created !== undefined ? { created: options.created } : {}),
      ...(options.type !== undefined ? { type: options.type } : {}),
      projector: original,
    };

    const wrapper = function (this: AggregateLike, ...args: unknown[]): void {
      const type =
        meta.type ??
        getOrCreateEventType(
          meta.topic ?? `${aggregateTopicOf(this.constructor)}.${meta.name}`,
          meta.created === true,
        );
      this.triggerEvent(type, buildPayload(meta, args));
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

export function event(...args: any[]): any {
  const [first, second, third] = args;

  const isBareStandard =
    typeof first === "function" &&
    typeof second === "object" &&
    second !== null &&
    "kind" in second;
  const isBareLegacy =
    typeof first === "object" &&
    first !== null &&
    !("kind" in first) &&
    (typeof second === "string" || typeof second === "symbol") &&
    third !== undefined;

  if (isBareStandard || isBareLegacy) {
    return applyEventDecorator({})(first, second, third);
  }

  if (isEventType(first)) {
    return applyEventDecorator({ type: first });
  }

  if (typeof first === "string") {
    return applyEventDecorator({ name: first });
  }

  if (first !== null && typeof first === "object") {
    return applyEventDecorator(first as EventOptions);
  }

  if (first === undefined) {
    return applyEventDecorator({});
  }

  throw new TypeError("Invalid @event usage");
}
