import type { AggregateConstructor } from "./aggregate.js";
import { aggregateTopicOf } from "./metadata.js";

/**
 * A map of aggregate topic -> constructor.
 *
 * Each application owns one instance, so two bounded contexts can reuse a topic name without
 * silently hijacking each other's hydration. The process-wide registry is an explicit opt-in
 * (`registerAggregate`) for tooling and tests; decoration no longer writes to it, so importing
 * a module has no registry side effect.
 */
export class AggregateRegistry {
  private readonly byTopic = new Map<string, AggregateConstructor<any, any>>();

  register(ctor: AggregateConstructor<any, any>): this {
    const topic = aggregateTopicOf(ctor);
    const existing = this.byTopic.get(topic);
    if (existing !== undefined && existing !== ctor) {
      throw new TypeError(
        `Aggregate topic "${topic}" is already registered to a different constructor`,
      );
    }
    this.byTopic.set(topic, ctor);
    return this;
  }

  resolve(topic: string): AggregateConstructor<any, any> | undefined {
    return this.byTopic.get(topic);
  }

  has(topic: string): boolean {
    return this.byTopic.has(topic);
  }

  get size(): number {
    return this.byTopic.size;
  }

  /** Every registered `(topic, constructor)` pair. */
  entries(): Array<[string, AggregateConstructor<any, any>]> {
    return [...this.byTopic.entries()];
  }
}

/** Process-wide fallback used when a caller does not supply its own registry. */
const globalRegistry = new AggregateRegistry();

/** Registers an aggregate in the process-wide fallback registry. */
export function registerAggregate(ctor: AggregateConstructor<any, any>): void {
  globalRegistry.register(ctor);
}

/** Resolves an aggregate from the process-wide fallback registry. */
export function resolveAggregate(topic: string): AggregateConstructor<any, any> | undefined {
  return globalRegistry.resolve(topic);
}

/** Every aggregate in the process-wide fallback registry. */
export function registeredAggregates(): AggregateConstructor<any, any>[] {
  return globalRegistry.entries().map(([, ctor]) => ctor);
}

/** The process-wide fallback registry (exposed for diagnostics and tests). */
export function globalAggregateRegistry(): AggregateRegistry {
  return globalRegistry;
}
