import type { Aggregate } from "../domain/aggregate.js";
import type { DomainEvent } from "../domain/types.js";
import type { Tracking, Tx } from "../persistence/types.js";

export interface ProcessingContext {
  readonly tracking: Tracking;
  collect(aggregate: Aggregate<any>): void;
  emit(event: DomainEvent): void;
  /**
   * Registers work that runs inside the same transaction as the tracking position and the
   * collected output events.
   *
   * Use it for read-model rows or an outbox. Keep the callback DB-only and fast: it holds the
   * transaction open. External I/O belongs in the policy body, before this transaction starts.
   */
  atomically(callback: (tx: Tx) => Promise<void> | void): void;
}

type PendingItem =
  | { readonly kind: "aggregate"; readonly aggregate: Aggregate<any> }
  | { readonly kind: "event"; readonly event: DomainEvent };

export class ProcessingContextImpl implements ProcessingContext {
  readonly aggregates = new Map<string, Aggregate<any>>();
  private readonly items: PendingItem[] = [];
  private readonly hooks: Array<(tx: Tx) => Promise<void> | void> = [];

  constructor(readonly tracking: Tracking) {}

  collect(aggregate: Aggregate<any>): void {
    this.aggregates.set(aggregate.id, aggregate);
    this.items.push({ kind: "aggregate", aggregate });
  }

  emit(event: DomainEvent): void {
    this.items.push({ kind: "event", event });
  }

  atomically(callback: (tx: Tx) => Promise<void> | void): void {
    this.hooks.push(callback);
  }

  /** Runs the registered callbacks inside the commit transaction. */
  async runHooks(tx: Tx): Promise<void> {
    for (const hook of this.hooks) {
      await hook(tx);
    }
  }

  /**
   * Drains events at commit time.
   *
   * Deferring the drain means a policy may keep mutating a collected aggregate after
   * `collect()` and every event still reaches the transaction. Order between aggregates and
   * explicitly emitted events matches the order of the `collect`/`emit` calls.
   */
  drainEvents(): DomainEvent[] {
    return this.items.flatMap((item) =>
      item.kind === "aggregate" ? item.aggregate.collectEvents() : [item.event],
    );
  }
}
