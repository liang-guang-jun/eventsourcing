import type { Aggregate } from "../domain/aggregate.js";
import type { DomainEvent } from "../domain/types.js";
import type { Tracking } from "../persistence/types.js";

export interface ProcessingContext {
  readonly tracking: Tracking;
  collect(aggregate: Aggregate<any>): void;
  emit(event: DomainEvent): void;
}

export class ProcessingContextImpl implements ProcessingContext {
  readonly aggregates = new Map<string, Aggregate<any>>();
  readonly events: DomainEvent[] = [];

  constructor(readonly tracking: Tracking) {}

  collect(aggregate: Aggregate<any>): void {
    this.aggregates.set(aggregate.id, aggregate);
    this.events.push(...aggregate.collectEvents());
  }

  emit(event: DomainEvent): void {
    this.events.push(event);
  }
}
