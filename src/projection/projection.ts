import { dispatch } from "../domain/handlers.js";
import type { DomainEvent } from "../domain/types.js";
import type { Tracking, Tx } from "../persistence/types.js";

export interface ProjectionContext<TSchema = any> {
  readonly tracking: Tracking;
  readonly tx: Tx<TSchema>;
}

export interface ProjectionOptions {
  readonly name?: string;
  readonly topics?: readonly string[];
}

/**
 * A non-event-sourced read model.
 *
 * Handlers are declared with @on() and receive (event, context). The context
 * exposes the tracking position and a transaction that can be used when the
 * read model lives in the same database as the tracking table.
 */
export abstract class Projection {
  readonly name: string;
  readonly topics: readonly string[] | undefined;

  constructor(options: ProjectionOptions = {}) {
    this.name = options.name ?? this.constructor.name;
    this.topics = options.topics;
  }

  processEvent(event: DomainEvent, context: ProjectionContext): Promise<void> | void {
    return dispatch(this, event, context) as Promise<void> | void;
  }
}
