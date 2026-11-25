import { prepareAggregate } from "./aggregate-decorator.js";
import { EventValidationError, OriginatorIdError, OriginatorVersionError } from "./errors.js";
import { dispatch } from "./handlers.js";
import { EMIT_EVENT, aggregateTopicOf } from "./metadata.js";
import type { DomainEvent, EventType } from "./types.js";

export interface AggregateConstructor<
  T extends Aggregate<any> = Aggregate,
  TId extends string = string,
> {
  new (id: TId): T;
  readonly topic?: string;
  readonly initialVersion?: number;
  readonly snapshotEvery?: number;
  /** Schema version of the stored snapshot payload. Defaults to 1. */
  readonly snapshotSchemaVersion?: number;
  /**
   * Migrates a snapshot payload from `fromVersion` to `snapshotSchemaVersion`.
   *
   * One call upgrades the whole chain, mirroring `EventType.upgrade`.
   */
  upcastSnapshot?(data: unknown, fromVersion: number): unknown;
  createId?(data: unknown): TId;
  // `NoInfer` keeps the return type out of inference for `static create()`: without it, a
  // base class that declares `fromSnapshot` would drag `create()`'s result type down to the
  // base class, silently losing the concrete aggregate type.
  fromSnapshot?(id: TId, version: number, state: unknown, timestamp: Date): NoInfer<T>;
}

/**
 * Base class for mutable event-sourced aggregates.
 *
 * Subclasses must have a constructor that accepts only the aggregate id and
 * must not trigger events from the constructor. Create new aggregates through
 * `Aggregate.create()` or a static factory method instead.
 */
export abstract class Aggregate<TId extends string = string> {
  readonly id: TId;

  protected version: number;

  private pending: DomainEvent[] = [];
  private createdAtValue: Date | undefined;
  private modifiedAtValue: Date | undefined;
  private applyingEvent: DomainEvent | undefined;

  constructor(id: TId) {
    if (!id) {
      throw new TypeError("Aggregate id must not be empty");
    }
    const initialVersion = this.initialVersion;
    if (!Number.isInteger(initialVersion) || initialVersion < 0) {
      throw new TypeError("Aggregate initialVersion must be a non-negative integer");
    }
    this.id = id;
    this.version = initialVersion - 1;
  }

  get currentVersion(): number {
    return this.version;
  }

  get initialVersion(): number {
    return (this.constructor as AggregateConstructor<any, any>).initialVersion ?? 1;
  }

  get pendingEvents(): readonly DomainEvent[] {
    return this.pending;
  }

  get createdAt(): Date | undefined {
    return this.createdAtValue;
  }

  get modifiedAt(): Date | undefined {
    return this.modifiedAtValue;
  }

  /**
   * The event currently being applied. Useful for projectors that need the
   * event timestamp or other metadata.
   */
  protected get currentEvent(): DomainEvent | undefined {
    return this.applyingEvent;
  }

  /**
   * Source of event timestamps.
   *
   * Reads a per-class `clock` when an `Application` installed one (see
   * `ApplicationOptions.clock`), so every event a deterministic app writes carries the same
   * injectable time.
   */
  protected now(): Date {
    const clock = (this.constructor as { clock?: () => Date }).clock;
    return clock === undefined ? new Date() : clock();
  }

  /**
   * Creates the next event in this aggregate's sequence, applies it, and
   * appends it to the pending list.
   */
  protected trigger<TData>(type: EventType<TData>, data: TData): void {
    if (type.validate !== undefined && !type.validate(data)) {
      throw new EventValidationError(type.topic, "write");
    }
    const ctor = this.constructor as AggregateConstructor<any, any>;
    const isFirst = this.version === this.initialVersion - 1;
    const event = new type(
      {
        originatorId: this.id,
        originatorVersion: this.version + 1,
        timestamp: this.now(),
        ...(isFirst ? { originatorTopic: aggregateTopicOf(ctor) } : {}),
      },
      data,
    );
    this.apply(event);
    this.pending.push(event);
  }

  /**
   * Internal entry point used by `@event` command methods.
   *
   * Keyed by a symbol so application code cannot bypass the command method that owns the
   * invariants.
   */
  [EMIT_EVENT]<TData>(type: EventType<TData>, data: TData): void {
    this.trigger(type, data);
  }

  /**
   * Applies an event to the aggregate.
   *
   * The handler runs before the version is advanced. If it throws, the
   * aggregate stays at its previous version and no pending event is recorded.
   */
  apply(event: DomainEvent): void {
    if (event.meta.originatorId !== this.id) {
      throw new OriginatorIdError(this.id, event.meta.originatorId);
    }
    if (event.meta.originatorVersion !== this.version + 1) {
      throw new OriginatorVersionError(this.version + 1, event.meta.originatorVersion);
    }

    const previous = this.applyingEvent;
    this.applyingEvent = event;
    try {
      dispatch(this, event);
    } finally {
      this.applyingEvent = previous;
    }

    this.version = event.meta.originatorVersion;
    this.modifiedAtValue = event.meta.timestamp;
    this.createdAtValue ??= event.meta.timestamp;
  }

  collectEvents(): DomainEvent[] {
    const events = this.pending;
    this.pending = [];
    return events;
  }

  clearPending(): void {
    this.pending = [];
  }

  /**
   * Sets metadata after restoring a snapshot. Subclasses call this from their
   * `fromSnapshot` factory.
   */
  protected hydrateMeta(version: number, timestamp: Date): void {
    if (version < 0) {
      throw new TypeError("Snapshot version must be >= 0");
    }
    this.version = version;
    this.createdAtValue ??= timestamp;
    this.modifiedAtValue = timestamp;
  }

  /**
   * Creates an aggregate by invoking the method declared in
   * `@aggregate({ created: "..." })`.
   *
   * The created method must trigger exactly one event.
   */
  static create<T extends Aggregate<any>, TData, TId extends string = string>(
    this: AggregateConstructor<T, TId>,
    data: TData,
    options: { readonly id?: TId } = {},
  ): T {
    const metadata = prepareAggregate(this);
    if (!metadata.createdMethod) {
      throw new Error(
        `Aggregate "${metadata.topic}" has no created method; use @aggregate({ topic, created: "..." })`,
      );
    }

    const id =
      options.id ??
      (metadata.createId?.(data) as TId | undefined) ??
      ((this as { createId?: (data: unknown) => string }).createId?.(data) as TId | undefined) ??
      (globalThis.crypto.randomUUID() as TId);

    const aggregate = new this(id);
    const created = (
      aggregate as unknown as Record<string, ((...args: unknown[]) => void) | undefined>
    )[metadata.createdMethod];

    if (typeof created !== "function") {
      throw new Error(
        `Aggregate "${metadata.topic}" created method "${metadata.createdMethod}" is not callable`,
      );
    }

    created.call(aggregate, data);

    if (aggregate.pendingEvents.length !== 1) {
      throw new Error(
        `Aggregate "${metadata.topic}" created method must trigger exactly one event`,
      );
    }

    return aggregate;
  }

  static rehydrate<T extends Aggregate<any>, TId extends string>(
    this: new (id: TId) => T,
    id: TId,
    events: Iterable<DomainEvent>,
  ): T {
    const aggregate = new this(id);
    for (const event of events) {
      aggregate.apply(event);
    }
    aggregate.clearPending();
    return aggregate;
  }
}
