import { prepareAggregate } from "../domain/aggregate-decorator.js";
import { isSnapshotAggregate } from "../domain/snapshot-aggregate.js";
import { AggregateRegistry, resolveAggregate } from "../domain/aggregate-registry.js";
import type { Aggregate, AggregateConstructor } from "../domain/aggregate.js";
import { ConfigurationError, IllegalStateError } from "../domain/errors.js";
import { declaredEventTypes } from "../domain/handlers.js";
import type { EventType, DomainEvent } from "../domain/types.js";
import { TopicRegistry } from "../domain/topic-registry.js";
import type { Cipher, Compressor } from "../persistence/codec.js";
import { EventStore } from "../persistence/event-store.js";
import type { PutResult } from "../persistence/event-store.js";
import { Mapper } from "../persistence/mapper.js";
import type { Transcoder } from "../persistence/transcoder.js";
import type { Persistence, Recording, Tracking } from "../persistence/types.js";
import type { Follower } from "../system/follower.js";
import type { RecordingEvent } from "../system/types.js";
import { NotificationLog } from "./notification-log.js";
import { Repository } from "./repository.js";

export interface ApplicationOptions {
  readonly name?: string;
  readonly persistence: Persistence;
  /**
   * Extra event types, on top of everything declared by `aggregates`.
   *
   * `aggregates` alone is enough for a normal application: every `@event` command and `@on`
   * projector contributes its topic automatically. Pass `topics` for events that no aggregate
   * declares (for example read-model-only events).
   */
  readonly topics?: TopicRegistry | readonly EventType<any>[];
  readonly aggregates?: readonly AggregateConstructor<any, any>[];
  readonly mapper?: Mapper;
  readonly transcoder?: Transcoder;
  readonly compressor?: Compressor;
  readonly cipher?: Cipher;
  readonly notificationLog?: { readonly sectionSize?: number };
  /**
   * Single source of event timestamps. Defaults to the system clock.
   *
   * Injecting it makes tests deterministic and lets an application reuse a monotonic or
   * business-time clock. It feeds both the aggregate envelope and the mapper.
   */
  readonly clock?: () => Date;
  readonly onError?: (error: unknown) => void;
}

/** Options shared by committing commands. */
export interface SaveOptions {
  /**
   * Idempotency key for the whole commit. Retrying with the same value returns the rows the
   * first attempt stored instead of appending duplicates.
   */
  readonly commitId?: string;
}

/**
 * Base event-sourced application.
 *
 * An application owns a repository, a notification log, and an event store.
 * It can also act as a leader by notifying in-process followers.
 */
export class Application {
  readonly name: string;
  readonly persistence: Persistence;
  readonly mapper: Mapper;
  readonly events: EventStore;
  readonly repository: Repository;
  readonly notificationLog: NotificationLog;
  /** Aggregates this application can hydrate by topic, isolated from other applications. */
  readonly aggregates = new AggregateRegistry();

  private readonly followers = new Set<Follower>();
  protected readonly onError: ((error: unknown) => void) | undefined;

  constructor(options: ApplicationOptions) {
    this.name = options.name ?? this.constructor.name;
    this.persistence = options.persistence;
    this.onError = options.onError;

    // Aggregate metadata (generated event types) must exist before topics are collected, so
    // preparation happens first — the registry can then be derived from the aggregates.
    for (const ctor of options.aggregates ?? []) {
      prepareAggregate(ctor);
      this.aggregates.register(ctor);
      // Install the application's clock on the class so `Aggregate.now()` stays injectable
      // even though instances are created with `Aggregate.create()` outside the application.
      if (options.clock !== undefined) {
        Object.defineProperty(ctor, "clock", {
          value: options.clock,
          configurable: true,
          writable: true,
        });
      }
    }

    let registry: TopicRegistry | undefined;
    if (options.topics instanceof TopicRegistry) {
      registry = options.topics;
    } else if (options.topics !== undefined) {
      registry = new TopicRegistry(options.topics);
    }

    // `aggregates` is enough: every event an aggregate declares through @event or @on is
    // registered here, so there is no second list to keep in sync.
    for (const ctor of options.aggregates ?? []) {
      for (const type of declaredEventTypes(ctor)) {
        if (registry === undefined) {
          registry = new TopicRegistry();
        }
        if (!registry.has(type.topic)) {
          registry.register(type);
        }
      }
    }

    if (!options.mapper && !registry) {
      throw new TypeError("Application requires aggregates, topics or a mapper");
    }

    this.mapper =
      options.mapper ??
      new Mapper({
        registry: registry!,
        ...(options.transcoder !== undefined ? { transcoder: options.transcoder } : {}),
        ...(options.compressor !== undefined ? { compressor: options.compressor } : {}),
        ...(options.cipher !== undefined ? { cipher: options.cipher } : {}),
        ...(options.clock !== undefined ? { now: options.clock } : {}),
      });

    this.events = new EventStore(this.mapper, this.persistence);

    this.repository = new Repository({
      persistence: this.persistence,
      mapper: this.mapper,
      // Application-scoped registry wins, so two bounded contexts may reuse a topic. The
      // process-wide registry stays as a fallback so `getById()` still resolves an aggregate
      // that was decorated but not listed in `aggregates`.
      resolveAggregate: (topic) => this.aggregates.resolve(topic) ?? resolveAggregate(topic),
    });
    this.notificationLog = new NotificationLog(
      this.persistence,
      options.notificationLog?.sectionSize ?? 10,
    );
  }

  lead(follower: Follower): this {
    this.followers.add(follower);
    return this;
  }

  async save(...aggregates: Aggregate<any>[]): Promise<Recording[]> {
    return this.saveWithOptions(aggregates, {});
  }

  /**
   * Commits aggregates with an optional idempotency key.
   *
   * A retried request (client disconnect, double form submit, at-least-once queue) resends the
   * same command; with the same `commitId` it returns the rows the first attempt stored instead
   * of appending duplicates.
   */
  async saveWithOptions(
    aggregates: readonly Aggregate<any>[],
    options: SaveOptions,
  ): Promise<Recording[]> {
    for (const aggregate of aggregates) {
      if (aggregate.currentVersion < aggregate.initialVersion) {
        throw new IllegalStateError(
          `Aggregate "${aggregate.id}" has no events; create it through Aggregate.create() or a factory method`,
        );
      }
    }

    // Peek, do not drain: if `record` fails, the caller still holds the pending events and can
    // retry instead of silently saving nothing on the next call.
    const events = aggregates.flatMap((aggregate) => aggregate.pendingEvents);
    if (events.length === 0) {
      return [];
    }

    // Validate snapshot wiring *before* committing, so a configuration mistake cannot leave
    // events durable while `save()` throws.
    this.assertSnapshotConfiguration(aggregates);

    const previousMax = await this.previousMaxNotificationId();
    const result = await this.record(events, {
      ...(options.commitId !== undefined ? { commitId: options.commitId } : {}),
    });
    // The events are committed now; only then is it safe to drop them from the aggregate.
    for (const aggregate of aggregates) {
      aggregate.clearPending();
    }
    await this.takeSnapshots(aggregates);
    await this.publish(result.recordings, previousMax);
    return result.recordings;
  }

  async saveEvents(events: readonly DomainEvent[]): Promise<Recording[]> {
    if (events.length === 0) {
      return [];
    }
    const previousMax = await this.previousMaxNotificationId();
    const result = await this.record(events);
    await this.publish(result.recordings, previousMax);
    return result.recordings;
  }

  async record(
    events: readonly DomainEvent[],
    options?: { readonly tracking?: Tracking; readonly commitId?: string },
  ): Promise<PutResult> {
    return this.events.put(events, options);
  }

  /**
   * Fails fast when an aggregate opts into snapshots without the required pieces.
   *
   * Called before the commit so a wiring mistake never leaves events durable while `save()`
   * reports an error.
   */
  protected assertSnapshotConfiguration(aggregates: readonly Aggregate<any>[]): void {
    for (const aggregate of aggregates) {
      const ctor = aggregate.constructor as AggregateConstructor<any, any>;
      if (!ctor.snapshotEvery || ctor.snapshotEvery <= 0) {
        continue;
      }
      if (!ctor.fromSnapshot) {
        throw new ConfigurationError(
          `Aggregate "${ctor.name}" defines snapshotEvery but not fromSnapshot`,
        );
      }
      if (!ctor.topic) {
        throw new ConfigurationError(
          `Aggregate "${ctor.name}" must define a static topic to take snapshots`,
        );
      }
      if (!isSnapshotAggregate(ctor)) {
        throw new ConfigurationError(
          `Aggregate "${ctor.name}" must extend SnapshotAggregate to take snapshots`,
        );
      }
    }
  }

  /**
   * Persists snapshots after the events committed.
   *
   * Snapshots are derived data: a failure here must not turn a successful save into an
   * error, because the events are already durable.
   */
  async takeSnapshots(aggregates: readonly Aggregate<any>[]): Promise<void> {
    for (const aggregate of aggregates) {
      const ctor = aggregate.constructor as AggregateConstructor<any, any>;
      const interval = ctor.snapshotEvery;
      if (!interval || interval <= 0) {
        continue;
      }
      if (aggregate.currentVersion % interval !== 0) {
        continue;
      }
      if (!isSnapshotAggregate(ctor)) {
        continue;
      }

      const snapshotable = aggregate as unknown as {
        toSnapshot: () => unknown;
      };
      const topic = ctor.topic;
      if (topic === undefined) {
        continue;
      }

      try {
        const stored = await this.mapper.toStoredSnapshot({
          originatorId: aggregate.id,
          originatorVersion: aggregate.currentVersion,
          topic,
          schemaVersion: ctor.snapshotSchemaVersion ?? 1,
          state: snapshotable.toSnapshot(),
          ...(aggregate.modifiedAt !== undefined ? { timestamp: aggregate.modifiedAt } : {}),
        });
        await this.persistence.appendSnapshots([stored]);
      } catch (error) {
        this.onError?.(error);
      }
    }
  }

  async close(): Promise<void> {
    await this.persistence.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  protected async previousMaxNotificationId(): Promise<number> {
    return this.followers.size > 0 ? this.persistence.maxNotificationId() : 0;
  }

  protected async publish(
    recordings: readonly Recording[],
    previousMaxNotificationId: number,
  ): Promise<void> {
    if (recordings.length === 0 || this.followers.size === 0) {
      return;
    }

    const event: RecordingEvent = {
      leaderName: this.name,
      recordings,
      previousMaxNotificationId,
    };

    for (const follower of this.followers) {
      try {
        follower.receiveRecordingEvent(event);
      } catch (error) {
        this.onError?.(error);
      }
    }
  }
}
