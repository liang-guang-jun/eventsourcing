import { prepareAggregate } from "../domain/aggregate-decorator.js";
import { resolveAggregate as resolveRegisteredAggregate } from "../domain/aggregate-registry.js";
import type { Aggregate, AggregateConstructor } from "../domain/aggregate.js";
import {
  AggregateNotFoundError,
  AggregateTopicError,
  ConfigurationError,
  UpcastError,
} from "../domain/errors.js";
import { aggregateTopicOf } from "../domain/metadata.js";
import { isSnapshotAggregate } from "../domain/snapshot-aggregate.js";
import type { DomainEvent } from "../domain/types.js";
import { EventStore } from "../persistence/event-store.js";
import type { Mapper } from "../persistence/mapper.js";
import type { Persistence, ReadOptions } from "../persistence/types.js";

export interface RepositoryOptions {
  readonly persistence: Persistence;
  readonly mapper: Mapper;
  readonly resolveAggregate?: (topic: string) => AggregateConstructor<any, any> | undefined;
}

export class Repository {
  private readonly events: EventStore;
  private readonly resolveAggregate: (topic: string) => AggregateConstructor<any, any> | undefined;

  constructor(private readonly options: RepositoryOptions) {
    this.events = new EventStore(options.mapper, options.persistence);
    this.resolveAggregate = options.resolveAggregate ?? resolveRegisteredAggregate;
  }

  async get<T extends Aggregate<any>, TId extends string>(
    ctor: AggregateConstructor<T, TId>,
    streamId: TId,
    options?: { readonly version?: number },
  ): Promise<T>;
  async get<T extends Aggregate<any> = Aggregate>(
    streamId: string,
    options?: { readonly version?: number },
  ): Promise<T>;
  async get<T extends Aggregate<any>>(
    first: AggregateConstructor<T, any> | string,
    second?: string | { readonly version?: number },
    third?: { readonly version?: number },
  ): Promise<T> {
    if (typeof first === "string") {
      const options = (second as { readonly version?: number } | undefined) ?? {};
      const ctor = await this.resolveById(first, options.version);
      return this.load(ctor as AggregateConstructor<T, any>, first, options);
    }

    return this.load(first, second as string, third ?? {});
  }

  async getById<T extends Aggregate<any> = Aggregate>(
    streamId: string,
    options: { readonly version?: number } = {},
  ): Promise<T> {
    const ctor = await this.resolveById(streamId, options.version);
    return this.load(ctor as AggregateConstructor<T, any>, streamId, options);
  }

  async exists(ctor: AggregateConstructor<any, any>, streamId: string): Promise<boolean> {
    prepareAggregate(ctor);
    return this.hasStream(streamId);
  }

  async existsById(streamId: string): Promise<boolean> {
    return this.hasStream(streamId);
  }

  /** Existence is a single-row probe; it never hydrates the aggregate. */
  private async hasStream(streamId: string): Promise<boolean> {
    const snapshots = await this.options.persistence.readSnapshots(streamId, { limit: 1 });
    if (snapshots.length > 0) {
      return true;
    }
    const events = await this.options.persistence.read(streamId, { limit: 1 });
    return events.length > 0;
  }

  private async load<T extends Aggregate<any>>(
    ctor: AggregateConstructor<T, any>,
    streamId: string,
    options: { readonly version?: number },
  ): Promise<T> {
    prepareAggregate(ctor);
    const targetVersion = options.version;
    const expectedTopic = aggregateTopicOf(ctor);

    const snapshots =
      ctor.fromSnapshot && isSnapshotAggregate(ctor)
        ? await this.options.persistence.readSnapshots(
            streamId,
            targetVersion === undefined
              ? { desc: true, limit: 1 }
              : { lte: targetVersion, desc: true, limit: 1 },
          )
        : [];

    let aggregate: T | undefined;
    let gt: number | undefined;

    if (snapshots[0]) {
      if (snapshots[0].topic !== expectedTopic) {
        throw new AggregateTopicError(streamId, expectedTopic, snapshots[0].topic);
      }
      const snapshot = await this.options.mapper.fromStoredSnapshot(snapshots[0]);
      const targetSnapshotVersion = ctor.snapshotSchemaVersion ?? 1;
      let state = snapshot.state;
      if (snapshot.schemaVersion < targetSnapshotVersion) {
        if (!ctor.upcastSnapshot) {
          throw new UpcastError(
            ctor.topic ?? streamId,
            snapshot.schemaVersion,
            snapshot.schemaVersion + 1,
          );
        }
        state = ctor.upcastSnapshot(state, snapshot.schemaVersion);
      } else if (snapshot.schemaVersion > targetSnapshotVersion) {
        throw new ConfigurationError(
          `Snapshot for "${streamId}" is at schema version ${snapshot.schemaVersion} but ` +
            `aggregate "${ctor.name}" only understands ${targetSnapshotVersion}`,
        );
      }
      aggregate = ctor.fromSnapshot!(streamId as any, snapshot.version, state, snapshot.timestamp);
      gt = snapshot.version;
    }

    const events: DomainEvent[] = [];
    const readOptions: ReadOptions = {
      ...(gt !== undefined ? { gt } : {}),
      ...(targetVersion !== undefined ? { lte: targetVersion } : {}),
    };
    for await (const event of this.events.get(streamId, readOptions)) {
      events.push(event);
    }

    if (!aggregate) {
      if (events.length === 0) {
        throw new AggregateNotFoundError(streamId, targetVersion);
      }
      const streamTopic = events[0]!.meta.originatorTopic;
      if (streamTopic !== undefined && streamTopic !== expectedTopic) {
        throw new AggregateTopicError(streamId, expectedTopic, streamTopic);
      }
      const rehydrated = new ctor(streamId as any);
      for (const event of events) {
        rehydrated.apply(event);
      }
      rehydrated.clearPending();
      return rehydrated;
    }

    for (const event of events) {
      aggregate.apply(event);
    }
    return aggregate;
  }

  private async resolveById(
    streamId: string,
    version?: number,
  ): Promise<AggregateConstructor<any, any>> {
    const snapshots = await this.options.persistence.readSnapshots(
      streamId,
      version === undefined ? { desc: true, limit: 1 } : { lte: version, desc: true, limit: 1 },
    );

    let topic = snapshots[0]?.topic;

    if (!topic) {
      const stored = await this.options.persistence.read(
        streamId,
        version === undefined ? { limit: 1 } : { lte: version, limit: 1 },
      );
      if (stored.length === 0) {
        throw new AggregateNotFoundError(streamId, version);
      }
      const event = await this.options.mapper.toDomainEvent(stored[0]!);
      topic = event.meta.originatorTopic;
    }

    if (!topic) {
      throw new AggregateTopicError(streamId);
    }

    const ctor = this.resolveAggregate(topic);
    if (!ctor) {
      throw new AggregateTopicError(streamId);
    }
    return ctor;
  }
}
