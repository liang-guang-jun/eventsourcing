import { IllegalStateError } from "../domain/errors.js";
import type { DomainEvent } from "../domain/types.js";
import type { Mapper } from "./mapper.js";
import type {
  AppendOptions,
  Persistence,
  ReadOptions,
  Recording,
  TrackingResult,
} from "./types.js";

export interface PutResult {
  readonly recordings: Recording[];
  readonly tracking: TrackingResult;
}

export class EventStore {
  constructor(
    readonly mapper: Mapper,
    readonly persistence: Persistence,
  ) {}

  async put(events: readonly DomainEvent[], options?: AppendOptions): Promise<PutResult> {
    const storedEvents = await Promise.all(events.map((event) => this.mapper.toStoredEvent(event)));
    const result = await this.persistence.append(storedEvents, options);

    if (
      result.notificationIds.length !== 0 &&
      result.notificationIds.length !== storedEvents.length
    ) {
      throw new IllegalStateError(
        `Recorder returned ${result.notificationIds.length} notification ids for ${storedEvents.length} events`,
      );
    }

    const recordings = events.map((domainEvent, index) => ({
      domainEvent,
      notification: {
        ...storedEvents[index]!,
        id: result.notificationIds[index]!,
      },
    }));

    return { recordings, tracking: result.tracking };
  }

  async *get(streamId: string, options?: ReadOptions): AsyncIterable<DomainEvent> {
    const storedEvents = await this.persistence.read(streamId, options);
    for (const storedEvent of storedEvents) {
      yield await this.mapper.toDomainEvent(storedEvent);
    }
  }
}
