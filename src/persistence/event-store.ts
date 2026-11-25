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

/** How many events to fetch per round trip when replaying a stream. */
const REPLAY_PAGE_SIZE = 500;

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

  /**
   * Replays a stream lazily.
   *
   * Ascending reads are paged by `originator_version`, so a long stream never has to fit in
   * memory. Descending reads keep the single-query behaviour because `ReadOptions` only
   * supports a lower bound (`gt`), not an upper one for paging backwards.
   */
  async *get(streamId: string, options: ReadOptions = {}): AsyncIterable<DomainEvent> {
    if (options.desc) {
      const storedEvents = await this.persistence.read(streamId, options);
      for (const storedEvent of storedEvents) {
        yield await this.mapper.toDomainEvent(storedEvent);
      }
      return;
    }

    const limit = options.limit;
    let yielded = 0;
    let gt = options.gt;

    while (limit === undefined || yielded < limit) {
      const pageLimit =
        limit === undefined ? REPLAY_PAGE_SIZE : Math.min(REPLAY_PAGE_SIZE, limit - yielded);
      if (pageLimit <= 0) {
        return;
      }

      const storedEvents = await this.persistence.read(streamId, {
        ...options,
        ...(gt !== undefined ? { gt } : {}),
        limit: pageLimit,
      });
      if (storedEvents.length === 0) {
        return;
      }

      for (const storedEvent of storedEvents) {
        yield await this.mapper.toDomainEvent(storedEvent);
        yielded += 1;
      }

      if (storedEvents.length < pageLimit) {
        return;
      }
      gt = storedEvents[storedEvents.length - 1]!.originatorVersion;
    }
  }
}
