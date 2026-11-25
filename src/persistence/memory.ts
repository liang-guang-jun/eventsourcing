import { ConcurrencyError } from "../domain/errors.js";
import type { Persistence } from "./types.js";
import type {
  AppendOptions,
  Notification,
  NotificationOptions,
  ReadOptions,
  StoredEvent,
  Tracking,
  TrackingResult,
  Tx,
} from "./types.js";

export class MemoryPersistence implements Persistence {
  private readonly streams = new Map<string, StoredEvent[]>();
  private readonly snapshotStreams = new Map<string, Map<number, StoredEvent>>();
  private readonly notificationList: Notification[] = [];
  private readonly tracking = new Map<string, number>();
  /** Commit id -> the notification ids the first attempt produced. */
  private readonly commits = new Map<string, number[]>();
  private nextNotificationId = 1;

  async append(
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    return this.appendInternal(events, options);
  }

  /** @internal */
  async appendInternal(
    events: readonly StoredEvent[],
    options?: AppendOptions,
  ): Promise<{ notificationIds: number[]; tracking: TrackingResult }> {
    const tracking = options?.tracking;
    if (tracking) {
      const current = this.tracking.get(tracking.applicationName);
      if (current !== undefined && current >= tracking.notificationId) {
        return { notificationIds: [], tracking: "already-processed" };
      }
    }

    // A retried commit returns the rows the first attempt stored, without appending again.
    const commitId = options?.commitId;
    if (commitId !== undefined) {
      const recorded = this.commits.get(commitId);
      if (recorded !== undefined) {
        return {
          notificationIds: [...recorded],
          tracking: tracking ? "recorded" : "not-applicable",
        };
      }
    }

    this.validateEvents(events);

    const notificationIds: number[] = [];
    for (const event of events) {
      const id = this.nextNotificationId;
      this.nextNotificationId += 1;
      notificationIds.push(id);

      const stream = this.streams.get(event.originatorId) ?? [];
      stream.push(event);
      this.streams.set(event.originatorId, stream);
      this.notificationList.push({ ...event, id });
    }

    if (commitId !== undefined) {
      this.commits.set(commitId, notificationIds);
    }

    if (tracking) {
      this.tracking.set(tracking.applicationName, tracking.notificationId);
    }

    return {
      notificationIds,
      tracking: tracking ? "recorded" : "not-applicable",
    };
  }

  async read(streamId: string, options: ReadOptions = {}): Promise<StoredEvent[]> {
    return selectFromStream(this.streams.get(streamId) ?? [], options);
  }

  async notifications(options: NotificationOptions): Promise<Notification[]> {
    const start = options.start ?? 1;
    const inclusive = options.inclusiveOfStart ?? true;
    const topics = options.topics ? new Set(options.topics) : undefined;

    return this.notificationList
      .filter((notification) => {
        if (inclusive ? notification.id < start : notification.id <= start) {
          return false;
        }
        if (options.stop !== undefined && notification.id > options.stop) {
          return false;
        }
        if (topics && !topics.has(notification.topic)) {
          return false;
        }
        return true;
      })
      .sort((a, b) => a.id - b.id)
      .slice(0, options.limit);
  }

  async maxNotificationId(): Promise<number> {
    return this.nextNotificationId - 1;
  }

  async maxTrackingId(applicationName: string): Promise<number | null> {
    return this.tracking.get(applicationName) ?? null;
  }

  async appendSnapshots(events: readonly StoredEvent[]): Promise<void> {
    for (const event of events) {
      let stream = this.snapshotStreams.get(event.originatorId);
      if (!stream) {
        stream = new Map();
        this.snapshotStreams.set(event.originatorId, stream);
      }
      stream.set(event.originatorVersion, event);
    }
  }

  async readSnapshots(streamId: string, options: ReadOptions = {}): Promise<StoredEvent[]> {
    const stream = [...(this.snapshotStreams.get(streamId)?.values() ?? [])];
    return selectFromStream(stream, options);
  }

  async transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
    const backup = this.backup();
    try {
      return await fn({
        recordTracking: async (tracking) => this.recordTracking(tracking),
        append: (events, options) => this.appendInternal(events, options),
      });
    } catch (error) {
      this.restore(backup);
      throw error;
    }
  }

  async close(): Promise<void> {
    // Nothing to close.
  }

  /** @internal */
  async recordTracking(tracking: Tracking): Promise<boolean> {
    const current = this.tracking.get(tracking.applicationName);
    if (current !== undefined && current >= tracking.notificationId) {
      return false;
    }
    this.tracking.set(tracking.applicationName, tracking.notificationId);
    return true;
  }

  private validateEvents(events: readonly StoredEvent[]): void {
    const pending = new Map<string, number>();
    for (const event of events) {
      const lastVersion =
        pending.get(event.originatorId) ??
        this.streams.get(event.originatorId)?.at(-1)?.originatorVersion;

      if (lastVersion === undefined) {
        if (event.originatorVersion < 0) {
          throw new ConcurrencyError(event.originatorId, event.originatorVersion);
        }
      } else if (event.originatorVersion !== lastVersion + 1) {
        throw new ConcurrencyError(event.originatorId, event.originatorVersion);
      }

      pending.set(event.originatorId, event.originatorVersion);
    }
  }

  private backup(): {
    streams: Map<string, StoredEvent[]>;
    snapshotStreams: Map<string, Map<number, StoredEvent>>;
    notificationList: Notification[];
    tracking: Map<string, number>;
    nextNotificationId: number;
  } {
    return {
      streams: new Map([...this.streams].map(([id, events]) => [id, [...events]])),
      snapshotStreams: new Map(
        [...this.snapshotStreams].map(([id, snapshots]) => [id, new Map(snapshots)]),
      ),
      notificationList: [...this.notificationList],
      tracking: new Map(this.tracking),
      nextNotificationId: this.nextNotificationId,
    };
  }

  private restore(backup: ReturnType<MemoryPersistence["backup"]>): void {
    this.streams.clear();
    for (const [id, events] of backup.streams) {
      this.streams.set(id, events);
    }
    this.snapshotStreams.clear();
    for (const [id, snapshots] of backup.snapshotStreams) {
      this.snapshotStreams.set(id, snapshots);
    }
    this.notificationList.length = 0;
    this.notificationList.push(...backup.notificationList);
    this.tracking.clear();
    for (const [name, id] of backup.tracking) {
      this.tracking.set(name, id);
    }
    this.nextNotificationId = backup.nextNotificationId;
  }
}

function selectFromStream(events: readonly StoredEvent[], options: ReadOptions): StoredEvent[] {
  let selected = events.filter((event) => {
    if (options.gt !== undefined && event.originatorVersion <= options.gt) {
      return false;
    }
    if (options.lte !== undefined && event.originatorVersion > options.lte) {
      return false;
    }
    return true;
  });

  selected = [...selected].sort((a, b) => a.originatorVersion - b.originatorVersion);
  if (options.desc) {
    selected.reverse();
  }
  if (options.limit !== undefined) {
    selected = selected.slice(0, options.limit);
  }
  return selected;
}
