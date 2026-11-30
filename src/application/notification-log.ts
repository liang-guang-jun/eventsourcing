import type {
  Notification,
  NotificationMaxOptions,
  NotificationOptions,
  Persistence,
} from "../persistence/types.js";

export interface Section {
  readonly id: string | null;
  readonly items: Notification[];
  readonly nextId: string | null;
}

/**
 * A local notification log backed by the application's recorder.
 */
export class NotificationLog {
  constructor(
    private readonly persistence: Persistence,
    readonly sectionSize = 10,
  ) {}

  select(options: NotificationOptions): Promise<Notification[]> {
    return this.persistence.notifications(options);
  }

  maxNotificationId(options?: NotificationMaxOptions): Promise<number> {
    return this.persistence.maxNotificationId(options);
  }

  async section(requestedSectionId: string): Promise<Section> {
    const [firstPart, lastPart] = requestedSectionId.split(",");
    const first = Number(firstPart);
    const last = Number(lastPart);
    const start = Math.max(1, Number.isFinite(first) ? first : 1);
    const limit = Math.min(
      Math.max(0, (Number.isFinite(last) ? last : start + this.sectionSize - 1) - start + 1),
      this.sectionSize,
    );

    const items = await this.select({ start, limit });
    if (items.length === 0) {
      return { id: null, items: [], nextId: null };
    }

    const actualLast = items[items.length - 1]!.id;
    const actualId = `${items[0]!.id},${actualLast}`;
    const nextId = items.length === limit ? `${actualLast + 1},${actualLast + limit}` : null;

    return { id: actualId, items, nextId };
  }
}
