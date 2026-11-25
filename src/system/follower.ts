import { AsyncLocalStorage } from "node:async_hooks";
import type { Aggregate } from "../domain/aggregate.js";
import type { DomainEvent } from "../domain/types.js";
import { ConfigurationError, IllegalStateError, WaitTimeoutError } from "../domain/errors.js";
import { Application, type ApplicationOptions } from "../application/application.js";
import { type NotificationLog } from "../application/notification-log.js";
import { ProcessingContextImpl, type ProcessingContext } from "../application/processing.js";
import type { Mapper } from "../persistence/mapper.js";
import type { Recording, Tracking } from "../persistence/types.js";
import { AsyncMutex } from "../util/async-mutex.js";
import { WaiterSet } from "../util/waiters.js";
import type { RecordingEvent } from "./types.js";

export interface FollowerOptions extends ApplicationOptions {
  readonly followTopics?: readonly string[];
  readonly batchSize?: number;
  readonly trackingNameFor?: (leaderName: string) => string;
}

export interface FollowerLink {
  readonly name: string;
  readonly log: NotificationLog;
  readonly mapper?: Mapper;
}

interface ReaderLink {
  readonly name: string;
  readonly log: NotificationLog;
  readonly mapper: Mapper;
}

/**
 * An application that consumes another application's notification log.
 */
export abstract class Follower extends Application {
  readonly followTopics: readonly string[] | undefined;
  readonly batchSize: number;

  private readonly readers = new Map<string, ReaderLink>();
  private readonly pendingLeaders = new Set<string>();
  private readonly waiters = new WaiterSet();
  private readonly processingLock = new AsyncMutex();
  private readonly trackingNameFor: (leaderName: string) => string;
  private readonly inPolicy = new AsyncLocalStorage<true>();
  private draining = false;

  constructor(options: FollowerOptions) {
    super(options);
    this.followTopics = options.followTopics;
    this.batchSize = options.batchSize ?? 100;
    this.trackingNameFor =
      options.trackingNameFor ?? ((leaderName) => `${this.name}:${leaderName}`);
  }

  follow(link: FollowerLink): this {
    this.readers.set(link.name, {
      name: link.name,
      log: link.log,
      mapper: link.mapper ?? this.mapper,
    });
    return this;
  }

  trackingName(leaderName: string): string {
    return this.trackingNameFor(leaderName);
  }

  /**
   * Blocks until this follower has processed everything up to `notificationId`.
   *
   * Mirrors `ProjectionRunner.waitFor`, reading the *persisted* tracking position, so it is a
   * real read-your-writes boundary: after it resolves, the follower's own writes are visible.
   *
   * @param leaderName which leader's log to wait on. Defaults to the only followed leader.
   */
  async waitFor(
    notificationId: number,
    options: { readonly timeoutMs?: number; readonly leaderName?: string } = {},
  ): Promise<void> {
    const leaderName = options.leaderName ?? this.onlyReaderName();
    const trackingName = this.trackingName(leaderName);
    const timeoutMs = options.timeoutMs ?? 5_000;
    const startedAt = Date.now();

    for (;;) {
      // A missing tracking row means "nothing processed yet", i.e. position 0 — not unknown.
      const current = (await this.persistence.maxTrackingId(trackingName)) ?? 0;
      if (current >= notificationId) {
        return;
      }
      const remaining = timeoutMs - (Date.now() - startedAt);
      if (remaining <= 0) {
        throw new WaitTimeoutError(trackingName, notificationId, current);
      }
      // `processEvent` wakes us after a commit; the timeout catches another process.
      await this.waiters.wait(Math.min(250, remaining));
    }
  }

  /** Resolves the single followed leader, or fails loudly when the choice is ambiguous. */
  private onlyReaderName(): string {
    const names = [...this.readers.keys()];
    if (names.length === 1) {
      return names[0]!;
    }
    if (names.length === 0) {
      throw new ConfigurationError(
        `Application "${this.name}" follows no leader; pass \`leaderName\` or call follow() first`,
      );
    }
    throw new ConfigurationError(
      `Application "${this.name}" follows ${names.length} leaders; pass \`leaderName\` to waitFor()`,
    );
  }

  async pullAndProcess(
    leaderName: string,
    options: { readonly start?: number; readonly stop?: number } = {},
  ): Promise<void> {
    const link = this.readers.get(leaderName);
    if (!link) {
      throw new ConfigurationError(`Application "${this.name}" does not follow "${leaderName}"`);
    }

    const trackingName = this.trackingName(leaderName);
    let start = options.start ?? ((await this.persistence.maxTrackingId(trackingName)) ?? 0) + 1;
    const stop = options.stop;

    for (;;) {
      const notifications = await link.log.select({
        start,
        limit: this.batchSize,
        ...(stop !== undefined ? { stop } : {}),
        ...(this.followTopics !== undefined ? { topics: this.followTopics } : {}),
      });

      if (notifications.length === 0) {
        break;
      }

      for (const notification of notifications) {
        const event = await link.mapper.toDomainEvent(notification);
        await this.processEvent(event, {
          applicationName: trackingName,
          notificationId: notification.id,
        });
        start = notification.id + 1;
      }

      if (notifications.length < this.batchSize) {
        break;
      }
    }
  }

  receiveRecordingEvent(event: RecordingEvent): void {
    // Coalesce to a dirty leader: always re-read from the persisted tracking position, so a
    // slow follower cannot grow an unbounded in-memory inbox and missed events are pulled too.
    this.pendingLeaders.add(event.leaderName);
    this.scheduleDrain();
  }

  override async save(...aggregates: Aggregate<any>[]): Promise<Recording[]> {
    if (this.inPolicy.getStore()) {
      throw new IllegalStateError(
        "Do not call save() inside a policy. Use ctx.collect(aggregate) or ctx.emit(event).",
      );
    }
    return super.save(...aggregates);
  }

  override async saveEvents(events: readonly DomainEvent[]): Promise<Recording[]> {
    if (this.inPolicy.getStore()) {
      throw new IllegalStateError("Do not call saveEvents() inside a policy. Use ctx.emit(event).");
    }
    return super.saveEvents(events);
  }

  protected abstract policy(event: DomainEvent, context: ProcessingContext): Promise<void> | void;

  protected async processEvent(event: DomainEvent, tracking: Tracking): Promise<void> {
    await this.processingLock.run(async () => {
      const current = await this.persistence.maxTrackingId(tracking.applicationName);
      if (current !== null && current >= tracking.notificationId) {
        return;
      }

      const context = new ProcessingContextImpl(tracking);
      await this.inPolicy.run(true, () => this.policy(event, context));

      this.assertSnapshotConfiguration([...context.aggregates.values()]);

      const domainEvents = context.drainEvents();
      const storedEvents = await Promise.all(
        domainEvents.map((domainEvent) => this.mapper.toStoredEvent(domainEvent)),
      );

      const outcome = await this.persistence.transaction(async (tx) => {
        const appendResult = await tx.append(storedEvents, { tracking });
        if (appendResult.tracking === "already-processed") {
          return { alreadyProcessed: true, recordings: [] as Recording[] };
        }
        if (appendResult.notificationIds.length !== storedEvents.length) {
          throw new IllegalStateError(
            `Recorder returned ${appendResult.notificationIds.length} notification ids for ${storedEvents.length} events`,
          );
        }
        // Read-model rows / outbox writes registered by the policy commit with the events and
        // the tracking position, or roll back together.
        await context.runHooks(tx);
        const recordings = domainEvents.map((domainEvent, index) => ({
          domainEvent,
          notification: { ...storedEvents[index]!, id: appendResult.notificationIds[index]! },
        }));
        return { alreadyProcessed: false, recordings };
      });

      this.waiters.notify();
      if (outcome.alreadyProcessed) {
        return;
      }

      await this.takeSnapshots([...context.aggregates.values()]);
      await this.publish(outcome.recordings);
    });
  }

  private scheduleDrain(): void {
    if (this.draining) {
      return;
    }
    this.draining = true;
    void this.drainInbox();
  }

  private async drainInbox(): Promise<void> {
    try {
      while (this.pendingLeaders.size > 0) {
        const [leaderName] = this.pendingLeaders;
        this.pendingLeaders.delete(leaderName!);
        try {
          await this.pullAndProcess(leaderName!);
        } catch (error) {
          this.onError?.(error);
        }
      }
    } finally {
      this.draining = false;
      if (this.pendingLeaders.size > 0) {
        this.scheduleDrain();
      }
    }
  }
}
