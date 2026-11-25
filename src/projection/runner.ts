import type { NotificationLog } from "../application/notification-log.js";
import { ConfigurationError, IllegalStateError, WaitTimeoutError } from "../domain/errors.js";
import type { Mapper } from "../persistence/mapper.js";
import type { Notification, Persistence } from "../persistence/types.js";
import { delay } from "../util/delay.js";
import { WaiterSet } from "../util/waiters.js";
import type { Projection } from "./projection.js";

export type ProjectionStart = "beginning" | "now" | number;

export interface ProjectionSource {
  readonly notificationLog: NotificationLog;
  readonly mapper: Mapper;
  /** The leader's persistence, which is also where the tracking row lives by default. */
  readonly persistence?: Persistence;
}

export interface ProjectionFailure {
  readonly projectionName: string;
  readonly notificationId: number;
  /** Consecutive failures for this notification. */
  readonly attempts: number;
}

/** What to do with a notification whose handler keeps failing. */
export type PoisonDecision = "retry" | "skip" | "stop";

export interface ProjectionRunnerOptions<TSchema = any> {
  readonly source: ProjectionSource;
  /**
   * Read-model store. Optional when `source` is an `Application`/`Follower`, whose persistence
   * is used; pass it explicitly only when the view lives in a different database.
   */
  readonly persistence?: Persistence<TSchema>;
  readonly startFrom?: ProjectionStart;
  readonly pollIntervalMs?: number;
  readonly batchSize?: number;
  readonly topics?: readonly string[];
  readonly signal?: AbortSignal;
  readonly onError?: (error: unknown, projectionName: string) => void;
  /**
   * Called on every handler failure. Return `skip` to advance tracking past a permanently bad
   * notification, `stop` to end the loop, or `retry` to try again after `pollIntervalMs`.
   *
   * Without it the runner retries forever, which is the historical behaviour.
   */
  readonly onPoison?: (
    error: unknown,
    failure: ProjectionFailure,
  ) => PoisonDecision | Promise<PoisonDecision>;
  /** Optional cap for consecutive `retry` outcomes. */
  readonly maxAttempts?: number;
}

export class ProjectionRunner<TSchema = any> {
  private readonly projection: Projection;
  private readonly options: ProjectionRunnerOptions<TSchema>;
  private readonly persistence: Persistence<TSchema>;
  private readonly controller = new AbortController();
  private readonly signal: AbortSignal;
  private readonly waiters = new WaiterSet();
  private loopPromise: Promise<void> | undefined;
  private started = false;

  constructor(projection: Projection, options: ProjectionRunnerOptions<TSchema>) {
    this.projection = projection;
    this.options = options;

    // The tracking row normally lives next to the source's events; a separate read-model
    // database only needs `persistence` when the caller says so explicitly.
    const persistence = options.persistence ?? options.source.persistence;
    if (persistence === undefined) {
      throw new ConfigurationError(
        `Projection "${projection.name}" needs a persistence for its tracking rows: pass ` +
          "`persistence` explicitly when the source does not expose one",
      );
    }
    this.persistence = persistence;

    this.signal = options.signal
      ? AbortSignal.any([options.signal, this.controller.signal])
      : this.controller.signal;
  }

  async start(): Promise<void> {
    if (this.started) {
      throw new IllegalStateError(`Projection runner "${this.projection.name}" already started`);
    }
    this.started = true;

    const start = await this.resolveStart();
    this.loopPromise = this.runLoop(start);
  }

  async stop(): Promise<void> {
    this.controller.abort();
    this.waiters.notify();
    await this.loopPromise;
    this.started = false;
  }

  async waitFor(notificationId: number, timeoutMs = 5000): Promise<void> {
    const startedAt = Date.now();
    for (;;) {
      // No tracking row yet means "nothing processed", i.e. position 0.
      const current = (await this.persistence.maxTrackingId(this.projection.name)) ?? 0;
      if (current >= notificationId) {
        return;
      }
      const remaining = timeoutMs - (Date.now() - startedAt);
      if (remaining <= 0) {
        throw new WaitTimeoutError(this.projection.name, notificationId, current);
      }
      // Wake on our own commit; the timeout catches progress from another process.
      await this.waiters.wait(Math.min(250, remaining));
    }
  }

  private async resolveStart(): Promise<number> {
    const current = await this.persistence.maxTrackingId(this.projection.name);
    if (current !== null) {
      return current + 1;
    }

    switch (this.options.startFrom ?? "beginning") {
      case "beginning":
        return 1;
      case "now":
        return (await this.options.source.notificationLog.maxNotificationId()) + 1;
      default:
        return this.options.startFrom as number;
    }
  }

  private async runLoop(start: number): Promise<void> {
    let position = start;
    let attempts = 0;
    const batchSize = this.options.batchSize ?? 100;
    const pollIntervalMs = this.options.pollIntervalMs ?? 500;
    const topics = this.options.topics ?? this.projection.topics;
    const maxAttempts = this.options.maxAttempts;

    outer: while (!this.signal.aborted) {
      let notifications: Notification[];
      try {
        notifications = await this.options.source.notificationLog.select({
          start: position,
          limit: batchSize,
          ...(topics !== undefined ? { topics } : {}),
        });
      } catch (error) {
        if (this.signal.aborted) {
          break;
        }
        this.options.onError?.(error, this.projection.name);
        await delay(pollIntervalMs, this.signal);
        continue;
      }

      if (notifications.length === 0) {
        await delay(pollIntervalMs, this.signal);
        continue;
      }

      for (const notification of notifications) {
        const tracking = {
          applicationName: this.projection.name,
          notificationId: notification.id,
        };

        try {
          await this.persistence.transaction(async (tx) => {
            const advanced = await tx.recordTracking(tracking);
            if (!advanced) {
              return;
            }
            const event = await this.options.source.mapper.toDomainEvent(notification);
            await this.projection.processEvent(event, { tracking, tx });
          });
          position = notification.id + 1;
          attempts = 0;
          this.waiters.notify();
        } catch (error) {
          if (this.signal.aborted) {
            break outer;
          }

          attempts += 1;
          this.options.onError?.(error, this.projection.name);

          const decision = this.options.onPoison
            ? await this.options.onPoison(error, {
                projectionName: this.projection.name,
                notificationId: notification.id,
                attempts,
              })
            : "retry";

          if (decision === "skip") {
            try {
              // Advance tracking without running the handler. The event is intentionally lost
              // from this read model; callers should record it in their own dead-letter store.
              await this.persistence.transaction(async (tx) => {
                await tx.recordTracking(tracking);
              });
              position = notification.id + 1;
              attempts = 0;
              this.waiters.notify();
              continue;
            } catch (skipError) {
              this.options.onError?.(skipError, this.projection.name);
              await delay(pollIntervalMs, this.signal);
              continue outer;
            }
          }

          if (decision === "stop" || (maxAttempts !== undefined && attempts >= maxAttempts)) {
            return;
          }

          await delay(pollIntervalMs, this.signal);
          continue outer;
        }
      }
    }
  }
}
