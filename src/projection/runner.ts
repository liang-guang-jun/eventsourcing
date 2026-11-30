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
  /** The source log's persistence; used for append wakeups when available. */
  readonly persistence?: Persistence;
  /** Optional custom wakeup source, for example an Application subscription. */
  readonly subscribe?: (listener: () => void) => Promise<() => void> | (() => void);
}

export interface ProjectionFailure {
  readonly projectionName: string;
  readonly notificationId: number;
  /** Consecutive failures for this notification. */
  readonly attempts: number;
}

export interface ProjectionProcessedInfo {
  readonly projectionName: string;
  readonly notificationId: number;
  readonly batchSize: number;
  readonly transactionSize: number;
  readonly durationMs: number;
}

/** What to do with a notification whose handler keeps failing. */
export type PoisonDecision = "retry" | "skip" | "stop";

export interface ProjectionRunnerOptions<TSchema = any> {
  readonly source: ProjectionSource;
  /**
   * Read-model store. Optional when `source` is an `Application`/`Follower`, whose persistence
   * is used; pass it explicitly only when tracking/read models live in another namespace or
   * database.
   */
  readonly persistence?: Persistence<TSchema>;
  readonly startFrom?: ProjectionStart;
  readonly pollIntervalMs?: number;
  readonly batchSize?: number;
  /**
   * Process up to this many notifications in one transaction.
   *
   * Defaults to 1. A failed batch falls back to one transaction per notification, so poison
   * handling keeps its per-notification semantics. Use larger values only for DB-only handlers.
   */
  readonly batchTransactionSize?: number;
  readonly topics?: readonly string[];
  readonly signal?: AbortSignal;
  readonly onError?: (error: unknown, projectionName: string) => void;
  readonly onProcessed?: (info: ProjectionProcessedInfo) => void;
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

type ProcessAction = "advance" | "retry" | "stop";

interface ProcessResult {
  readonly position: number;
  readonly attempts: number;
  readonly action: ProcessAction;
}

export class ProjectionRunner<TSchema = any> {
  private readonly projection: Projection;
  private readonly options: ProjectionRunnerOptions<TSchema>;
  private readonly persistence: Persistence<TSchema>;
  private readonly controller = new AbortController();
  private readonly signal: AbortSignal;
  private readonly waiters = new WaiterSet();
  private loopPromise: Promise<void> | undefined;
  private unsubscribe: (() => void) | undefined;
  private dirty = false;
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

    try {
      await this.subscribeToSource();
      const start = await this.resolveStart();
      this.loopPromise = this.runLoop(start);
    } catch (error) {
      this.started = false;
      throw error;
    }
  }

  async stop(): Promise<void> {
    this.controller.abort();
    this.waiters.notify();
    await this.loopPromise;
    this.unsubscribe?.();
    this.unsubscribe = undefined;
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
      // Wake on our own commit or a source append; the timeout catches another process.
      await this.waiters.wait(Math.min(250, remaining));
    }
  }

  /** How far the projection is behind the source's notification log. */
  async lag(): Promise<number> {
    const [max, current] = await Promise.all([
      this.options.source.notificationLog.maxNotificationId(),
      this.persistence.maxTrackingId(this.projection.name),
    ]);
    return Math.max(0, max - (current ?? 0));
  }

  private async subscribeToSource(): Promise<void> {
    const wake = (): void => {
      this.dirty = true;
      this.waiters.notify();
    };
    try {
      if (this.options.source.subscribe !== undefined) {
        this.unsubscribe = await this.options.source.subscribe(wake);
        return;
      }
      const subscribe = this.options.source.persistence?.subscribe;
      if (subscribe !== undefined) {
        this.unsubscribe = await subscribe.call(this.options.source.persistence, wake);
      }
    } catch (error) {
      this.options.onError?.(error, this.projection.name);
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
    const transactionSize = Math.max(1, Math.floor(this.options.batchTransactionSize ?? 1));
    const pollIntervalMs = this.options.pollIntervalMs ?? 500;
    const topics = this.options.topics ?? this.projection.topics;
    const maxAttempts = this.options.maxAttempts;

    outer: while (!this.signal.aborted) {
      this.dirty = false;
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
        await this.waitForWork(pollIntervalMs);
        continue;
      }

      if (notifications.length === 0) {
        await this.waitForWork(pollIntervalMs);
        continue;
      }

      for (let index = 0; index < notifications.length; index += transactionSize) {
        const chunk = notifications.slice(index, index + transactionSize);

        if (transactionSize > 1 && chunk.length > 1) {
          if (await this.tryProcessBatch(chunk)) {
            position = chunk[chunk.length - 1]!.id + 1;
            attempts = 0;
            this.waiters.notify();
            continue;
          }
        }

        for (const notification of chunk) {
          const result = await this.processOne(notification, attempts, maxAttempts, pollIntervalMs);
          position = result.position;
          attempts = result.attempts;
          if (result.action === "retry") {
            continue outer;
          }
          if (result.action === "stop") {
            break outer;
          }
        }
      }
    }
  }

  private async tryProcessBatch(notifications: readonly Notification[]): Promise<boolean> {
    const last = notifications[notifications.length - 1]!;
    const tracking = {
      applicationName: this.projection.name,
      notificationId: last.id,
    };
    const startedAt = Date.now();

    try {
      await this.persistence.transaction(async (tx) => {
        const advanced = await tx.recordTracking(tracking);
        if (!advanced) {
          return;
        }
        for (const notification of notifications) {
          const event = await this.options.source.mapper.toDomainEvent(notification);
          await this.projection.processEvent(event, {
            tracking: {
              applicationName: this.projection.name,
              notificationId: notification.id,
            },
            tx,
          });
        }
      });
      this.reportProcessed(last.id, notifications.length, notifications.length, startedAt);
      return true;
    } catch {
      if (this.signal.aborted) {
        return true;
      }
      // Fall back to the per-notification path so poison handling stays reproducible.
      return false;
    }
  }

  private async processOne(
    notification: Notification,
    attempts: number,
    maxAttempts: number | undefined,
    pollIntervalMs: number,
  ): Promise<ProcessResult> {
    const tracking = {
      applicationName: this.projection.name,
      notificationId: notification.id,
    };
    const startedAt = Date.now();

    try {
      await this.persistence.transaction(async (tx) => {
        const advanced = await tx.recordTracking(tracking);
        if (!advanced) {
          return;
        }
        const event = await this.options.source.mapper.toDomainEvent(notification);
        await this.projection.processEvent(event, { tracking, tx });
      });
      this.reportProcessed(notification.id, 1, 1, startedAt);
      this.waiters.notify();
      return { position: notification.id + 1, attempts: 0, action: "advance" };
    } catch (error) {
      if (this.signal.aborted) {
        return { position: notification.id, attempts, action: "stop" };
      }

      const nextAttempts = attempts + 1;
      this.options.onError?.(error, this.projection.name);

      const decision = this.options.onPoison
        ? await this.options.onPoison(error, {
            projectionName: this.projection.name,
            notificationId: notification.id,
            attempts: nextAttempts,
          })
        : "retry";

      if (decision === "skip") {
        try {
          // Advance tracking without running the handler. The event is intentionally lost
          // from this read model; callers should record it in their own dead-letter store.
          await this.persistence.transaction(async (tx) => {
            await tx.recordTracking(tracking);
          });
          this.waiters.notify();
          return { position: notification.id + 1, attempts: 0, action: "advance" };
        } catch (skipError) {
          this.options.onError?.(skipError, this.projection.name);
          await delay(pollIntervalMs, this.signal);
          return { position: notification.id, attempts: nextAttempts, action: "retry" };
        }
      }

      if (decision === "stop" || (maxAttempts !== undefined && nextAttempts >= maxAttempts)) {
        return { position: notification.id, attempts: nextAttempts, action: "stop" };
      }

      await delay(pollIntervalMs, this.signal);
      return { position: notification.id, attempts: nextAttempts, action: "retry" };
    }
  }

  private async waitForWork(pollIntervalMs: number): Promise<void> {
    if (this.dirty) {
      this.dirty = false;
      return;
    }
    await this.waiters.wait(pollIntervalMs);
    this.dirty = false;
  }

  private reportProcessed(
    notificationId: number,
    batchSize: number,
    transactionSize: number,
    startedAt: number,
  ): void {
    try {
      this.options.onProcessed?.({
        projectionName: this.projection.name,
        notificationId,
        batchSize,
        transactionSize,
        durationMs: Date.now() - startedAt,
      });
    } catch (error) {
      this.options.onError?.(error, this.projection.name);
    }
  }
}
