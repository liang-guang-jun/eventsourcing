import {
  AggregateNotFoundError,
  ProcessApplication,
  on,
  type DomainEvent,
  type ProcessingContext,
} from "eventsourcing";
import { AccountOpened, AuditLog, MoneyDeposited, MoneyWithdrawn, type AuditEntry } from "./domain";

/**
 * A process application that maintains an event-sourced audit log.
 *
 * Its output events and its tracking position are committed in the same
 * transaction by the library.
 */
export class Audit extends ProcessApplication {
  @on(AccountOpened)
  async whenOpened(
    event: DomainEvent<{ owner: string; balanceCents: number }>,
    context: ProcessingContext,
  ): Promise<void> {
    await this.append(
      {
        kind: "opened",
        accountId: event.meta.originatorId,
        amountCents: event.data.balanceCents,
        owner: event.data.owner,
        at: event.meta.timestamp.toISOString(),
      },
      context,
    );
  }

  @on(MoneyDeposited)
  async whenDeposited(
    event: DomainEvent<{ amountCents: number }>,
    context: ProcessingContext,
  ): Promise<void> {
    await this.append(
      {
        kind: "deposited",
        accountId: event.meta.originatorId,
        amountCents: event.data.amountCents,
        at: event.meta.timestamp.toISOString(),
      },
      context,
    );
  }

  @on(MoneyWithdrawn)
  async whenWithdrawn(
    event: DomainEvent<{ amountCents: number }>,
    context: ProcessingContext,
  ): Promise<void> {
    await this.append(
      {
        kind: "withdrawn",
        accountId: event.meta.originatorId,
        amountCents: event.data.amountCents,
        at: event.meta.timestamp.toISOString(),
      },
      context,
    );
  }

  /**
   * Every recorded entry, oldest first.
   *
   * The audit log starts on the first event it processes, so "no log yet" is an empty result
   * rather than an error.
   */
  async entries(): Promise<AuditEntry[]> {
    try {
      const log = await this.repository.get(AuditLog, "audit");
      // A copy: callers sort/reverse for display, and the aggregate's state stays untouched.
      return [...log.entries];
    } catch (error) {
      if (error instanceof AggregateNotFoundError) {
        return [];
      }
      throw error;
    }
  }

  private async append(entry: AuditEntry, context: ProcessingContext): Promise<void> {
    let log: AuditLog;
    try {
      log = await this.repository.get(AuditLog, "audit");
    } catch (error) {
      if (!(error instanceof AggregateNotFoundError)) {
        throw error;
      }
      log = AuditLog.create({}, { id: "audit" });
    }

    log.record(entry);
    context.collect(log);
  }
}
