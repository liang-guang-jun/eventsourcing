import {
  aggregate,
  defineEvent,
  event,
  Aggregate,
  AggregateState,
  DomainInvariantError,
  SnapshotAggregate,
  TopicRegistry,
} from "eventsourcing";

export const AccountOpened = defineEvent<{
  owner: string;
  balanceCents: number;
}>("ledger.AccountOpened");

export const MoneyDeposited = defineEvent<{ amountCents: number }>("ledger.MoneyDeposited");

export const MoneyWithdrawn = defineEvent<{ amountCents: number }>("ledger.MoneyWithdrawn");

export const AuditLogCreated = defineEvent<Record<string, never>>("audit.LogCreated");

export interface AuditEntry {
  kind: "opened" | "deposited" | "withdrawn";
  accountId: string;
  amountCents: number;
  owner?: string;
  /**
   * When the audited fact happened, taken from the source event's metadata.
   *
   * It travels **inside** the payload on purpose: a timestamp read from a clock while the
   * projector runs would be recomputed on every replay, so two replays of the same stream
   * could disagree. Keeping it in the event makes the audit log self-describing.
   */
  at: string;
}

export const AuditEntryRecorded = defineEvent<AuditEntry>("audit.EntryRecorded");

export const topics = new TopicRegistry([
  AccountOpened,
  MoneyDeposited,
  MoneyWithdrawn,
  AuditLogCreated,
  AuditEntryRecorded,
]);

export class InsufficientFundsError extends DomainInvariantError {
  override readonly code = "INSUFFICIENT_FUNDS";

  constructor(
    readonly balanceCents: number,
    readonly requestedCents: number,
  ) {
    super(
      `Insufficient funds: balance is ${balanceCents} cents, requested ${requestedCents} cents`,
    );
  }
}

function assertPositiveCents(amountCents: number): void {
  if (!Number.isSafeInteger(amountCents) || amountCents <= 0) {
    throw new DomainInvariantError("Amount must be a positive integer number of cents");
  }
}

/**
 * The account's data. Fields only — behaviour and rules live on the aggregate.
 *
 * A class rather than an interface, because the framework needs a runtime constructor to
 * snapshot and restore it; `@aggregate({ state })` is that anchor.
 */
class AccountState extends AggregateState {
  owner = "";
  balanceCents = 0;
}

@aggregate({ topic: "ledger.Account", created: "open", state: AccountState })
export class Account extends SnapshotAggregate<AccountState> {
  static readonly snapshotEvery = 3;

  @event(AccountOpened)
  open(payload: { owner: string; balanceCents: number }): void {
    const trimmedOwner = payload.owner.trim();
    if (!trimmedOwner) {
      throw new DomainInvariantError("Owner is required");
    }
    if (!Number.isSafeInteger(payload.balanceCents) || payload.balanceCents < 0) {
      throw new DomainInvariantError("Initial balance must be a non-negative integer of cents");
    }
    this.state.owner = trimmedOwner;
    this.state.balanceCents = payload.balanceCents;
  }

  @event({ type: MoneyDeposited, fields: ["amountCents"] })
  deposit(amountCents: number): void {
    assertPositiveCents(amountCents);
    this.state.balanceCents += amountCents;
  }

  @event({ type: MoneyWithdrawn, fields: ["amountCents"] })
  withdraw(amountCents: number): void {
    assertPositiveCents(amountCents);
    if (amountCents > this.state.balanceCents) {
      throw new InsufficientFundsError(this.state.balanceCents, amountCents);
    }
    this.state.balanceCents -= amountCents;
  }

  /** Cross-event rule: no event may ever leave the account in debt. */
  protected override assertValid(): void {
    if (this.state.balanceCents < 0) {
      throw new DomainInvariantError(`Balance must not be negative (${this.state.balanceCents})`);
    }
  }
}

@aggregate({ topic: "audit.Log", created: "open" })
export class AuditLog extends Aggregate {
  entries: AuditEntry[] = [];

  @event(AuditLogCreated)
  open(): void {
    this.entries = [];
  }

  @event({ type: AuditEntryRecorded, fields: ["entry"] })
  record(entry: AuditEntry): void {
    // Everything this state needs is in the payload: nothing is read from a clock here, so a
    // replay rebuilds exactly the same entries.
    this.entries.push(entry);
  }
}
