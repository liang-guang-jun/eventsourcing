/**
 * Base class for the **data** of a snapshot aggregate.
 *
 * It carries fields and nothing else — no business methods, no validation. Behaviour and
 * invariants stay on the aggregate class, where the domain logic is read and reviewed.
 *
 * Using a *class* (not an `interface`) is what removes the duplication: TypeScript erases
 * generic type arguments, so `SnapshotAggregate<AccountState>` alone tells the runtime
 * nothing. A class is both a type *and* a value, so `static readonly stateClass = AccountState`
 * hands the constructor to the framework, which instantiates it and copies plain data in and out.
 *
 * ```ts
 * class AccountState extends AggregateState {
 *   owner = "";
 *   balanceCents = 0;
 * }
 *
 * @aggregate({ topic: "bank.Account", created: "open" })
 * class Account extends SnapshotAggregate<AccountState> {
 *   static readonly stateClass = AccountState;
 *   @event(Deposited)
 *   deposit(payload: { amountCents: number }): void {
 *     if (payload.amountCents <= 0) throw new DomainInvariantError("Amount must be positive");
 *     this.state.balanceCents += payload.amountCents;
 *   }
 *
 *   protected override assertValid(): void {
 *     if (this.state.balanceCents < 0) throw new DomainInvariantError("Negative balance");
 *   }
 * }
 * ```
 *
 * Snapshotting needs no `captureState()` / `restoreState()`: the base class copies the
 * state's own properties, so a snapshot is exactly the declared fields and a restored
 * instance is a real `AccountState` again.
 */
export abstract class AggregateState {
  /**
   * Framework hook: copies own enumerable data into `target`.
   *
   * Only plain data is copied — never methods — which is exactly what a snapshot stores.
   */
  static hydrate<T extends AggregateState>(target: T, data: Record<string, unknown>): T {
    Object.assign(target, data);
    return target;
  }

  /** Framework hook: a plain-object view of the state, suitable for a snapshot. */
  static extract(state: AggregateState): Record<string, unknown> {
    return { ...state };
  }
}

/** Constructor shape the framework needs from a state class. */
export type AggregateStateConstructor<TState extends AggregateState = AggregateState> = {
  new (): TState;
};

/** Narrows a value to a state class that exposes the framework hooks. */
export function isAggregateStateClass(value: unknown): value is AggregateStateConstructor & {
  extract(state: AggregateState): Record<string, unknown>;
} {
  return (
    typeof value === "function" && typeof (value as { extract?: unknown }).extract === "function"
  );
}
