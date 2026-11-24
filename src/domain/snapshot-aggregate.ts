import { Aggregate, type AggregateConstructor } from "./aggregate.js";
import {
  AggregateState,
  isAggregateStateClass,
  type AggregateStateConstructor,
} from "./aggregate-state.js";
import { ConfigurationError } from "./errors.js";

/**
 * Base class for aggregates that keep their data in an {@link AggregateState} class.
 *
 * The split is deliberate:
 *
 * - the **state** declares the fields (and nothing else);
 * - the **aggregate** owns every command, invariant and transition.
 *
 * Declaring the state class once is enough: the aggregate no longer redeclares its fields and
 * no longer writes `captureState()` / `restoreState()`.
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
 *   static readonly snapshotEvery = 100;
 *
 *   @event(Withdrawn)
 *   withdraw(payload: { amountCents: number }): void {
 *     if (payload.amountCents > this.state.balanceCents) {
 *       throw new InsufficientFundsError(...);       // rule lives here
 *     }
 *     this.state.balanceCents -= payload.amountCents;
 *   }
 *
 *   protected override assertValid(): void { /* cross-event rule *\/ }
 * }
 * ```
 *
 * Snapshots serialize `{ ...state }` (plain data only) and restore into a **real**
 * `AccountState` instance.
 *
 * The state class is declared once, as `static readonly stateClass`. Generic parameters are
 * erased at runtime, so this static property is the anchor the framework uses to construct it.
 */
export const SNAPSHOT_AGGREGATE = Symbol.for("eventsourcing.snapshot.aggregate");

/** True for `SnapshotAggregate` and its subclasses, across package copies. */
export function isSnapshotAggregate(ctor: object): boolean {
  return (ctor as Record<symbol, unknown>)[SNAPSHOT_AGGREGATE] === true;
}

export abstract class SnapshotAggregate<
  TState extends AggregateState = AggregateState,
> extends Aggregate {
  /** The aggregate's data. Fields only; behaviour belongs to the aggregate. */
  readonly state: TState;

  constructor(id: string) {
    super(id);
    this.state = SnapshotAggregate.createState<TState>(this.constructor);
  }

  /** Serializes this aggregate's state. Called by the framework, never by user code. */
  toSnapshot(): Record<string, unknown> {
    this.assertValid();
    return AggregateState.extract(this.state);
  }

  /**
   * Rebuilds a concrete subclass instance from a snapshot.
   *
   * Declared on the base class so `Aggregate.create()` and `repository.get()` keep the
   * concrete aggregate type; subclasses do not redeclare it.
   */
  static fromSnapshot<TSelf extends SnapshotAggregate<AggregateState>>(
    this: new (id: string) => TSelf,
    id: string,
    version: number,
    state: unknown,
    timestamp: Date,
  ): TSelf {
    if (state === null || typeof state !== "object") {
      throw new ConfigurationError(
        `Snapshot for "${this.name}/${id}" is not an object; expected the state's fields`,
      );
    }

    const aggregate = new this(id);
    AggregateState.hydrate(aggregate.state, state as Record<string, unknown>);
    // A snapshot is data from storage: validate it before trusting it.
    aggregate.assertValid();
    aggregate.hydrateMeta(version, timestamp);
    return aggregate;
  }

  /**
   * Applies an event and re-checks the aggregate's invariants.
   *
   * `Aggregate.apply()` dispatches the handler; this override is what makes `assertValid()`
   * run for **every** event, including replay.
   */
  override apply(event: Parameters<Aggregate["apply"]>[0]): void {
    super.apply(event);
    this.assertValid();
  }

  /**
   * Validates the state after every applied event, including during replay.
   *
   * Override it on the aggregate for rules that must hold for *every* reachable state, as
   * opposed to per-command rules inside the command methods. Throwing makes the offending
   * event unappliable, which keeps a corrupt stream from loading quietly.
   */
  protected assertValid(): void {
    // Valid by default: aggregates with cross-event rules override this.
  }

  /**
   * Resolves the declared state class and instantiates it.
   *
   * `static readonly stateClass` is the runtime anchor; without it the framework cannot know
   * which class to build, so this fails with an actionable message rather than guessing.
   */
  private static createState<TState extends AggregateState>(ctor: object): TState {
    const name = (ctor as { name?: string }).name ?? "<anonymous>";
    const declared = (ctor as { stateClass?: AggregateStateConstructor }).stateClass;

    if (declared === undefined) {
      throw new ConfigurationError(
        `Aggregate "${name}" extends SnapshotAggregate but declares no state class; ` +
          "add `static readonly stateClass = AccountState`",
      );
    }
    if (!isAggregateStateClass(declared)) {
      throw new ConfigurationError(`State class for "${name}" must extend AggregateState`);
    }

    const state = new declared();
    if (!(state instanceof AggregateState)) {
      throw new ConfigurationError(`State class for "${name}" must extend AggregateState`);
    }
    return state as TState;
  }
}

/** Narrows a constructor to one that supports snapshots. */
export type SnapshotAggregateConstructor<
  TState extends AggregateState,
  T extends SnapshotAggregate<TState>,
> = AggregateConstructor<T> & {
  readonly snapshotEvery: number;
};

// Static properties are inherited through the constructor's prototype chain, so every
// SnapshotAggregate subclass is recognised without a per-class opt-in.
Object.defineProperty(SnapshotAggregate, SNAPSHOT_AGGREGATE, { value: true });
