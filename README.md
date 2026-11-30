# eventsourcing

Event sourcing for TypeScript with async-first SQLite and PostgreSQL persistence.

This library is a TypeScript take on the ideas in Python's
[`eventsourcing`](https://github.com/pyeventsourcing/eventsourcing) package:

- event-sourced aggregates with optimistic concurrency
- an application notification log backed by the same transaction as the events
- repositories, snapshots, and schema upcasting
- process applications with idempotent tracking
- projections and a single-process system runner
- SQLite and PostgreSQL adapters behind one configuration-driven API

The domain layer is plain TypeScript. The SQL implementation uses
[Kysely](https://kysely.dev/) as a type-safe SQL layer, so switching databases is
a configuration change rather than a rewrite.

## Status

This is an early `0.1.0` implementation focused on correctness and a small
surface area. The included Next.js example exercises the full stack. See
[Limitations](#limitations) before using it in production.

The declarative layer is implemented with one canonical style: `@aggregate({ topic, created })`,
`@event(EventType)`, explicit `defineEvent` topics, `originatorTopic`, repository resolution by
id, `initialVersion`, `createId`, branded string ids, and `SnapshotAggregate` with a static
`stateClass`.

## One way to declare things

The public surface is intentionally narrow. Use these forms and avoid introducing parallel
ones in your own code:

| Concern             | The only supported form                                             |
| ------------------- | ------------------------------------------------------------------- |
| Event type          | `defineEvent<T>(topic, { schema?, upcast?, schemaVersion? })`       |
| Aggregate           | `@aggregate({ topic, created, initialVersion?, createId? })`        |
| Command / projector | `@event(EventType)` with a single object payload                    |
| Snapshot            | `SnapshotAggregate<TState>` + `static readonly stateClass`          |
| Snapshot evolution  | `static readonly snapshotSchemaVersion` + `static upcastSnapshot()` |
| Policy / read model | `@on(EventType)` on `ProcessApplication` or `Projection`            |
| System              | `System({ pipes, projections })` + `runner.getProjection()`         |
| Typed persistence   | `createPersistence<TSchema>(...)` + `Persistence<TSchema>`          |

Removed in favour of the forms above: `defineCreatedEvent`, `AggregateCreated`, generated
topics (`@event("Name")`, bare `@event`), positional `fields`, `@aggregate({ state })`, and
`TopicRegistry.upcast(...)`. Topics are always explicit strings.

## Install

```bash
npm install eventsourcing kysely
# SQLite:
npm install @libsql/client @libsql/kysely-libsql
# PostgreSQL:
npm install pg
```

`pg` and the libsql packages are optional peer dependencies. Adapters are loaded
lazily, so a SQLite-only app does not need `pg` installed (and vice versa).

## Quickstart

```ts
import {
  Aggregate,
  Application,
  aggregate,
  createPersistence,
  defineEvent,
  event,
} from "eventsourcing";

const Opened = defineEvent<{ owner: string }>("bank.AccountOpened");
const Deposited = defineEvent<{ amountCents: number }>("bank.MoneyDeposited");

@aggregate({ topic: "bank.Account", created: "open" })
class Account extends Aggregate {
  owner = "";
  balanceCents = 0;

  @event(Opened)
  open(payload: { owner: string }): void {
    this.owner = payload.owner;
  }

  @event(Deposited)
  deposit(payload: { amountCents: number }): void {
    this.balanceCents += payload.amountCents;
  }
}

const persistence = await createPersistence({
  dialect: "sqlite",
  url: "file:./data/app.db",
});

const app = new Application({
  name: "Accounts",
  persistence,
  // `aggregates` is enough: every `@event` type is registered automatically.
  aggregates: [Account],
});

const account = Account.create({ owner: "Alice" });
await app.save(account);

account.deposit({ amountCents: 10_000 });
await app.save(account);

const loaded = await app.repository.get(Account, account.id);
console.log(loaded.balanceCents); // 10000
```

There is exactly one way to declare a persistable aggregate:

- `@aggregate({ topic, created })` supplies the stable aggregate topic and the created method.
- `@event(EventType)` marks each command; its body is the projector and runs on trigger and replay.
- Event types always come from `defineEvent(...)`, so the persisted topic is explicit.

Switch to PostgreSQL by changing the persistence configuration:

```ts
const persistence = await createPersistence({
  dialect: "postgres",
  connectionString: process.env.DATABASE_URL,
  schema: "bank",
});
```

## Core model

The library uses two ordered sequences and one transactional join:

```
aggregate stream: (originator_id, originator_version) -> <prefix>stored_events
notification log: every stored event also gets a notification_id
tracking:         (application_name, notification_id) written with output events
```

- The unique key `(originator_id, originator_version)` provides optimistic
  concurrency. A duplicate insert becomes `ConcurrencyError`.
- `notification_id` is the global position used by followers and projections.
- `tracking` is a single row per consumer, advanced with an upsert. Replaying a
  notification is a no-op.

### Aggregates

- Subclass `Aggregate` (or `SnapshotAggregate<TState>`) with a constructor that accepts only
  the aggregate id.
- Create instances through `Aggregate.create(data, { id? })`. Do not trigger events from the
  constructor.
- Declare commands with `@event(EventType)`. The method body is the projector: it applies the
  event immediately and runs again on replay. Handler errors leave the aggregate at its
  previous version and do not queue the event.
- `@on(EventType)` is for consumers outside aggregates (`ProcessApplication` / `Projection`).
  Aggregates use `@event` instead.
- Extend `SnapshotAggregate<TState>` and set `static readonly stateClass` + `static readonly
snapshotEvery` to enable snapshots. There is no second snapshot hook to implement.

### Declarative aggregates (`@aggregate` / `@event`)

```ts
const Registered = defineEvent<{ name: string }>("dogs.Registered");
const TrickAdded = defineEvent<{ trick: string }>("dogs.TrickAdded");

@aggregate({ topic: "dogs.Dog", created: "register" })
class Dog extends Aggregate {
  name = "";
  tricks: string[] = [];

  @event(Registered)
  register(payload: { name: string }): void {
    this.name = payload.name;
  }

  @event(TrickAdded)
  addTrick(payload: { trick: string }): void {
    this.tricks.push(payload.trick);
  }
}

const dog = Dog.create({ name: "Fido" });
dog.addTrick({ trick: "roll over" });
await app.save(dog);

const loaded = await app.repository.get(Dog, dog.id);
```

Rules and behavior:

- `@aggregate({ topic })` is required. The topic is persisted, so never derive it from a
  class name, method name, or file path.
- Every command takes a single object payload. It becomes `event.data`; there is no implicit
  positional-argument mapping.
- The decorated method body is the projector. It runs when the event is triggered and again
  when the stream is replayed. Keep it deterministic and free of external I/O.
- `@aggregate({ created: "register" })` makes `Dog.create(data, { id })` invoke that method.
  The created method must trigger exactly one event.
- The first event of every stream stores `meta.originatorTopic`, so `repository.get(id)` /
  `getById(id)` can resolve the aggregate class **when it is listed in
  `ApplicationOptions.aggregates`**. `get(AggregateClass, id)` always works.
- Decoration does not write to a process-wide registry. `registerAggregate` exists as an
  explicit opt-in for tooling and tests.
- `initialVersion` and `createId` are options on `@aggregate`.
- A subclass static method named `create` shadows `Aggregate.create`; rename custom factories
  or call the base static method explicitly.
- Snapshots use `SnapshotAggregate<TState>`; see [Snapshots](#snapshots).

### Snapshots

```ts
class AccountState extends AggregateState {
  owner = "";
  balanceCents = 0;
}

@aggregate({ topic: "bank.Account", created: "open" })
class Account extends SnapshotAggregate<AccountState> {
  static readonly stateClass = AccountState;
  static readonly snapshotEvery = 100;

  @event(Deposited)
  deposit(payload: { amountCents: number }): void {
    this.state.balanceCents += payload.amountCents;
  }

  protected override assertValid(): void {
    if (this.state.balanceCents < 0) throw new DomainInvariantError("Negative balance");
  }
}
```

- The state class declares fields only; behaviour and invariants stay on the aggregate.
- `stateClass` is the single runtime anchor. There is no `@aggregate({ state })` option.
- `assertValid()` runs after every applied event, including replay and snapshot restore.
- Snapshots are written after the events commit; a snapshot failure is reported through
  `onError` and never turns a committed save into a failure.
- Evolve snapshot payloads with `static readonly snapshotSchemaVersion` and
  `static upcastSnapshot(data, fromVersion)`. The upcaster must migrate the whole chain to the
  current version; a missing upcaster surfaces as `UpcastError`, and a snapshot newer than the
  code as `ConfigurationError`.

```ts
@aggregate({ topic: "bank.Account", created: "open" })
class Account extends SnapshotAggregate<AccountState> {
  static readonly stateClass = AccountState;
  static readonly snapshotSchemaVersion = 2;

  static upcastSnapshot(data: unknown): unknown {
    const old = data as { owner: string; balance: number };
    return { owner: old.owner, balanceCents: old.balance };
  }
}
```

### Applications

`Application` owns an event store, a repository, and a notification log.

```ts
const recordings = await app.save(account);
const loaded = await app.repository.get(Account, account.id, { version: 3 });
const notifications = await app.notificationLog.select({ limit: 50 });
```

`save()` writes all pending events from all supplied aggregates in one
transaction. Snapshots are taken after the events commit.

Replay is streamed: `EventStore.get()` pages by `originator_version` and `Repository.load()`
applies events as they arrive, so a long stream does not have to fit in memory. `append()`
batches writes, and `appendSnapshots()` batches upserts.

### Process applications

```ts
import { ProcessApplication, on, type DomainEvent, type ProcessingContext } from "eventsourcing";

class Audit extends ProcessApplication {
  @on(Deposited)
  async whenDeposited(event: DomainEvent<{ amountCents: number }>, context: ProcessingContext) {
    // Load or create your own aggregate, collect it, and the library writes
    // its events and the tracking position in one transaction.
    context.collect(auditLog);

    // Read-model rows or an outbox commit in that same transaction. Keep this DB-only:
    // it runs while the transaction is open, after the policy has finished I/O.
    context.atomically(async (tx) => {
      await sql`INSERT INTO audit_index (account_id) VALUES (${event.meta.originatorId})`.execute(
        tx.db!,
      );
    });
  }
}
```

`context.atomically()` hooks are ordered and run after the output events are appended. If a
hook throws, the tracking position, output events, and hook writes all roll back together.

`Follower` consumes another application's notification log. `ProcessApplication`
is a `Follower` that also notifies downstream applications. `System` wires a DAG
of applications:

```ts
import { SingleThreadedRunner, System } from "eventsourcing";

// Classes: the runner needs a factory.
const system = new System({ pipes: [[Ledger, Audit, Reporting]] });
const runner = new SingleThreadedRunner(system, {
  createApplication: (ctor) => new ctor({ name: ctor.name, persistence }),
  pollIntervalMs: 250,
});

// Or instances, when the process already owns them: no factory at all.
// Projections are first-class system nodes; the runner starts and stops them.
const balances = new Balances();
const instances = new System({
  pipes: [[ledger, audit, reporting]],
  projections: [{ projection: balances, source: ledger, startFrom: "beginning" }],
});
const runner2 = new SingleThreadedRunner(instances, { pollIntervalMs: 250 });

await runner.start();
await runner2.start();

// Both wait for the *persisted* tracking position, so it is a real
// read-your-writes boundary.
await audit.waitFor(notificationId, { timeoutMs: 5_000 });
await runner2.getProjection(balances).waitFor(notificationId, 5_000);
```

Leaders notify followers in-process after commit; a notification coalesces to “this leader
has new data” and the follower re-reads from its persisted tracking position, so a slow
follower cannot grow an unbounded inbox and missed ranges are pulled too. Polling is the
fallback for restart recovery and cross-process progress.

At startup the runner rejects duplicate application names, projection names, and tracking
positions: those values are persisted keys, so sharing one silently merges two consumers.

### Projections

A `Projection` is a non-event-sourced read model. Handlers receive a `Tx` that
can write to the same database transaction as the tracking position:

```ts
class Balances extends Projection {
  @on(Deposited)
  async whenDeposited(event: DomainEvent<{ amountCents: number }>, context: ProjectionContext) {
    const db = context.tx.db; // Kysely transaction for SQL adapters
    // update a read-model table
  }
}

// Standalone use is still available when you do not run a System.
const runner = new ProjectionRunner(new Balances(), {
  source: app,
  // `persistence` is inferred from the source; pass it for a separate tracking/read-model
  // namespace or database.
  persistence: searchPersistence,
  startFrom: "beginning",
  // Woken by the source's append notification; this is only the fallback poll.
  pollIntervalMs: 250,
  // DB-only handlers can commit several notifications per transaction.
  batchTransactionSize: 25,
});
await runner.start();
```

`batchTransactionSize` defaults to `1`. A failed batch falls back to per-notification
processing so `onPoison` still sees individual events. Use larger values only for
handlers that do no external I/O.

Declaring it in `SystemOptions.projections` instead makes the projection start and stop with
the runner, and `runner.getProjection(balances)` returns the live runner for `waitFor()`.

A permanently bad notification must not stall every later event. `onPoison` receives the
failure and the attempt count and can `retry`, `skip` (advance tracking without running the
handler), or `stop`. `maxAttempts` caps consecutive retries:

```ts
const runner = new ProjectionRunner(new Balances(), {
  source: app,
  onPoison: (error, failure) =>
    isBadData(error) ? "skip" : failure.attempts >= 600 ? "stop" : "retry",
});
```

Skipping loses the event for that read model; record it in your own dead-letter store.

If the read model lives in a different database, pass `persistence` explicitly and
make handlers idempotent: delivery is at-least-once. Type the read model once and
`persistence.db` needs no cast:

```ts
interface BalancesSchema {
  balances: { account_id: string; balance_cents: number };
}

const persistence = await createPersistence<BalancesSchema>({
  dialect: "sqlite",
  url: "file:./data/app.db",
});

await sql<BalanceRow>`SELECT * FROM balances`.execute(persistence.db!);
```

## Serialization and evolution

Events are stored as `topic` + encoded `state`. The default `JsonTranscoder`
supports JSON values plus `Date` and `bigint`. UUIDs and decimals should be
stored as strings.

Each event type has a stable topic string and a schema version. Validation and upcasting are
declared on the type itself; `TopicRegistry` only maps topics back to types.

```ts
const Deposited = defineEvent<{ amountCents: number; currency: string }>("bank.MoneyDeposited", {
  schemaVersion: 2,
  // Checked before an event is written and again after upcasting on read.
  schema: (data) => typeof (data as { amountCents?: unknown }).amountCents === "number",
  // Contiguous chain: each step migrates exactly one version.
  upcast: [
    { fromVersion: 1, toVersion: 2, upcast: (data) => ({ ...(data as object), currency: "USD" }) },
  ],
});
```

A failed `schema` throws `EventValidationError`. A non-contiguous chain is rejected at
definition time, not on the first replay.

Never derive a topic from a class name or file path.

## Configuration

```ts
interface PersistenceConfig {
  dialect: 'sqlite' | 'postgres';
  // SQLite
  url?: string;
  tablePrefix?: string;
  busyTimeoutMs?: number;
  journalMode?: 'WAL' | 'DELETE' | ...;
  // PostgreSQL
  connectionString?: string;
  host?: string;
  port?: number;
  user?: string;
  password?: string;
  database?: string;
  schema?: string;
  pool?: PoolConfig;
  advisoryLock?: boolean;
  lockTimeoutMs?: number;
  // Both
  createTables?: boolean;
}
```

`createTables` defaults to `true` for development. For production, pass `createTables: false`
and run `await persistence.ensureSchema?.()` yourself (SQL adapters implement it) or manage
the tables with your migration tool. `createPersistence<TSchema>()` types `persistence.db` as
`Kysely<TSchema>` for read-model queries.

### Application options worth knowing

```ts
const app = new Application({
  persistence,
  aggregates: [Account], // topics are derived from these
  clock: () => now, // one injectable clock for all event timestamps
});

await app.saveWithOptions([account], { commitId: requestId }); // idempotent commit
```

| Option                               | Why                                                                          |
| ------------------------------------ | ---------------------------------------------------------------------------- |
| `aggregates`                         | Derives the topic registry; no parallel `topics` list to keep in sync.       |
| `clock`                              | Deterministic tests and business-time; feeds both envelopes and the mapper.  |
| `saveWithOptions(..., { commitId })` | A retried request returns the original rows instead of appending duplicates. |
| `persistence: Persistence<TSchema>`  | Read-model queries need no `as Kysely<...>` cast.                            |

Errors are typed and every framework error exposes a stable `.code`, so a transport layer can
map them without matching strings:

| Error                                      | Meaning                               | Typical status |
| ------------------------------------------ | ------------------------------------- | -------------- |
| `DomainInvariantError` (+ `isDomainError`) | The business refuses the command      | 409 / 422      |
| `ConfigurationError`                       | Contradictory or incomplete wiring    | 500            |
| `IllegalStateError`                        | Call made in a forbidden state        | 500            |
| `ConcurrencyError`                         | Two writers raced on one stream       | 409            |
| `EventValidationError`                     | An event payload failed its schema    | 500            |
| `WaitTimeoutError`                         | Tracking position not reached in time | 503 / 504      |

## Persistence host and namespaces

A process with several bounded contexts should share one connection but keep one
event-store namespace per context:

```ts
const host = await createPersistenceHost({ dialect: "postgres", connectionString });

const catalog = await host.persistence("catalog_");
const chat = await host.persistence("chat_");

// catalog_* and chat_* have independent notification ids, tracking rows, and advisory locks.
await catalog.append(events);
await chat.append(otherEvents);

await host.close(); // closes the shared pool; namespace close() is non-owning
```

`persistence.subscribe(listener)` wakes projections after a commit. Memory and
SQLite provide in-process wakeups; PostgreSQL also uses `LISTEN/NOTIFY` so other
processes wake up.

## Schema

Every namespace uses the same tables with a prefix:

```text
<prefix>stored_events
<prefix>stored_snapshots
<prefix>tracking
<prefix>stored_commits
```

SQLite:

```sql
CREATE TABLE catalog_stored_events (
  notification_id INTEGER PRIMARY KEY AUTOINCREMENT,
  originator_id TEXT NOT NULL,
  originator_version INTEGER NOT NULL,
  topic TEXT NOT NULL,
  state BLOB NOT NULL
);
CREATE UNIQUE INDEX catalog_stored_events_originator_idx
  ON catalog_stored_events (originator_id, originator_version);
CREATE INDEX catalog_stored_events_topic_idx
  ON catalog_stored_events (topic, notification_id);

CREATE TABLE catalog_stored_snapshots (
  originator_id TEXT NOT NULL,
  originator_version INTEGER NOT NULL,
  topic TEXT NOT NULL,
  state BLOB NOT NULL,
  PRIMARY KEY (originator_id, originator_version)
) WITHOUT ROWID;

CREATE TABLE catalog_tracking (
  application_name TEXT PRIMARY KEY,
  notification_id INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE catalog_stored_commits (
  commit_id TEXT PRIMARY KEY,
  notification_ids TEXT NOT NULL
) WITHOUT ROWID;
```

PostgreSQL uses `bigserial` for `notification_id`, `bytea` for `state`, a unique
index on `notification_id`, a single-row `tracking` table, and the same
`stored_commits` ledger (written in the same transaction as its events).

### Write ordering

PostgreSQL `bigserial` values are allocated, not committed, in order. A naive
insert can let a later transaction commit first, which would let a projection
skip an earlier committed event. The adapter prevents this by taking a
transaction-scoped advisory lock before allocating notification ids:

```sql
SELECT pg_advisory_xact_lock(hashtextextended('eventsourcing:public.catalog_stored_events', 0));
```

This makes the notification log single-writer per event table. That is the price
of a totally ordered log. SQLite is already single-writer; the adapter serializes
writes in-process and enables WAL plus a busy timeout for file databases.

## Repository layout

- `src/` — the library source
- `tests/` — the library test suite
- `examples/nextjs` — a full Next.js app using the library

```bash
npm install
npm test
npm run build
npm run example
```

The example installs a local copy of the built package with
`npm --prefix examples/nextjs install --install-links`, which mirrors a real
downstream install instead of symlinking the repository root. If you change the
library, run `npm run example:install` (or `npm run example`) to refresh the copy.

## Scripts

```bash
npm install
npm run dev              # tsup --watch
npm run lint             # ESLint
npm run format           # Prettier
npm run format:check
npm test                 # library test suite
npm run typecheck        # library
npm run typecheck:example
npm run build            # build the library
npm run example:install  # build, then install a fresh copy into the example
npm run example          # setup and run the Next.js example on :3100
npm run example:build    # setup and production-build the example
```

## Tooling

The repository reuses the base tooling from `main`: TypeScript + tsup,
Prettier, ESLint, `.vscode` settings, and `.gitattributes`. The implementation,
package exports, SQL adapters, and the Next.js example remain specific to v2.
The example is intentionally ignored by the root ESLint config because it has
its own Next.js toolchain.

The test suite includes the same persistence contract against the in-memory,
SQLite (libsql), and PostgreSQL (PGlite) adapters.

## Limitations

- Single-process runner only. Use a PostgreSQL advisory lock (or a dedicated
  worker) if you need leader election across processes. `advisoryLock: false` disables the
  ordering guarantee for `notification_id`; only use it when writes are already serialized.
- SQLite is intended for a single process. It is not a multi-writer database.
- No aggregate instance cache in v1. A generic JavaScript deep copy loses class
  prototypes and `#private` fields.
- Compression and encryption have interfaces but no built-in implementations.
- P1/P2 parity items are still missing: aggregate cache, `EventSourcedLog`, `EventSourcedProjection`,
  `ApplicationSubscription` / PostgreSQL `LISTEN/NOTIFY`,
  `TrackingRecorder.wait`, multi-threaded/multi-process runners, built-in
  compression/encryption, the HTTP notification-log interface, and DCB.
- Event payload validation runs only when an event type declares `schema`; otherwise payloads
  are stored as-is.
- The PostgreSQL adapter stores aggregate ids as `text`. Use UUID strings if you
  want UUID semantics.

## License

MIT. The architecture is inspired by the BSD-licensed Python `eventsourcing`
package; no Python source is copied.
