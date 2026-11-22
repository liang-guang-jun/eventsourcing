# Ledger — Next.js event-sourcing example

A small banking UI that exercises the `eventsourcing` package end to end:

- **Ledger** — the leader application. It owns account event streams.
- **Audit** — a process application that follows the ledger and maintains an
  event-sourced audit log. Its output events and tracking position commit in one
  transaction.
- **AccountBalances** — a projection that maintains a `balances` read model in
  the same SQLite/PostgreSQL database as the event store.

```
commands ──► Ledger (aggregates) ──► stored_events + notification log
                                        │
                     ┌──────────────────┴──────────────────┐
                     ▼                                     ▼
             AccountBalances                       Audit (process app)
             balances read model                   audit log aggregate
```

## Run

From the repository root:

```bash
npm install
npm run example:install   # build the library and install a fresh copy here
npm --prefix examples/nextjs run dev -- -p 3100
```

Or, in one step:

```bash
npm run example
```

`example:install` uses `install-links=true`, so this example installs a real copy
of the built package (not a symlink to the repository root), the same way a
downstream project would.

Open <http://localhost:3100>. The first request seeds two demo accounts (Alice and
Bob). Data lives in `examples/nextjs/data/`:

- `ledger.db` — accounts, notifications, snapshots, and the balances projection
- `audit.db` — the audit process application's event store and tracking

If the port is busy, choose another:

```bash
npm --prefix examples/nextjs run dev -- -p 3200
```

## PostgreSQL

```bash
LEDGER_DB=postgres \
LEDGER_DATABASE_URL=postgres://postgres:postgres@localhost:5432/ledger \
npm --prefix examples/nextjs run dev -- -p 3100
```

The demo creates the `public` ledger tables and an `audit` schema. The PostgreSQL
adapter uses a transaction-scoped advisory lock to preserve notification
ordering.

On PowerShell:

```powershell
$env:LEDGER_DB="postgres"
$env:LEDGER_DATABASE_URL="postgres://postgres:postgres@localhost:5432/ledger"
npm --prefix examples/nextjs run dev -- -p 3100
```

## What to look at

### Dashboard

- Create an account. The command appends an `AccountOpened` event.
- Deposit or withdraw. Each command appends one event and updates the read model.
- The stat cards show the event count and current projection lag.
- The account cards read from the `balances` projection, not from aggregates.

### Account page

- The balance is loaded through `repository.get(Account, id)`, which uses
  snapshots after every 3 events and replays only newer events.
- The event stream is the raw history, ordered by `originator_version`.
- The audit trail is produced by the separate `Audit` process application.
- The snapshot count shows when the repository used a snapshot.

### Activity page

- The notification log shows every committed event with its global id.
- The pipeline cards show the ledger head, the balances projection position, and
  the audit tracking position.
- The audit entries are the event-sourced output of the process application.

## Reset

Stop the dev server and delete the database files:

```bash
rm examples/nextjs/data/*.db*
```

The next request seeds the demo again.

## How the wiring works

`lib/ledger/system.ts` creates the persistences, applications, projection
runner, and system runner lazily. The promise is stored on `globalThis`, so
Next.js hot reloads do not start duplicate runners.

Server Actions in `app/actions.ts` execute commands, await the projection and
audit tracking positions (best effort), revalidate paths, and return form state.

The domain lives in `lib/ledger/domain.ts` and uses the declarative
`@aggregate` / `@event` syntax. Process applications and projections use `@on`
handlers. The ledger repository resolves aggregate types from the stored
`originatorTopic`, so server actions can call `repository.get<Account>(id)`
without passing the class.

## Notes

- The runner is single-process, which is fine for a demo. In production, run
  consumers as dedicated workers and use a runner lock/leader election.
- SQLite is a single-writer database. The example is designed for one Next.js
  process.
- The `balances` table and the event store share a database, so the projection
  update and its tracking position are atomic. A read model in another database
  would be at-least-once instead.
