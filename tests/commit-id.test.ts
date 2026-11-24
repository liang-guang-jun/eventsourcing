import { describe, expect, it } from "vitest";
import { Application } from "../src/application/application.js";
import { Aggregate } from "../src/domain/aggregate.js";
import { aggregate } from "../src/domain/aggregate-decorator.js";
import { event } from "../src/domain/event-command.js";
import { defineEvent } from "../src/domain/types.js";
import { MemoryPersistence } from "../src/persistence/memory.js";

const Opened = defineEvent<Record<string, never>>("commit.Opened");
const Paid = defineEvent<{ amount: number }>("commit.Paid");

@aggregate({ topic: "commit.Invoice", created: "open" })
class Invoice extends Aggregate {
  total = 0;

  @event(Opened)
  open(_: Record<string, never>): void {
    this.total = 0;
  }

  @event(Paid)
  pay(payload: { amount: number }): void {
    this.total += payload.amount;
  }
}

describe("commitId idempotency", () => {
  it("returns the original recordings when the same commit is retried", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Invoice] });

    const invoice = Invoice.create({});
    invoice.pay({ amount: 100 });

    const first = await app.saveWithOptions([invoice], { commitId: "cmd-1" });
    expect(first).toHaveLength(2);

    // A retried request re-sends the same command; the caller rebuilds the aggregate.
    const replay = Invoice.create({ id: invoice.id });
    replay.pay({ amount: 100 });
    const second = await app.saveWithOptions([replay], { commitId: "cmd-1" });

    expect(second.map((recording) => recording.notification.id)).toEqual(
      first.map((recording) => recording.notification.id),
    );
    // Exactly the first commit's two events were stored, not four.
    expect(await persistence.notifications({ start: 1, limit: 100 })).toHaveLength(2);
  });

  it("treats different commit ids as separate commits", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Invoice] });

    const invoice = Invoice.create({});
    invoice.pay({ amount: 1 });
    await app.saveWithOptions([invoice], { commitId: "cmd-a" });

    const again = Invoice.create({ id: invoice.id });
    again.pay({ amount: 2 });
    await app.saveWithOptions([again], { commitId: "cmd-b" });

    expect(await persistence.notifications({ start: 1, limit: 100 })).toHaveLength(4);
  });

  it("commits normally when no commit id is supplied", async () => {
    const persistence = new MemoryPersistence();
    const app = new Application({ persistence, aggregates: [Invoice] });

    const invoice = Invoice.create({});
    invoice.pay({ amount: 1 });
    const recordings = await app.save(invoice);

    expect(recordings).toHaveLength(2);
    expect(await persistence.notifications({ start: 1, limit: 100 })).toHaveLength(2);
  });
});
