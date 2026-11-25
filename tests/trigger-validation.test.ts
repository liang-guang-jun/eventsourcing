import { describe, expect, it } from "vitest";
import { Aggregate } from "../src/domain/aggregate.js";
import { EventValidationError } from "../src/domain/errors.js";
import { defineEvent } from "../src/domain/types.js";

const Deposited = defineEvent<{ amount: number }>("validate.Deposited", {
  schema: (data) =>
    typeof data === "object" &&
    data !== null &&
    typeof (data as { amount?: unknown }).amount === "number",
});

class Wallet extends Aggregate {
  static readonly topic = "validate.Wallet";

  balance = 0;

  deposit(payload: { amount: number }): void {
    this.trigger(Deposited, payload);
    this.balance += payload.amount;
  }
}

describe("trigger-time payload validation", () => {
  it("rejects an invalid payload before the aggregate changes", () => {
    const wallet = new Wallet("wallet-1");

    expect(() => wallet.deposit({ amount: "nope" as unknown as number })).toThrow(
      EventValidationError,
    );
    expect(wallet.currentVersion).toBe(0);
    expect(wallet.pendingEvents).toHaveLength(0);
    expect(wallet.balance).toBe(0);

    wallet.deposit({ amount: 5 });
    expect(wallet.currentVersion).toBe(1);
    expect(wallet.balance).toBe(5);
  });
});
