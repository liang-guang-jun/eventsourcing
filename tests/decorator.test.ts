import { expect, it } from "vitest";
import { Aggregate } from "../src/domain/aggregate.js";
import { on } from "../src/domain/handlers.js";
import { defineEvent, type DomainEvent } from "../src/domain/types.js";

const Opened = defineEvent<{ n: number }>("tmp.Opened");

class NoDecorator extends Aggregate {
  n = 0;
  constructor(id: string) {
    super(id);
  }
  go(): void {
    this.trigger(Opened, { n: 1 });
  }
}

class WithDecorator extends Aggregate {
  n = 0;
  constructor(id: string) {
    super(id);
  }
  go(): void {
    this.trigger(Opened, { n: 2 });
  }
  @on(Opened)
  private whenOpened(event: DomainEvent<{ n: number }>): void {
    this.n = event.data.n;
  }
}

it("works without decorators", () => {
  const a = new NoDecorator("a");
  a.go();
  expect(a.currentVersion).toBe(1);
});

it("works with decorators", () => {
  const a = new WithDecorator("a");
  a.go();
  expect(a.n).toBe(2);
});
