import { describe, expect, it } from "vitest";
import {
  ConfigurationError,
  DomainInvariantError,
  EventSourcingError,
  IllegalStateError,
  WaitTimeoutError,
  isDomainError,
} from "../src/domain/errors.js";

describe("error taxonomy", () => {
  it("keeps every framework error under one base class", () => {
    expect(new ConfigurationError("x")).toBeInstanceOf(EventSourcingError);
    expect(new IllegalStateError("x")).toBeInstanceOf(EventSourcingError);
    expect(new WaitTimeoutError("x", 10, 5)).toBeInstanceOf(EventSourcingError);
    expect(new DomainInvariantError("x")).toBeInstanceOf(Error);
  });

  it("gives each error a stable machine-readable code", () => {
    expect(new ConfigurationError("x").code).toBe("CONFIGURATION_ERROR");
    expect(new IllegalStateError("x").code).toBe("ILLEGAL_STATE");
    expect(new WaitTimeoutError("x", 10, 5).code).toBe("WAIT_TIMEOUT");
    expect(new DomainInvariantError("x").code).toBe("DOMAIN_INVARIANT_VIOLATION");
  });

  it("exposes the timeout target and the reached position", () => {
    const error = new WaitTimeoutError("Audit:Ledger", 42, 17);
    expect(error.target).toBe(42);
    expect(error.current).toBe(17);
    expect(error.message).toContain("42");
    expect(error.message).toContain("17");
  });

  it("carries an optional cause", () => {
    const cause = new Error("underlying");
    expect(new ConfigurationError("x", { cause }).cause).toBe(cause);
  });

  it("recognises domain errors without matching message text", () => {
    class InsufficientFunds extends DomainInvariantError {
      override readonly code = "INSUFFICIENT_FUNDS";
    }

    expect(isDomainError(new InsufficientFunds("no money"))).toBe(true);
    expect(isDomainError(new ConfigurationError("bad config"))).toBe(false);
    expect(isDomainError(new Error("plain"))).toBe(false);
    expect(isDomainError(null)).toBe(false);
  });
});
