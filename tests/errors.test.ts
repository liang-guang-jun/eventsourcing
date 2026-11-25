import { describe, expect, it } from "vitest";
import {
  AggregateNotFoundError,
  AggregateTopicError,
  ConcurrencyError,
  ConfigurationError,
  DeserializationError,
  DomainInvariantError,
  EventSourcingError,
  EventValidationError,
  IllegalStateError,
  OriginatorIdError,
  OriginatorVersionError,
  RunnerLockError,
  TopicNotFoundError,
  UpcastError,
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
    expect(new AggregateNotFoundError("x").code).toBe("AGGREGATE_NOT_FOUND");
    expect(new AggregateTopicError("x").code).toBe("AGGREGATE_TOPIC");
    expect(new ConcurrencyError("x", 1).code).toBe("CONCURRENCY_CONFLICT");
    expect(new DeserializationError("x").code).toBe("DESERIALIZATION_FAILED");
    expect(new EventValidationError("x", "write").code).toBe("EVENT_VALIDATION_FAILED");
    expect(new OriginatorIdError("a", "b").code).toBe("ORIGINATOR_ID_MISMATCH");
    expect(new OriginatorVersionError(1, 2).code).toBe("ORIGINATOR_VERSION_MISMATCH");
    expect(new RunnerLockError("x").code).toBe("RUNNER_LOCK");
    expect(new TopicNotFoundError("x").code).toBe("TOPIC_NOT_FOUND");
    expect(new UpcastError("x", 1, 2).code).toBe("MISSING_UPCASTER");
    expect(new EventSourcingError("x").code).toBe("EVENT_SOURCING_ERROR");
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
