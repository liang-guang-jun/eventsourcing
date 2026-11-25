export class EventSourcingError extends Error {
  /** Stable, machine-readable identifier. Subclasses narrow it. */
  readonly code: string = "EVENT_SOURCING_ERROR";

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class ConcurrencyError extends EventSourcingError {
  override readonly code = "CONCURRENCY_CONFLICT";
  readonly streamId: string;
  readonly expectedVersion: number;

  constructor(streamId: string, expectedVersion: number, options?: ErrorOptions) {
    super(
      `Concurrency conflict for stream "${streamId}": version ${expectedVersion} was already written`,
      options,
    );
    this.streamId = streamId;
    this.expectedVersion = expectedVersion;
  }
}

export class OriginatorIdError extends EventSourcingError {
  override readonly code = "ORIGINATOR_ID_MISMATCH";

  constructor(expected: string, actual: string) {
    super(`Event originator id "${actual}" does not match aggregate id "${expected}"`);
  }
}

export class OriginatorVersionError extends EventSourcingError {
  override readonly code = "ORIGINATOR_VERSION_MISMATCH";

  constructor(expected: number, actual: number) {
    super(`Event version ${actual} does not follow aggregate version ${expected - 1}`);
  }
}

export class AggregateNotFoundError extends EventSourcingError {
  override readonly code = "AGGREGATE_NOT_FOUND";

  constructor(streamId: string, version?: number) {
    super(
      version === undefined
        ? `Aggregate "${streamId}" was not found`
        : `Aggregate "${streamId}" was not found at version ${version}`,
    );
  }
}

export class AggregateTopicError extends EventSourcingError {
  override readonly code = "AGGREGATE_TOPIC";

  constructor(streamId: string, expectedTopic?: string, actualTopic?: string) {
    super(
      expectedTopic !== undefined && actualTopic !== undefined
        ? `Stream "${streamId}" belongs to aggregate topic "${actualTopic}", not "${expectedTopic}"`
        : `Cannot resolve the aggregate type for stream "${streamId}". ` +
            `Decorate the aggregate with @aggregate(), pass it in ApplicationOptions.aggregates, ` +
            `or load it with repository.get(AggregateClass, id).`,
    );
  }
}

export class TopicNotFoundError extends EventSourcingError {
  override readonly code = "TOPIC_NOT_FOUND";

  constructor(topic: string) {
    super(`No event type is registered for topic "${topic}"`);
  }
}

export class DeserializationError extends EventSourcingError {
  override readonly code = "DESERIALIZATION_FAILED";

  constructor(topic: string, options?: ErrorOptions) {
    super(`Failed to deserialize event with topic "${topic}"`, options);
  }
}

export class UpcastError extends EventSourcingError {
  override readonly code = "MISSING_UPCASTER";

  constructor(topic: string, from: number, to: number) {
    super(`Missing upcaster for topic "${topic}" from schema version ${from} to ${to}`);
  }
}

/** Raised when an event payload fails the `schema` declared on its event type. */
export class EventValidationError extends EventSourcingError {
  override readonly code = "EVENT_VALIDATION_FAILED";
  readonly topic: string;

  constructor(topic: string, phase: "write" | "read") {
    super(`Event "${topic}" failed schema validation on ${phase === "write" ? "write" : "read"}`);
    this.topic = topic;
  }
}

export class RunnerLockError extends EventSourcingError {
  override readonly code = "RUNNER_LOCK";

  constructor(name: string) {
    super(`Could not acquire the runner lock for "${name}"`);
  }
}

/**
 * Raised when a caller passed contradictory or incomplete configuration.
 *
 * A configuration failure is a programming/deployment mistake: transport layers should
 * surface it as a 500, never as a client error.
 */
export class ConfigurationError extends EventSourcingError {
  override readonly code = "CONFIGURATION_ERROR";
}

/**
 * Raised when an object is used in a state that forbids the call — for example starting a
 * runner twice, or saving from inside a policy.
 */
export class IllegalStateError extends EventSourcingError {
  override readonly code = "ILLEGAL_STATE";
}

/** Raised when waiting for a tracking position exceeds its timeout. */
export class WaitTimeoutError extends EventSourcingError {
  override readonly code = "WAIT_TIMEOUT";
  readonly target: number;
  readonly current: number;

  constructor(name: string, target: number, current: number) {
    super(
      `Timed out waiting for "${name}" to reach notification ${target} (currently at ${current})`,
    );
    this.target = target;
    this.current = current;
  }
}

/**
 * Base class for **business** rejections: a command the domain refuses to perform.
 *
 * User code extends this so a transport layer can map it (typically to 409/422) without
 * matching message text:
 *
 * ```ts
 * class InsufficientFunds extends DomainInvariantError {
 *   override readonly code = "INSUFFICIENT_FUNDS";
 * }
 * ```
 *
 * It deliberately does not extend {@link EventSourcingError}: a domain refusal is not a
 * framework failure, and callers usually want to handle the two separately.
 */
export class DomainInvariantError extends Error {
  /** Stable, machine-readable identifier for this specific rule. */
  readonly code: string = "DOMAIN_INVARIANT_VIOLATION";

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Narrows an unknown error to a business rejection. */
export function isDomainError(error: unknown): error is DomainInvariantError {
  return error instanceof DomainInvariantError;
}
