export interface EventMeta {
  readonly originatorId: string;
  readonly originatorVersion: number;
  readonly timestamp: Date;
  /**
   * Present on the first event of an aggregate stream. It identifies the
   * aggregate class so a repository can resolve the stream type from an id.
   */
  readonly originatorTopic?: string;
}

export abstract class DomainEvent<TData = unknown> {
  readonly meta: EventMeta;
  readonly data: TData;

  constructor(meta: EventMeta, data: TData) {
    this.meta = meta;
    this.data = data;
  }
}

/**
 * Marker base class for aggregate-created events.
 *
 * The library also marks the first event of every stream with
 * `meta.originatorTopic`, so this marker is optional but useful for type-level
 * intent and API parity with the Python library.
 */
export abstract class AggregateCreated<TData = unknown> extends DomainEvent<TData> {}

/** A payload migration step: `fromVersion` -> `fromVersion + 1`. */
export interface UpcastStep {
  readonly fromVersion: number;
  readonly toVersion: number;
  upcast(data: unknown): unknown;
}

/**
 * An event type's static definition.
 *
 * `schema` and `upcasters` are optional but declared on the type itself, so validation and
 * payload migration live next to the version they belong to instead of being registered
 * separately on a `TopicRegistry`.
 */
export interface EventType<TData = unknown> {
  readonly topic: string;
  readonly schemaVersion: number;
  /** Returns `true` when a payload is acceptable. */
  readonly validate?: (data: unknown) => boolean;
  readonly upcasters?: readonly UpcastStep[];
  /** Applies the upcast chain from `fromVersion` to the current `schemaVersion`. */
  readonly upgrade?: (data: unknown, fromVersion: number) => unknown;
  new (meta: EventMeta, data: TData): DomainEvent<TData>;
}

export interface DefineEventOptions {
  schemaVersion?: number;
  /** Payload predicate, checked before an event is created and after upcasting. */
  schema?: (data: unknown) => boolean;
  /**
   * Contiguous payload migrations from older schema versions. Each step must migrate exactly
   * one version, and the chain must reach `schemaVersion`.
   */
  upcast?: readonly UpcastStep[];
}

export type DefineCreatedEventOptions = DefineEventOptions;

/** Asserts that upcasters form a contiguous chain ending at `schemaVersion`. */
function assertUpcastChain(
  topic: string,
  schemaVersion: number,
  upcasters: readonly UpcastStep[],
): void {
  const sorted = [...upcasters].sort((a, b) => a.fromVersion - b.fromVersion);
  let expected = 1;
  for (const step of sorted) {
    if (step.toVersion !== step.fromVersion + 1) {
      throw new TypeError(
        `Event "${topic}": upcast step ${step.fromVersion} -> ${step.toVersion} must migrate exactly one version`,
      );
    }
    if (step.fromVersion !== expected) {
      throw new TypeError(
        `Event "${topic}": upcast chain is not contiguous, expected a step from version ${expected} but found ${step.fromVersion}`,
      );
    }
    expected = step.toVersion;
  }
  if (expected !== schemaVersion) {
    throw new TypeError(
      `Event "${topic}": upcast chain ends at version ${expected} but the event is at ${schemaVersion}`,
    );
  }
}

/** Builds the shared `validate`/`upgrade` helpers from the declared options. */
function eventHelpers<TSelf extends EventType<any>>(
  topic: string,
  schemaVersion: number,
  options: DefineEventOptions,
  self: TSelf,
): TSelf {
  const upcasters = options.upcast ?? [];
  if (upcasters.length > 0) {
    assertUpcastChain(topic, schemaVersion, upcasters);
  }

  if (options.schema !== undefined) {
    Object.defineProperty(self, "validate", {
      value: (data: unknown) => options.schema!(data),
      configurable: true,
    });
  }

  if (upcasters.length > 0) {
    Object.defineProperty(self, "upcasters", {
      value: upcasters,
      configurable: true,
    });
    Object.defineProperty(self, "upgrade", {
      value: (data: unknown, fromVersion: number) => {
        let value = data;
        for (let version = fromVersion; version < schemaVersion; version += 1) {
          const step = upcasters.find((candidate: UpcastStep) => candidate.fromVersion === version);
          if (step === undefined) {
            throw new TypeError(`Event "${topic}": no upcast step from version ${version}`);
          }
          value = step.upcast(value);
        }
        return value;
      },
      configurable: true,
    });
  }

  return self;
}

/**
 * Defines an event type with a stable topic string.
 *
 * The topic is persisted in the event store. Never derive it from a class
 * name or a file path: bundlers and refactorings will break stored data.
 */
export function defineEvent<TData>(
  topic: string,
  options: DefineEventOptions = {},
): EventType<TData> {
  if (!topic) {
    throw new TypeError("Event topic must not be empty");
  }
  const schemaVersion = options.schemaVersion ?? 1;
  const type = class extends DomainEvent<TData> {
    static readonly topic = topic;
    static readonly schemaVersion = schemaVersion;
  };
  return eventHelpers(
    topic,
    schemaVersion,
    options,
    type as unknown as EventType<TData>,
  ) as EventType<TData>;
}

export function defineCreatedEvent<TData>(
  topic: string,
  options: DefineCreatedEventOptions = {},
): EventType<TData> {
  if (!topic) {
    throw new TypeError("Event topic must not be empty");
  }
  const schemaVersion = options.schemaVersion ?? 1;
  const type = class extends AggregateCreated<TData> {
    static readonly topic = topic;
    static readonly schemaVersion = schemaVersion;
  };
  return eventHelpers(
    topic,
    schemaVersion,
    options,
    type as unknown as EventType<TData>,
  ) as EventType<TData>;
}
