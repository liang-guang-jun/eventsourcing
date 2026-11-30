export { Aggregate, type AggregateConstructor } from "./domain/aggregate.js";
export {
  AggregateState,
  isAggregateStateClass,
  type AggregateStateConstructor,
} from "./domain/aggregate-state.js";
export {
  SnapshotAggregate,
  type SnapshotAggregateConstructor,
} from "./domain/snapshot-aggregate.js";
export {
  aggregate,
  prepareAggregate,
  type AggregateOptions,
} from "./domain/aggregate-decorator.js";
export { event } from "./domain/event-command.js";
export {
  AGGREGATE_METADATA,
  EVENT_COMMAND,
  aggregateTopicOf,
  getAggregateMetadata,
  type AggregateMetadata,
  type EventCommandMetadata,
} from "./domain/metadata.js";
export {
  DomainEvent,
  defineEvent,
  type DefineEventOptions,
  type EventData,
  type EventMeta,
  type EventType,
  type UpcastStep,
} from "./domain/types.js";
export {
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
} from "./domain/errors.js";
export { dispatch, on, topicOfEvent, declaredEventTypes } from "./domain/handlers.js";
export {
  AggregateRegistry,
  globalAggregateRegistry,
  registerAggregate,
  registeredAggregates,
  resolveAggregate,
} from "./domain/aggregate-registry.js";
export { TopicRegistry, type EventDescriptor } from "./domain/topic-registry.js";

export {
  Application,
  type ApplicationOptions,
  type SaveOptions,
} from "./application/application.js";
export { NotificationLog, type Section } from "./application/notification-log.js";
export { ProcessingContextImpl, type ProcessingContext } from "./application/processing.js";
export { Repository, type RepositoryOptions } from "./application/repository.js";

export { EventStore, type PutResult } from "./persistence/event-store.js";
export { MemoryPersistence } from "./persistence/memory.js";
export {
  Mapper,
  normalizeBytes,
  type DecodedSnapshot,
  type MapperOptions,
  type SnapshotData,
} from "./persistence/mapper.js";
export { JsonTranscoder, type Transcoder } from "./persistence/transcoder.js";
export type { Cipher, Compressor } from "./persistence/codec.js";
export type {
  AppendOptions,
  AppendResult,
  Notification,
  NotificationMaxOptions,
  NotificationOptions,
  Persistence,
  ReadOptions,
  Recording,
  StoredEvent,
  Tracking,
  TrackingResult,
  Tx,
} from "./persistence/types.js";

export { Follower, type FollowerLink, type FollowerOptions } from "./system/follower.js";
export { ProcessApplication } from "./system/process-application.js";
export { SingleThreadedRunner, type RunnerOptions } from "./system/runner.js";
export {
  System,
  type ApplicationConstructor,
  type SystemEdge,
  type SystemNode,
  type SystemOptions,
  type SystemProjection,
} from "./system/system.js";
export type { RecordingEvent } from "./system/types.js";

export { Projection, type ProjectionOptions } from "./projection/projection.js";
export {
  ProjectionRunner,
  type PoisonDecision,
  type ProjectionFailure,
  type ProjectionRunnerOptions,
  type ProjectionSource,
  type ProjectionStart,
} from "./projection/runner.js";
export type { ProjectionContext } from "./projection/projection.js";

export { createPersistence, createPersistenceHost, type PersistenceConfig } from "./config.js";
export type { PersistenceHost, PersistenceNamespaceOptions } from "./persistence/host.js";
export type { SqlitePersistenceConfig } from "./sqlite.js";
export type { PostgresPersistenceConfig } from "./postgres.js";
