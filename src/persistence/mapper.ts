import { DeserializationError, EventValidationError, UpcastError } from "../domain/errors.js";
import type { TopicRegistry } from "../domain/topic-registry.js";
import type { DomainEvent } from "../domain/types.js";
import type { Cipher, Compressor } from "./codec.js";
import type { Transcoder } from "./transcoder.js";
import { JsonTranscoder } from "./transcoder.js";
import type { StoredEvent } from "./types.js";

const SNAPSHOT_SCHEMA_VERSION = 1;

interface EventEnvelope {
  schemaVersion: number;
  timestamp: string;
  originatorTopic?: string;
  data: unknown;
}

export interface MapperOptions {
  readonly registry: TopicRegistry;
  readonly transcoder?: Transcoder;
  readonly compressor?: Compressor;
  readonly cipher?: Cipher;
  readonly now?: () => Date;
}

export interface SnapshotData {
  readonly originatorId: string;
  readonly originatorVersion: number;
  readonly topic: string;
  readonly state: unknown;
  readonly schemaVersion?: number;
  readonly timestamp?: Date;
}

export interface DecodedSnapshot {
  readonly topic: string;
  readonly version: number;
  readonly state: unknown;
  readonly schemaVersion: number;
  readonly timestamp: Date;
}

/**
 * Converts between domain events and stored events.
 *
 * Pipeline: JSON encode -> optional compression -> optional encryption.
 */
export class Mapper {
  readonly registry: TopicRegistry;
  readonly transcoder: Transcoder;
  readonly compressor: Compressor | undefined;
  readonly cipher: Cipher | undefined;

  private readonly now: () => Date;

  constructor(options: MapperOptions) {
    this.registry = options.registry;
    this.transcoder = options.transcoder ?? new JsonTranscoder();
    this.compressor = options.compressor;
    this.cipher = options.cipher;
    this.now = options.now ?? (() => new Date());
  }

  async toStoredEvent(event: DomainEvent): Promise<StoredEvent> {
    const descriptor = this.registry.describe(event);
    const type = this.registry.resolve(descriptor.topic);
    // Validate on write too: a bad payload must never reach the store.
    if (type.validate !== undefined && !type.validate(event.data)) {
      throw new EventValidationError(descriptor.topic, "write");
    }
    const envelope: EventEnvelope = {
      schemaVersion: descriptor.schemaVersion,
      timestamp: event.meta.timestamp.toISOString(),
      ...(event.meta.originatorTopic !== undefined
        ? { originatorTopic: event.meta.originatorTopic }
        : {}),
      data: event.data,
    };

    return {
      originatorId: event.meta.originatorId,
      originatorVersion: event.meta.originatorVersion,
      topic: descriptor.topic,
      state: await this.encode(envelope),
    };
  }

  async toDomainEvent(stored: StoredEvent): Promise<DomainEvent> {
    try {
      const value = await this.decode(stored.state);
      if (value === null || typeof value !== "object") {
        throw new TypeError("Decoded event state must be an object");
      }
      const envelope = value as Partial<EventEnvelope>;
      const type = this.registry.resolve(stored.topic);
      const storedVersion = typeof envelope.schemaVersion === "number" ? envelope.schemaVersion : 1;

      if (storedVersion < 1) {
        throw new TypeError("Event schema version must be >= 1");
      }

      let data = envelope.data;
      if (storedVersion < type.schemaVersion) {
        if (type.upgrade === undefined) {
          throw new UpcastError(stored.topic, storedVersion, storedVersion + 1);
        }
        data = type.upgrade(data, storedVersion);
      }
      // Validate after upcasting, so the projector always sees a payload at the current schema.
      if (type.validate !== undefined && !type.validate(data)) {
        throw new EventValidationError(stored.topic, "read");
      }

      const timestamp = new Date(String(envelope.timestamp));
      if (Number.isNaN(timestamp.getTime())) {
        throw new TypeError("Event timestamp is invalid");
      }

      return new type(
        {
          originatorId: stored.originatorId,
          originatorVersion: stored.originatorVersion,
          timestamp,
          ...(typeof envelope.originatorTopic === "string"
            ? { originatorTopic: envelope.originatorTopic }
            : {}),
        },
        data,
      );
    } catch (error) {
      if (error instanceof DeserializationError || error instanceof EventValidationError) {
        throw error;
      }
      throw new DeserializationError(stored.topic, { cause: error });
    }
  }

  async toStoredSnapshot(data: SnapshotData): Promise<StoredEvent> {
    const envelope: EventEnvelope = {
      schemaVersion: data.schemaVersion ?? SNAPSHOT_SCHEMA_VERSION,
      timestamp: (data.timestamp ?? this.now()).toISOString(),
      data: data.state,
    };

    return {
      originatorId: data.originatorId,
      originatorVersion: data.originatorVersion,
      topic: data.topic,
      state: await this.encode(envelope),
    };
  }

  async fromStoredSnapshot(stored: StoredEvent): Promise<DecodedSnapshot> {
    try {
      const value = await this.decode(stored.state);
      if (value === null || typeof value !== "object") {
        throw new TypeError("Decoded snapshot state must be an object");
      }
      const envelope = value as Partial<EventEnvelope>;
      const timestamp = new Date(String(envelope.timestamp));
      if (Number.isNaN(timestamp.getTime())) {
        throw new TypeError("Snapshot timestamp is invalid");
      }
      return {
        topic: stored.topic,
        version: stored.originatorVersion,
        state: envelope.data,
        schemaVersion:
          typeof envelope.schemaVersion === "number"
            ? envelope.schemaVersion
            : SNAPSHOT_SCHEMA_VERSION,
        timestamp,
      };
    } catch (error) {
      throw new DeserializationError(stored.topic, { cause: error });
    }
  }

  private async encode(value: unknown): Promise<Uint8Array> {
    let bytes = this.transcoder.encode(value);
    if (this.compressor) {
      bytes = await this.compressor.compress(bytes);
    }
    if (this.cipher) {
      bytes = await this.cipher.encrypt(bytes);
    }
    return bytes;
  }

  private async decode(bytes: Uint8Array): Promise<unknown> {
    let value = normalizeBytes(bytes);
    if (this.cipher) {
      value = await this.cipher.decrypt(value);
    }
    if (this.compressor) {
      value = await this.compressor.decompress(value);
    }
    return this.transcoder.decode(value);
  }
}

export function normalizeBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (Array.isArray(value)) {
    return Uint8Array.from(value as number[]);
  }
  if (value !== null && typeof value === "object" && "data" in (value as Record<string, unknown>)) {
    return normalizeBytes((value as { data: unknown }).data);
  }
  throw new TypeError("Expected binary data");
}
