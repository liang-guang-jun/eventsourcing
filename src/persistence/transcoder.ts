export interface Transcoder {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

const TAG = "$eventsourcing";

/**
 * JSON transcoder with explicit handling for Date and bigint.
 *
 * Event payloads should otherwise use JSON-safe values. Store UUIDs and
 * decimal values as strings.
 */
export class JsonTranscoder implements Transcoder {
  private readonly encoder = new TextEncoder();
  private readonly decoder = new TextDecoder();

  encode(value: unknown): Uint8Array {
    const json = JSON.stringify(value, function replacer(key, current) {
      const original = (this as Record<string, unknown>)[key];
      if (original instanceof Date) {
        return { [TAG]: "date", value: original.toISOString() };
      }
      if (typeof current === "bigint") {
        return { [TAG]: "bigint", value: current.toString() };
      }
      return current;
    });

    if (json === undefined) {
      throw new TypeError("Cannot encode an undefined value");
    }
    return this.encoder.encode(json);
  }

  decode(bytes: Uint8Array): unknown {
    return JSON.parse(this.decoder.decode(bytes), (_key, value: unknown) => {
      if (
        value !== null &&
        typeof value === "object" &&
        TAG in (value as Record<string, unknown>)
      ) {
        const tagged = value as Record<string, unknown>;
        if (tagged[TAG] === "date") {
          return new Date(String(tagged.value));
        }
        if (tagged[TAG] === "bigint") {
          return BigInt(String(tagged.value));
        }
      }
      return value;
    });
  }
}
