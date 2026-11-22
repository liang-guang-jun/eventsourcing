import { PGlite } from "@electric-sql/pglite";
import { Kysely, PGliteDialect } from "kysely";
import { describe, expect, it } from "vitest";
import { PostgresPersistence } from "../src/postgres.js";
import type { StoredEvent } from "../src/persistence/types.js";
import { runPersistenceContract } from "./contracts/persistence.js";

const encoder = new TextEncoder();

function event(id: string, version: number): StoredEvent {
  return {
    originatorId: id,
    originatorVersion: version,
    topic: "test.Event",
    state: encoder.encode(`${id}:${version}`),
  };
}

async function createPersistence(): Promise<PostgresPersistence> {
  const pglite = new PGlite();
  const db = new Kysely<any>({
    dialect: new PGliteDialect({ pglite }),
  });
  const persistence = new PostgresPersistence({
    db,
    advisoryLock: true,
  });
  await persistence.ensureSchema();
  return persistence;
}

describe("PostgreSQL adapter (PGlite)", () => {
  runPersistenceContract("PostgresPersistence", {
    create: createPersistence,
  });

  it("supports schema-qualified tables and tracking", async () => {
    const pglite = new PGlite();
    const db = new Kysely<any>({
      dialect: new PGliteDialect({ pglite }),
    });
    const persistence = new PostgresPersistence({
      db,
      schema: "bank",
      advisoryLock: true,
    });

    try {
      await persistence.ensureSchema();

      const first = await persistence.append([event("a", 1)]);
      expect(first.notificationIds).toHaveLength(1);

      const tracking = {
        applicationName: "consumer",
        notificationId: first.notificationIds[0]!,
      };
      const recorded = await persistence.append([], { tracking });
      expect(recorded.tracking).toBe("recorded");
      expect(await persistence.maxTrackingId("consumer")).toBe(tracking.notificationId);

      const duplicate = await persistence.append([], { tracking });
      expect(duplicate.tracking).toBe("already-processed");

      const notifications = await persistence.notifications({ limit: 10 });
      expect(notifications).toHaveLength(1);
      expect(notifications[0]!.originatorId).toBe("a");
    } finally {
      await persistence.close();
    }
  });
});
