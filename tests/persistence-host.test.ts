import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { createPersistenceHost } from "../src/config.js";
import type { StoredEvent } from "../src/persistence/types.js";

const directory = await mkdtemp(join(tmpdir(), "eventsourcing-host-"));

afterAll(async () => {
  await rm(directory, { recursive: true, force: true });
});

const encoder = new TextEncoder();

function event(id: string, version: number): StoredEvent {
  return {
    originatorId: id,
    originatorVersion: version,
    topic: "host.Event",
    state: encoder.encode(`${id}:${version}`),
  };
}

describe("PersistenceHost", () => {
  it("isolates namespaces while sharing one connection", async () => {
    const host = await createPersistenceHost({
      dialect: "sqlite",
      url: `file:${join(directory, "host.db")}`,
    });
    const first = await host.persistence("first_");
    const second = await host.persistence("second_");

    try {
      const firstAppend = await first.append([event("same", 1)]);
      const secondAppend = await second.append([event("same", 1)]);

      expect(firstAppend.notificationIds).toEqual([1]);
      expect(secondAppend.notificationIds).toEqual([1]);
      expect(await first.maxNotificationId()).toBe(1);
      expect(await second.maxNotificationId()).toBe(1);

      await expect(first.close()).resolves.toBeUndefined();
      // Closing one namespace must not take the shared connection down.
      expect(await second.maxNotificationId()).toBe(1);
    } finally {
      await host.close();
    }
  });

  it("caches a namespace persistence instance", async () => {
    const host = await createPersistenceHost({
      dialect: "sqlite",
      url: `file:${join(directory, "cache.db")}`,
    });

    try {
      const first = await host.persistence("cache_");
      const second = await host.persistence("cache_");
      expect(second).toBe(first);
    } finally {
      await host.close();
    }
  });
});
