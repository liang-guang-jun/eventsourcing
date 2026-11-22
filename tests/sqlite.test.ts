import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe } from "vitest";
import { createSqlitePersistence } from "../src/sqlite.js";
import { runPersistenceContract } from "./contracts/persistence.js";

const directory = await mkdtemp(join(tmpdir(), "eventsourcing-sqlite-"));
let counter = 0;

afterAll(async () => {
  for (let attempt = 0; attempt < 10; attempt += 1) {
    try {
      await rm(directory, { recursive: true, force: true });
      return;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }
});

describe("SQLite adapter", () => {
  runPersistenceContract("SqlitePersistence", {
    create: () =>
      createSqlitePersistence({
        url: `file:${join(directory, `test-${counter++}.db`).replaceAll("\\", "/")}`,
      }),
  });
});
