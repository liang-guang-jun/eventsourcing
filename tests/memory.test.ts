import { MemoryPersistence } from "../src/persistence/memory.js";
import { runPersistenceContract } from "./contracts/persistence.js";

runPersistenceContract("MemoryPersistence", {
  create: async () => new MemoryPersistence(),
});
