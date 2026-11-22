import { rm } from "node:fs/promises";
import { spawnSync } from "node:child_process";

const target = "examples/nextjs/node_modules/eventsourcing";
await rm(target, { recursive: true, force: true });

const result = spawnSync(
  "npm",
  ["--prefix", "examples/nextjs", "install", "--install-links", "--no-audit", "--no-fund"],
  { stdio: "inherit", shell: true },
);

process.exit(result.status ?? 1);
