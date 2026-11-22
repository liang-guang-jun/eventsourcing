import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  agentRules: false,
  turbopack: {
    root: process.cwd(),
  },
  serverExternalPackages: [
    "eventsourcing",
    "@libsql/client",
    "@libsql/kysely-libsql",
    "libsql",
    "pg",
  ],
};

export default nextConfig;
