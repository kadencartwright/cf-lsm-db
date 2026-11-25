/**
 * Workers integration tests: run inside workerd (Miniflare) with REAL emulated
 * Durable Objects (SQLite), R2 and Queues, derived from the shared topology.
 */
import { createHash } from "node:crypto";
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { topology as t } from "./infra/topology.ts";

export const testEngineConfig = {
  blockBytes: 512,
  tableBytes: 16 * 1024,
  flushBytes: 32 * 1024,
  groupDelayMs: 1,
  checkpointEvery: 8,
  l0CompactTrigger: 3,
  gcGraceMs: 1_000,
  orphanGraceMs: 5_000,
  jobLeaseMs: 60_000,
  storageRetries: 4,
};

/** Test-only bearer tokens (sha256 of "test-admin" / "test-reader" / "test-writer"). */
export const testTokens = [
  { name: "admin", sha256: createHash("sha256").update("test-admin").digest("hex"), role: "admin" },
  { name: "writer", sha256: createHash("sha256").update("test-writer").digest("hex"), role: "write" },
  { name: "reader", sha256: createHash("sha256").update("test-reader").digest("hex"), role: "read" },
];

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: t.main,
      miniflare: {
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: { [t.durable.binding]: { className: t.durable.className, useSQLite: true } },
        queueProducers: { [t.queue.binding]: { queueName: t.queue.name } },
        queueConsumers: { [t.queue.name]: { maxBatchSize: 4, maxBatchTimeout: 0.05, maxRetries: 5 } },
        bindings: { SHARD_COUNT: String(t.shardCount), TEST_HOOKS: "1", SLATE_CONFIG: JSON.stringify(testEngineConfig), SLATE_API_TOKENS: JSON.stringify(testTokens) },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
