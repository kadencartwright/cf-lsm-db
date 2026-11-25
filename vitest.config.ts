/**
 * Workers integration tests: run inside workerd (Miniflare) with REAL emulated
 * Durable Objects (SQLite), R2 and Queues, derived from the shared topology.
 */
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

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: t.main,
      miniflare: {
        modulesRules: [{ type: "CompiledWasm", include: ["**/*.wasm"], fallthrough: true }],
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: { [t.durable.binding]: { className: t.durable.className, useSQLite: true }, [t.catalog.binding]: { className: t.catalog.className, useSQLite: true } },
        queueProducers: { [t.queue.binding]: { queueName: t.queue.name } },
        queueConsumers: { [t.queue.name]: { maxBatchSize: 4, maxBatchTimeout: 0.05, maxRetries: 5 } },
        bindings: { SHARD_COUNT: String(t.shardCount), TEST_HOOKS: "1", CATALOG_WAREHOUSE: `s3://${t.bucket.name}`, SLATE_CONFIG: JSON.stringify(testEngineConfig) },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
