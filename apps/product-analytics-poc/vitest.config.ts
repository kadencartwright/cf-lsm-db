/** Analytics host in workerd: engine DOs + catalog DOs + export coordinators over emulated R2/Queues. */
import { createHash } from "node:crypto";
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { topology as t } from "./infra/topology.ts";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
export default defineConfig({
  plugins: [
    cloudflareTest({
      main: t.main,
      miniflare: {
        modulesRules: [{ type: "CompiledWasm", include: ["**/*.wasm"], fallthrough: true }],
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: {
          [t.durable.binding]: { className: t.durable.className, useSQLite: true },
          [t.catalog.binding]: { className: t.catalog.className, useSQLite: true },
          [t.exporter.binding]: { className: t.exporter.className, useSQLite: true },
          [t.compactor.binding]: { className: t.compactor.className, useSQLite: true },
          [t.identity.binding]: { className: t.identity.className, useSQLite: true },
        },
        queueProducers: { [t.queue.binding]: { queueName: t.queue.name } },
        queueConsumers: { [t.queue.name]: { maxBatchSize: 4, maxBatchTimeout: 0.05, maxRetries: 5 } },
        bindings: {
          SHARD_COUNT: String(t.shardCount),
          TEST_HOOKS: "1",
          CATALOG_WAREHOUSE: `s3://${t.bucket.name}`,
          SLATE_CONFIG: JSON.stringify({ groupDelayMs: 1, flushBytes: 16 * 1024, idleFlushMs: 200, checkpointEvery: 8, l0CompactTrigger: 2, gcGraceMs: 1000 }),
          SLATE_API_TOKENS: JSON.stringify([
            { name: "admin", sha256: sha("test-admin"), role: "admin" },
            { name: "writer", sha256: sha("test-writer"), role: "write" },
            { name: "reader", sha256: sha("test-reader"), role: "read" },
          ]),
          EXPORT_IDLE_MS: "100",
          EXPORT_TUNING: JSON.stringify({ maxSeqs: 8 }),
          ANALYTICS_TAIL_EVICTION: "1",
          LAKE_GATEWAY_KEY: "test-gateway-key",
          IDENTITY_MAX_GROUP: "50",
          IDENTITY_IDLE_MS: "100",
          R2_GATEWAY_BUCKETS: JSON.stringify({ [t.bucket.name]: t.bucket.binding }),
        },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
