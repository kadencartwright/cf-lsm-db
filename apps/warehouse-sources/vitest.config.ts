/** Warehouse-sources host in workerd: engine DOs + catalog DOs + sync runners + projection view, fake SaaS as a loopback entrypoint. */
import { createHash } from "node:crypto";
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { topology as t } from "./infra/topology.ts";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./test/worker.ts",
      miniflare: {
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: {
          [t.durable.binding]: { className: t.durable.className, useSQLite: true },
          [t.catalog.binding]: { className: t.catalog.className, useSQLite: true },
          [t.sync.binding]: { className: t.sync.className, useSQLite: true },
          [t.projection.binding]: { className: t.projection.className, useSQLite: true },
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
            { name: "reader", sha256: sha("test-reader"), role: "read" },
          ]),
          SAAS_URL: "http://saas",
          SAAS_API_KEY: "sk_test_local",
          SYNC_INTERVAL_MS: "200",
        },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
