/** Shop API in workerd: engine DOs over emulated R2/Queues, a fake analytics stack as a loopback entrypoint. */
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { topology as t } from "./infra/topology.ts";

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./test/worker.ts",
      miniflare: {
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: { [t.durable.binding]: { className: t.durable.className, useSQLite: true } },
        queueProducers: { [t.queue.binding]: { queueName: t.queue.name } },
        queueConsumers: { [t.queue.name]: { maxBatchSize: 4, maxBatchTimeout: 0.05, maxRetries: 5 } },
        bindings: {
          SHARD_COUNT: String(t.shardCount),
          SLATE_CONFIG: JSON.stringify({ groupDelayMs: 1, idleFlushMs: 200 }),
          SLATE_API_TOKENS: "[]",
          ANALYTICS_TEAM: "7",
          ANALYTICS_WRITE_TOKEN: "shop-writer",
          ANALYTICS_READ_TOKEN: "shop-reader",
        },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 60_000 },
});
