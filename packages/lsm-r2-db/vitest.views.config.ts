/** ViewRunner contract tests inside workerd (engine host + a toy view). */
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";
import { topology as t } from "./infra/topology.ts";
import { testEngineConfig, testTokens } from "./vitest.config.ts";

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./test/views-worker.ts",
      miniflare: {
        compatibilityDate: t.compatibilityDate,
        r2Buckets: { [t.bucket.binding]: t.bucket.name },
        durableObjects: { [t.durable.binding]: { className: t.durable.className, useSQLite: true }, SUM_VIEW: { className: "SumView", useSQLite: true } },
        queueProducers: { [t.queue.binding]: { queueName: t.queue.name } },
        queueConsumers: { [t.queue.name]: { maxBatchSize: 4, maxBatchTimeout: 0.05, maxRetries: 5 } },
        bindings: { SHARD_COUNT: String(t.shardCount), TEST_HOOKS: "1", SLATE_CONFIG: JSON.stringify(testEngineConfig), SLATE_API_TOKENS: JSON.stringify(testTokens) },
      },
    }),
  ],
  test: { include: ["test/views/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
