/** Catalog Durable Objects over emulated R2 (workerd). */
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./test/worker.ts",
      miniflare: {
        compatibilityDate: "2026-10-01",
        r2Buckets: { SLATE_BUCKET: "slate-local-data" },
        durableObjects: { ICEBERG_CATALOG: { className: "IcebergCatalogDO", useSQLite: true } },
        bindings: { CATALOG_WAREHOUSE: "s3://slate-local-data" },
      },
    }),
  ],
  test: { include: ["test/workers/**/*.test.ts"], testTimeout: 120_000, hookTimeout: 60_000 },
});
