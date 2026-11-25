/**
 * Opt-in: the Rust lake-compute service as a Cloudflare Container under
 * Miniflare (local Docker). Needs Docker and the image:
 *   pnpm --filter @slate/lake-iceberg compute:image && pnpm --filter @slate/lake-iceberg test:container
 */
import { cloudflareTest } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";

export default defineConfig({
  plugins: [
    cloudflareTest({
      main: "./test/container-worker.ts",
      miniflare: {
        compatibilityDate: "2026-10-01",
        r2Buckets: { LAKE_BUCKET: "slate-container-test", OTHER_BUCKET: "slate-container-other" },
        durableObjects: { LAKE_COMPUTE: { className: "LakeComputeContainer", useSQLite: true, container: { imageName: "slate-lake-compute:local" } } },
        bindings: { R2_GATEWAY_BUCKETS: JSON.stringify({ warehouse: "LAKE_BUCKET" }), COMPUTE_TOKEN: "container-test-token" },
      },
    }),
  ],
  test: { include: ["test/container/**/*.test.ts"], testTimeout: 180_000, hookTimeout: 120_000 },
});
