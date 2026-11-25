/**
 * Analytics POC Alchemy stack (local `alchemy dev` ONLY). Composes the engine's
 * shard owners with the Iceberg catalog objects and the export coordinators.
 * Start it with `pnpm --filter @slate/product-analytics-poc dev` (scripts/dev.ts),
 * which uses the engine's credential-free local launcher.
 */
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";
import { topology as t } from "./infra/topology.ts";
import type { ExportCoordinator, IcebergCatalogDO, IdentityMaterializer, LayoutCompactor, ShardOwner } from "./src/worker.ts";

if (process.env.SLATE_LOCAL_ONLY !== "1") throw new Error("the analytics POC is local-only: start it with `pnpm dev` (alchemy dev under the local launcher); deploy is not supported.");

const instance = (process.env.SLATE_INSTANCE ?? "dev").replace(/[^a-z0-9-]/g, "-");
const port = Number(process.env.SLATE_PORT ?? 1338);

export const Bucket = Cloudflare.R2.Bucket("AnalyticsBucket", { name: `${t.bucket.name}-${instance}` });
export const CompactionQueue = Cloudflare.Queues.Queue("AnalyticsCompactionQueue", { name: `${t.queue.name}-${instance}` });
export const Shard = Cloudflare.DurableObject<ShardOwner>(t.durable.className, { className: t.durable.className });
export const Catalog = Cloudflare.DurableObject<IcebergCatalogDO>(t.catalog.className, { className: t.catalog.className });
export const Exporter = Cloudflare.DurableObject<ExportCoordinator>(t.exporter.className, { className: t.exporter.className });
export const Compactor = Cloudflare.DurableObject<LayoutCompactor>(t.compactor.className, { className: t.compactor.className });
export const IdentityDO = Cloudflare.DurableObject<IdentityMaterializer>(t.identity.className, { className: t.identity.className });

export const Api = Cloudflare.Worker("AnalyticsApi", {
  name: `${t.worker}-${instance}`,
  main: t.main,
  compatibility: { date: t.compatibilityDate },
  dev: { port },
  env: {
    [t.bucket.binding]: Bucket,
    [t.queue.binding]: CompactionQueue,
    [t.durable.binding]: Shard,
    [t.catalog.binding]: Catalog,
    [t.exporter.binding]: Exporter,
    [t.compactor.binding]: Compactor,
    [t.identity.binding]: IdentityDO,
    CATALOG_WAREHOUSE: `s3://${t.bucket.name}-${instance}`,
    SHARD_COUNT: String(t.shardCount),
    SLATE_CONFIG: process.env.SLATE_CONFIG ?? "{}",
    SLATE_API_TOKENS: process.env.SLATE_API_TOKENS ?? "[]",
    TEST_HOOKS: process.env.SLATE_TEST_HOOKS === "1" ? "1" : "0",
    ANALYTICS_TAIL_EVICTION: process.env.ANALYTICS_TAIL_EVICTION ?? "0",
    EXPORT_IDLE_MS: process.env.EXPORT_IDLE_MS ?? "2000",
    EXPORT_TUNING: process.env.EXPORT_TUNING ?? "{}",
    // lake-compute (Rust): in local development a Docker container reached by URL, reading
    // and writing this Worker's emulated R2 through the dev-only /__lake-s3 route.
    ...(process.env.LAKE_COMPUTE_URL ? { LAKE_COMPUTE_URL: process.env.LAKE_COMPUTE_URL, LAKE_COMPUTE_TOKEN: process.env.LAKE_COMPUTE_TOKEN ?? "" } : {}),
    ...(process.env.LAKE_GATEWAY_KEY ? { LAKE_GATEWAY_KEY: process.env.LAKE_GATEWAY_KEY } : {}),
    R2_GATEWAY_BUCKETS: JSON.stringify({ [`${t.bucket.name}-${instance}`]: t.bucket.binding }),
    COMPACT_INTERVAL_MS: process.env.COMPACT_INTERVAL_MS ?? "600000",
    COMPACT_MIN_FILES: process.env.COMPACT_MIN_FILES ?? "8",
    ...(process.env.COMPACT_SNAPSHOT_AGE_MS ? { COMPACT_SNAPSHOT_AGE_MS: process.env.COMPACT_SNAPSHOT_AGE_MS } : {}),
    ...(process.env.COMPACT_FILE_GRACE_MS ? { COMPACT_FILE_GRACE_MS: process.env.COMPACT_FILE_GRACE_MS } : {}),
  },
});

export default Alchemy.Stack(
  t.stack,
  { providers: Cloudflare.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const queue = yield* CompactionQueue;
    const worker = yield* Api;
    yield* Cloudflare.Queues.Consumer("AnalyticsCompactionConsumer", { queueId: queue.queueId, scriptName: worker.workerName, settings: { batchSize: 4, maxRetries: 5, maxWaitTimeMs: 50 } });
    // The self-serve insights (BI) app, when a team and its tokens are configured: Foldkit
    // client build + a Worker forwarding /api to this stack's insights API (tokens stay server side).
    if (!process.env.BI_TEAM) return { url: worker.url.as<string>(), instance };
    const bi = yield* Cloudflare.Website.Foldkit("InsightsWeb", {
      name: `slate-insights-${instance}`,
      rootDir: "../insights-web",
      main: "src/worker.ts",
      env: { ANALYTICS: worker, BI_TEAM: process.env.BI_TEAM, BI_READ_TOKEN: process.env.BI_READ_TOKEN ?? "", BI_WRITE_TOKEN: process.env.BI_WRITE_TOKEN ?? "" },
      assets: { runWorkerFirst: ["/api/*"], notFoundHandling: "single-page-application" },
      dev: { port: Number(process.env.BI_PORT ?? port + 2) },
    });
    return { url: worker.url.as<string>(), bi: bi.url.as<string>(), instance };
  }),
);
