/**
 * Shop stack (local `alchemy dev` ONLY): the shop API Worker (its own engine
 * shards over R2 + DOs + compaction queue) and the Foldkit storefront, whose
 * Worker forwards /api to the API over a service binding. The analytics stack
 * runs separately; the shop reaches it by URL (ANALYTICS_URL).
 * Start it with `pnpm --filter @slate/shop demo` (or the engine's local launcher).
 */
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";
import { topology as t } from "./infra/topology.ts";
import type { ShardOwner } from "./src/worker.ts";

if (process.env.SLATE_LOCAL_ONLY !== "1") throw new Error("the shop demo is local-only: start it through the local launcher; deploy is not supported.");

const instance = (process.env.SLATE_INSTANCE ?? "dev").replace(/[^a-z0-9-]/g, "-");
const port = Number(process.env.SLATE_PORT ?? 1340);
const webPort = Number(process.env.SHOP_WEB_PORT ?? port + 1);

export const Bucket = Cloudflare.R2.Bucket("ShopBucket", { name: `${t.bucket.name}-${instance}` });
export const CompactionQueue = Cloudflare.Queues.Queue("ShopCompactionQueue", { name: `${t.queue.name}-${instance}` });
export const Shard = Cloudflare.DurableObject<ShardOwner>(t.durable.className, { className: t.durable.className });

export const Api = Cloudflare.Worker("ShopApi", {
  name: `${t.api.worker}-${instance}`,
  main: t.api.main,
  compatibility: { date: t.compatibilityDate },
  dev: { port },
  env: {
    [t.bucket.binding]: Bucket,
    [t.queue.binding]: CompactionQueue,
    [t.durable.binding]: Shard,
    SHARD_COUNT: String(t.shardCount),
    SLATE_CONFIG: process.env.SLATE_CONFIG ?? "{}",
    SLATE_API_TOKENS: process.env.SLATE_API_TOKENS ?? "[]",
    TEST_HOOKS: "0",
    SHOP_BACKFILL: process.env.SHOP_BACKFILL === "1" ? "1" : "0",
    ...(process.env.ANALYTICS_URL
      ? {
          ANALYTICS_URL: process.env.ANALYTICS_URL,
          ANALYTICS_TEAM: process.env.ANALYTICS_TEAM ?? "1",
          ANALYTICS_WRITE_TOKEN: process.env.ANALYTICS_WRITE_TOKEN ?? "",
          ANALYTICS_READ_TOKEN: process.env.ANALYTICS_READ_TOKEN ?? "",
        }
      : {}),
  },
});

export default Alchemy.Stack(
  t.stack,
  { providers: Cloudflare.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const queue = yield* CompactionQueue;
    const api = yield* Api;
    yield* Cloudflare.Queues.Consumer("ShopCompactionConsumer", { queueId: queue.queueId, scriptName: api.workerName, settings: { batchSize: 4, maxRetries: 5, maxWaitTimeMs: 50 } });
    const web = yield* Cloudflare.Website.Foldkit("ShopWeb", {
      name: `${t.web.worker}-${instance}`,
      rootDir: t.web.rootDir,
      main: "src/worker.ts",
      env: { SHOP_API: api },
      assets: { runWorkerFirst: ["/api", "/api/*"], notFoundHandling: "single-page-application" },
      dev: { port: webPort },
    });
    return { url: api.url.as<string>(), web: web.url.as<string>(), instance };
  }),
);
