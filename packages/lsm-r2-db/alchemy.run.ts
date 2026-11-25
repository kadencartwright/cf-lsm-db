/**
 * Engine-only Alchemy stack (no application layer, no catalog, no codecs).
 * Intended ONLY for `alchemy dev` (local emulation: workerd +
 * local R2/Queue simulators, `dev:`-prefixed resource ids, local state file).
 * Use the scripts in ./scripts, which run Alchemy with an isolated HOME, no
 * credentials and CI=true. `alchemy deploy` is intentionally refused below.
 *
 * SLATE_INSTANCE selects an isolated fixture (worker/bucket/queue names, so its
 * DO SQLite directory and R2 data never collide with other fixtures).
 */
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";
import { topology as t } from "./infra/topology.ts";
import type { ShardOwner } from "./src/cloudflare/worker.ts";

// Guard: only the local launcher (scripts/local.ts) sets this, together with an
// isolated credential-free HOME and CI=true. Running `alchemy deploy` directly fails here.
if (process.env.SLATE_LOCAL_ONLY !== "1")
  throw new Error("cloudflare-slate is local-only: start it with `pnpm dev` (alchemy dev under scripts/local.ts); deploy is not supported.");

const instance = (process.env.SLATE_INSTANCE ?? "dev").replace(/[^a-z0-9-]/g, "-");
const port = Number(process.env.SLATE_PORT ?? 1337);

export const Bucket = Cloudflare.R2.Bucket("SlateBucket", { name: `${t.bucket.name}-${instance}` });
export const CompactionQueue = Cloudflare.Queues.Queue("CompactionQueue", { name: `${t.queue.name}-${instance}` });
export const Shard = Cloudflare.DurableObject<ShardOwner>(t.durable.className, { className: t.durable.className });

export const Api = Cloudflare.Worker("SlateApi", {
  name: `${t.worker}-${instance}`,
  main: t.main,
  compatibility: { date: t.compatibilityDate },
  dev: { port },
  env: {
    [t.bucket.binding]: Bucket,
    [t.queue.binding]: CompactionQueue,
    [t.durable.binding]: Shard,
    SHARD_COUNT: String(t.shardCount),
    SLATE_CONFIG: process.env.SLATE_CONFIG ?? "{}",
    TEST_HOOKS: process.env.SLATE_TEST_HOOKS === "1" ? "1" : "0",
    // Experimental persistent range tier (off unless set; see src/cloudflare/range-cache.ts).
    SLATE_RANGE_CACHE: process.env.SLATE_RANGE_CACHE ?? "",
    // Token hashes only (the launcher generates a per-fixture dev token).
    SLATE_API_TOKENS: process.env.SLATE_API_TOKENS ?? "[]",
  },
});

export default Alchemy.Stack(
  t.stack,
  { providers: Cloudflare.providers(), state: Alchemy.localState() },
  Effect.gen(function* () {
    const queue = yield* CompactionQueue;
    const worker = yield* Api;
    yield* Cloudflare.Queues.Consumer("CompactionConsumer", {
      queueId: queue.queueId,
      scriptName: worker.workerName,
      settings: { batchSize: 4, maxRetries: 5, maxWaitTimeMs: 50 },
    });
    return { url: worker.url.as<string>(), instance };
  }),
);
