/** Worker/DO-side handles to the lake: object store, in-Worker catalog client, appender, lake-compute. */
import { IcebergAppender, RestCatalogClient } from "@slate/lake-iceberg";
import { catalogHttpLayer } from "@slate/lake-iceberg/catalog/worker";
import { lakeCompute } from "@slate/lake-iceberg/compute/container";
import { r2Store } from "@slate/lsm-r2-db";
import { shardClient } from "@slate/lsm-r2-db/cloudflare";
import { Effect } from "effect";
import { FetchHttpClient } from "effect/http";
import type { TailPort } from "./fresh-query.ts";
import { NAMESPACE, TABLE } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

/** Store, catalog client (requests go straight to the catalog DOs) and appender for the events table. */
export function lakeHandles(env: AnalyticsEnv, creds?: { clientId: string; clientSecret: string }) {
  return Effect.gen(function* () {
    const wh = (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");
    const keyFor = (u: string) => u.slice(wh.length + 1);
    const store = r2Store(env.SLATE_BUCKET);
    const c = creds ?? (env.EXPORTER_CLIENT_ID ? { clientId: env.EXPORTER_CLIENT_ID, clientSecret: env.EXPORTER_CLIENT_SECRET ?? "" } : undefined);
    const catalog = yield* RestCatalogClient.make("http://catalog/iceberg", c).pipe(Effect.provide(catalogHttpLayer(env)));
    const appender = new IcebergAppender(store, keyFor, catalog, NAMESPACE, TABLE);
    return { store, keyFor, catalog, appender };
  });
}

/** lake-compute: a URL (local Docker container in development) or the container-backed DO binding. */
export const computeFor = (env: AnalyticsEnv) => lakeCompute({ url: env.LAKE_COMPUTE_URL, token: env.LAKE_COMPUTE_TOKEN, binding: env.LAKE_COMPUTE }).pipe(Effect.provide(FetchHttpClient.layer));
export const computeConfigured = (env: AnalyticsEnv) => Boolean(env.LAKE_COMPUTE_URL || env.LAKE_COMPUTE);

/** TailPort over shard-owner RPCs. */
export function shardTailPort(env: AnalyticsEnv): TailPort {
  return {
    pin: (s, minSeq) => shardClient(env, s).createSnapshot(5 * 60_000, minSeq),
    release: (s, id) => shardClient(env, s).releaseSnapshot(id),
    changes: (s, o) => shardClient(env, s).changes(o),
  };
}
