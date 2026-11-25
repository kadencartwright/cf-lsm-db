/** Worker/DO-side handles to the lake: object store, in-Worker catalog client, appender, lake-compute. */
import { IcebergAppender, RestCatalogClient } from "@slate/lake-iceberg";
import { routeCatalog } from "@slate/lake-iceberg/catalog/worker";
import { lakeCompute } from "@slate/lake-iceberg/compute/container";
import { R2Store } from "@slate/lsm-r2-db";
import { shardStub, unwrapRpc } from "@slate/lsm-r2-db/cloudflare";
import type { TailPort } from "./fresh-query.ts";
import { NAMESPACE, TABLE } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

export function lakeHandles(env: AnalyticsEnv, creds?: { clientId: string; clientSecret: string }) {
  const wh = (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");
  const keyFor = (u: string) => u.slice(wh.length + 1);
  const store = new R2Store(env.SLATE_BUCKET);
  const c = creds ?? (env.EXPORTER_CLIENT_ID ? { clientId: env.EXPORTER_CLIENT_ID, clientSecret: env.EXPORTER_CLIENT_SECRET ?? "" } : undefined);
  const catalog = new RestCatalogClient("http://catalog/iceberg", c, ((url: string, init?: RequestInit) => routeCatalog(new Request(url, init), env)) as typeof fetch);
  const appender = new IcebergAppender(store, keyFor, catalog, NAMESPACE, TABLE);
  return { store, keyFor, catalog, appender };
}

/** lake-compute: a URL (local Docker container in development) or the container-backed DO binding. */
export const computeFor = (env: AnalyticsEnv) => lakeCompute({ url: env.LAKE_COMPUTE_URL, token: env.LAKE_COMPUTE_TOKEN, binding: env.LAKE_COMPUTE });
export const computeConfigured = (env: AnalyticsEnv) => Boolean(env.LAKE_COMPUTE_URL || env.LAKE_COMPUTE);

/** TailPort over shard-owner RPCs. */
export function shardTailPort(env: AnalyticsEnv): TailPort {
  return {
    pin: async (s, minSeq) => (await unwrapRpc(shardStub(env, s).createSnapshot(s, 5 * 60_000, minSeq))) as { id: string; seq: number },
    release: (s, id) => unwrapRpc(shardStub(env, s).releaseSnapshot(s, id)),
    changes: async (s, o) => (await unwrapRpc(shardStub(env, s).changes(s, o))) as Awaited<ReturnType<TailPort["changes"]>>,
  };
}
