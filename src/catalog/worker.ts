/**
 * Cloudflare host for the hand-rolled Iceberg REST catalog: the API Worker
 * forwards `/iceberg/v1/...` here. Table-scoped requests go to one Durable
 * Object per table (serializing that table's commits in one place); everything
 * else goes to a "root" object. Durability is entirely in R2 (the numbered
 * pointer chain + metadata files); DO memory only caches head pointers.
 */
import { DurableObject } from "cloudflare:workers";
import { R2Store } from "../core/store.ts";
import { handleCatalogRequest, IcebergCatalog } from "./core.ts";

export interface CatalogEnv {
  SLATE_BUCKET: R2Bucket;
  ICEBERG_CATALOG: DurableObjectNamespace<IcebergCatalogDO>;
  /** Iceberg warehouse URI that maps onto SLATE_BUCKET, e.g. s3://slate-local-data */
  CATALOG_WAREHOUSE?: string;
}

export class IcebergCatalogDO extends DurableObject<CatalogEnv> {
  private cat: IcebergCatalog;
  constructor(ctx: DurableObjectState, env: CatalogEnv) {
    super(ctx, env);
    const wh = (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");
    this.cat = new IcebergCatalog(new R2Store(env.SLATE_BUCKET), { warehouse: `${wh}/iceberg`, keyFor: (uri) => uri.slice(wh.length + 1) });
  }
  override async fetch(req: Request) {
    if (new URL(req.url).pathname === "/__stats") return Response.json(this.cat.stats);
    return handleCatalogRequest(this.cat, req);
  }
}

/** Route `/iceberg/...` to the right catalog object. */
export function routeCatalog(req: Request, env: CatalogEnv): Promise<Response> {
  const u = new URL(req.url);
  const rest = u.pathname.replace(/^\/iceberg/, "");
  const parts = rest.split("/").filter(Boolean).map(decodeURIComponent);
  const i = parts.indexOf("tables");
  const name = i >= 0 && parts[i + 1] ? `t:${parts[i - 1]}.${parts[i + 1]}` : "root";
  const target = new Request(new URL(rest + u.search, "http://catalog"), req);
  return env.ICEBERG_CATALOG.get(env.ICEBERG_CATALOG.idFromName(name)).fetch(target);
}
