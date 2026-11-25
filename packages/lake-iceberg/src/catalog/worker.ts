/**
 * Cloudflare host for the hand-rolled Iceberg REST catalog: the API Worker
 * forwards `/iceberg/v1/...` here. Table-scoped requests go to one Durable
 * Object per table (serializing that table's commits in one place); everything
 * else goes to a "root" object. Durability is entirely in R2 (the numbered
 * pointer chain + metadata files); DO memory only caches head pointers.
 */
import { DurableObject } from "cloudflare:workers";
import { R2Store } from "@slate/lsm-r2-db";
import { type CatalogEnvVars, catalogOptionsFromEnv } from "./config.ts";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog } from "./core.ts";

export interface CatalogEnv extends CatalogEnvVars {
  SLATE_BUCKET: R2Bucket;
  ICEBERG_CATALOG: DurableObjectNamespace<IcebergCatalogDO>;
  /** Iceberg warehouse URI that maps onto SLATE_BUCKET, e.g. s3://slate-local-data */
  CATALOG_WAREHOUSE?: string;
}

const warehouseOf = (env: CatalogEnv) => (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");

export function handlerOptions(env: CatalogEnv, store = new R2Store(env.SLATE_BUCKET)): HandlerOptions {
  const wh = warehouseOf(env);
  return catalogOptionsFromEnv(env, store, { prefixFor: (loc) => (loc.startsWith(wh + "/") ? loc.slice(wh.length + 1) : "") });
}

export class IcebergCatalogDO extends DurableObject<CatalogEnv> {
  private cat: IcebergCatalog;
  private opts: HandlerOptions;
  constructor(ctx: DurableObjectState, env: CatalogEnv) {
    super(ctx, env);
    const wh = warehouseOf(env);
    const store = new R2Store(env.SLATE_BUCKET);
    this.cat = new IcebergCatalog(store, { warehouse: `${wh}/iceberg`, keyFor: (uri) => uri.slice(wh.length + 1) });
    this.opts = handlerOptions(env, store);
  }
  override async fetch(req: Request) {
    if (new URL(req.url).pathname === "/__stats") return Response.json(this.cat.stats);
    return handleCatalogRequest(this.cat, req, this.opts);
  }
}

/** Route `/iceberg/...` to the right catalog object. */
export function routeCatalog(req: Request, env: CatalogEnv): Promise<Response> {
  const u = new URL(req.url);
  const rest = u.pathname.replace(/^\/iceberg/, "");
  const parts = rest.split("/").filter(Boolean).map(decodeURIComponent);
  // Table/view-scoped requests → that object's DO; renames/transactions/namespaces/tokens → root.
  const i = parts.findIndex((p) => p === "tables" || p === "views");
  const name = i >= 2 && parts[i + 1] ? `${parts[i] === "tables" ? "t" : "v"}:${parts[i - 1]}.${parts[i + 1]}` : "root";
  const target = new Request(new URL(rest + u.search, "http://catalog"), req);
  return env.ICEBERG_CATALOG.get(env.ICEBERG_CATALOG.idFromName(name)).fetch(target);
}
