/**
 * Cloudflare host for the hand-rolled Iceberg REST catalog: the API Worker
 * forwards `/iceberg/v1/...` here. Table-scoped requests go to one Durable
 * Object per table (serializing that table's commits in one place); everything
 * else goes to a "root" object. Durability is entirely in R2 (the numbered
 * pointer chain + metadata files); DO memory only caches head pointers.
 */
import { DurableObject } from "cloudflare:workers";
import { R2Store } from "../core/store.ts";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog, type Role } from "./core.ts";

export interface CatalogEnv {
  SLATE_BUCKET: R2Bucket;
  ICEBERG_CATALOG: DurableObjectNamespace<IcebergCatalogDO>;
  /** Iceberg warehouse URI that maps onto SLATE_BUCKET, e.g. s3://slate-local-data */
  CATALOG_WAREHOUSE?: string;
  /** Require OAuth2 bearer tokens: HMAC secret + "id:secret:role,..." clients (use Worker secrets). */
  CATALOG_AUTH_SECRET?: string;
  CATALOG_CLIENTS?: string;
  /**
   * Credential vending. Production must mint short-lived R2 credentials scoped to the table
   * prefix (Cloudflare API: POST /accounts/{account}/r2/temp-access-credentials with
   * parentAccessKeyId + prefixes + ttlSeconds). This host only vends the static keys given here,
   * which is acceptable for local testing and nothing else.
   */
  CATALOG_VEND_S3_ENDPOINT?: string;
  CATALOG_VEND_ACCESS_KEY_ID?: string;
  CATALOG_VEND_SECRET_ACCESS_KEY?: string;
}

export function handlerOptions(env: CatalogEnv): HandlerOptions {
  const o: HandlerOptions = {};
  if (env.CATALOG_AUTH_SECRET) {
    const clients: NonNullable<HandlerOptions["auth"]>["clients"] = {};
    for (const c of (env.CATALOG_CLIENTS ?? "").split(",").filter(Boolean)) {
      const [id, s, role] = c.split(":");
      clients[id!] = { secret: s!, role: (role ?? "read") as Role };
    }
    o.auth = { secret: env.CATALOG_AUTH_SECRET, clients };
  }
  if (env.CATALOG_VEND_ACCESS_KEY_ID && env.CATALOG_VEND_SECRET_ACCESS_KEY && env.CATALOG_VEND_S3_ENDPOINT)
    o.vend = { credentialsFor: () => ({ "s3.endpoint": env.CATALOG_VEND_S3_ENDPOINT!, "s3.access-key-id": env.CATALOG_VEND_ACCESS_KEY_ID!, "s3.secret-access-key": env.CATALOG_VEND_SECRET_ACCESS_KEY!, "s3.region": "auto" }) };
  return o;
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
    return handleCatalogRequest(this.cat, req, handlerOptions(this.env));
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
