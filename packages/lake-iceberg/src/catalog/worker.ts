/**
 * Cloudflare host for the hand-rolled Iceberg REST catalog: the API Worker
 * forwards `/iceberg/v1/...` here. Table-scoped requests go to one Durable
 * Object per table (serializing that table's commits in one place); everything
 * else goes to a "root" object. Durability is entirely in R2 (the numbered
 * pointer chain + metadata files); DO memory only caches head pointers.
 */
import { DurableObject } from "cloudflare:workers";
import { type ObjectStoreShape, r2Store } from "@slate/lsm-r2-db";
import { Effect, Layer } from "effect";
import { FetchHttpClient } from "effect/http";
import { type CatalogEnvVars, catalogOptionsFromEnv } from "./config.ts";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog } from "./core.ts";

export interface CatalogEnv extends CatalogEnvVars {
  SLATE_BUCKET: R2Bucket;
  ICEBERG_CATALOG: DurableObjectNamespace<IcebergCatalogDO>;
  /** Iceberg warehouse URI that maps onto SLATE_BUCKET, e.g. s3://slate-local-data */
  CATALOG_WAREHOUSE?: string;
}

const warehouseOf = (env: CatalogEnv) => (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");

/** Handler options for this environment (credential vending uses fetch). */
export function handlerOptions(env: CatalogEnv, store: ObjectStoreShape = r2Store(env.SLATE_BUCKET)): Effect.Effect<HandlerOptions> {
  const wh = warehouseOf(env);
  return catalogOptionsFromEnv(env, store, { prefixFor: (loc) => (loc.startsWith(wh + "/") ? loc.slice(wh.length + 1) : "") }).pipe(Effect.provide(FetchHttpClient.layer));
}

export class IcebergCatalogDO extends DurableObject<CatalogEnv> {
  private cat: IcebergCatalog;
  private opts: Promise<HandlerOptions>;
  constructor(ctx: DurableObjectState, env: CatalogEnv) {
    super(ctx, env);
    const wh = warehouseOf(env);
    const store = r2Store(env.SLATE_BUCKET);
    this.cat = new IcebergCatalog(store, { warehouse: `${wh}/iceberg`, keyFor: (uri) => uri.slice(wh.length + 1) });
    this.opts = Effect.runPromise(handlerOptions(env, store));
  }
  override fetch(req: Request): Promise<Response> {
    if (new URL(req.url).pathname === "/__stats") return Promise.resolve(Response.json(this.cat.stats));
    return Effect.runPromise(Effect.flatMap(Effect.promise(() => this.opts), (opts) => handleCatalogRequest(this.cat, req, opts)));
  }
}

/** Route `/iceberg/...` to the right catalog object. */
export function routeCatalog(req: Request, env: CatalogEnv): Effect.Effect<Response> {
  const u = new URL(req.url);
  const rest = u.pathname.replace(/^\/iceberg/, "");
  const parts = rest.split("/").filter(Boolean).map(decodeURIComponent);
  // Table/view-scoped requests → that object's DO; renames/transactions/namespaces/tokens → root.
  const i = parts.findIndex((p) => p === "tables" || p === "views");
  const name = i >= 2 && parts[i + 1] ? `${parts[i] === "tables" ? "t" : "v"}:${parts[i - 1]}.${parts[i + 1]}` : "root";
  const target = new Request(new URL(rest + u.search, "http://catalog"), req);
  return Effect.promise(() => env.ICEBERG_CATALOG.get(env.ICEBERG_CATALOG.idFromName(name)).fetch(target));
}

/**
 * An `HttpClient` layer whose requests go straight to the catalog Durable
 * Objects (no network hop): use it to run a `RestCatalogClient` inside the Worker.
 */
export const catalogHttpLayer = (env: CatalogEnv) =>
  FetchHttpClient.layer.pipe(Layer.provide(Layer.succeed(FetchHttpClient.Fetch, ((url: string | URL | Request, init?: RequestInit) => Effect.runPromise(routeCatalog(new Request(url, init), env))) as typeof fetch)));
