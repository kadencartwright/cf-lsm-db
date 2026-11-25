/**
 * Warehouse-sources host Worker. Composition only: the generic engine host
 * (@slate/lsm-r2-db/cloudflare), the generic Iceberg catalog
 * (@slate/lake-iceberg/catalog/worker), and this app's sync runners, projection
 * view and routes.
 *
 *   POST /warehouse/v1/sync/<source>.<table>   start continuous sync and run steps now (admin)
 *   POST /warehouse/v1/project                 apply pending changes to Iceberg now (admin)
 *   GET  /warehouse/v1/status                  checkpoints, sync + projection state, Iceberg snapshots (read)
 *   /iceberg/v1/...                            Iceberg REST catalog (pass-through)
 *   everything else                            the engine API (/v1, /admin, /test)
 */
import { DurableObject } from "cloudflare:workers";
import { RestCatalogClient } from "@slate/lake-iceberg";
import { type CatalogEnv, catalogHttpLayer, IcebergCatalogDO, routeCatalog } from "@slate/lake-iceberg/catalog/worker";
import { r2Store, shardFor, utf8 } from "@slate/lsm-r2-db";
import {
  authenticate,
  backoffMs,
  createSlateHandler,
  describeCause,
  doStorage,
  type Env as EngineEnv,
  json,
  requireRole,
  respond,
  ShardOwner,
  shardClient,
  singleFlight,
  ViewRunner,
  type ViewDefinition,
  viewInstanceName,
  WorkerEnv,
} from "@slate/lsm-r2-db/cloudflare";
import { Effect } from "effect";
import { FetchHttpClient, HttpRouter, HttpServerRequest } from "effect/http";
import { saasSource, type Source } from "./connector.ts";
import { projectBatch } from "./project.ts";
import { readCheckpoint, type SyncStep, syncStep } from "./sync.ts";
import { domain, icebergTable, NAMESPACE, SAAS_TABLES, type TableDef, tablesByDomain } from "./tables.ts";

export { IcebergCatalogDO, ShardOwner };

export interface WarehouseEnv extends EngineEnv, CatalogEnv {
  SYNC: DurableObjectNamespace<SyncRunner>;
  PROJECTION: DurableObjectNamespace<WarehouseProjection>;
  /** The SaaS API (base URL + key). A service binding `SAAS` takes precedence over the URL's network fetch. */
  SAAS_URL?: string;
  SAAS_API_KEY?: string;
  SAAS?: Fetcher;
  /** Poll interval of a caught-up sync (ms, default 60 s). */
  SYNC_INTERVAL_MS?: string;
}

const TABLES = tablesByDomain(SAAS_TABLES);
const PROJECTION_VIEW = "wh-projection";
const shards = (env: WarehouseEnv) => Number(env.SHARD_COUNT ?? "4");
/** The shard holding a table's ordering domain. */
const shardOfTable = (env: WarehouseEnv, t: TableDef) => shardFor(utf8(`${domain(t)}/x`), shards(env));
const projection = (env: WarehouseEnv, shard: number) => env.PROJECTION.getByName(viewInstanceName(PROJECTION_VIEW, shard));
const syncRunner = (env: WarehouseEnv, t: TableDef) => env.SYNC.getByName(`sync:${domain(t)}`);

/** Iceberg handles for this environment (requests go straight to the catalog objects). */
const lakeOf = (env: WarehouseEnv) =>
  Effect.gen(function* () {
    const wh = (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");
    const catalog = yield* RestCatalogClient.make("http://catalog/iceberg").pipe(Effect.provide(catalogHttpLayer(env)));
    return { catalog, store: r2Store(env.SLATE_BUCKET), keyFor: (u: string) => u.slice(wh.length + 1) };
  });

// ---------------- sync: one runner per table ----------------

interface SyncBook {
  table: string | null;
  steps: number;
  upserts: number;
  deletes: number;
  requests: number;
  retries: number;
  attempts: number;
  lastError: string | null;
  lastOk: { at: number; seq: number | null; more: boolean } | null;
}

export class SyncRunner extends DurableObject<WarehouseEnv> {
  private book: SyncBook | null = null;
  private readonly storage = doStorage(this.ctx);
  private readonly flight = singleFlight<boolean | "error">();

  /** The source's HTTP transport: a service binding if configured, else the network. Overridable (tests). */
  protected sourceFetch(): typeof fetch {
    const binding = this.env.SAAS;
    return binding ? (((u: string | URL | Request, i?: RequestInit) => binding.fetch(u as string, i)) as typeof fetch) : fetch;
  }

  private source(): Effect.Effect<Source> {
    return saasSource({ baseUrl: this.env.SAAS_URL ?? "http://saas", apiKey: this.env.SAAS_API_KEY ?? "" }).pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, this.sourceFetch()),
    );
  }

  private load(table?: string) {
    return Effect.gen({ self: this }, function* () {
      this.book ??= (yield* this.storage.get<SyncBook>("book")) ?? { table: null, steps: 0, upserts: 0, deletes: 0, requests: 0, retries: 0, attempts: 0, lastError: null, lastOk: null };
      if (table !== undefined) this.book.table = table;
      return this.book;
    });
  }
  private save() {
    return Effect.suspend(() => this.storage.put("book", this.book));
  }

  /** One step (single flight); failures are recorded and reported as "error". */
  private step() {
    return this.flight(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        const t = b.table ? TABLES.get(b.table) : undefined;
        if (!t) return false;
        const env = this.env;
        const r = yield* Effect.result(
          Effect.gen({ self: this }, function* () {
            const s = yield* syncStep(t, yield* this.source(), shardClient(env, shardOfTable(env, t)));
            // New rows in the DB: make sure the projection runs soon.
            if (s.seq !== null) yield* Effect.promise(() => projection(env, shardOfTable(env, t)).poke(shardOfTable(env, t)));
            return s;
          }),
        );
        if (r._tag === "Failure") {
          b.attempts++;
          b.lastError = describeCause(r.failure);
        } else {
          const s: SyncStep = r.success;
          Object.assign(b, { steps: b.steps + 1, upserts: b.upserts + s.upserts, deletes: b.deletes + s.deletes, requests: b.requests + s.requests, retries: b.retries + s.retries, attempts: 0, lastError: null, lastOk: { at: Date.now(), seq: s.seq, more: s.more } });
        }
        yield* this.save();
        return r._tag === "Success" ? r.success.more : "error";
      }),
    );
  }

  /** Continuous sync: keep an alarm armed. */
  override alarm() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        if (!b.table) return;
        const r = yield* this.step();
        const delay = r === "error" ? backoffMs(b.attempts) : r ? 5 : Number(this.env.SYNC_INTERVAL_MS ?? 60_000);
        yield* this.storage.setAlarm(Date.now() + delay);
      }),
    );
  }

  /** Bind this runner to `table`, arm the alarm, and run up to `maxSteps` steps now. */
  sync(table: string, maxSteps = 200) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(table);
        yield* this.save();
        if ((yield* this.storage.getAlarm) === null) yield* this.storage.setAlarm(Date.now() + Number(this.env.SYNC_INTERVAL_MS ?? 60_000));
        for (let i = 0; i < maxSteps; i++) {
          const r = yield* this.step();
          if (r === "error") return { steps: i, error: b.lastError };
          if (!r) return { steps: i + 1, error: null };
        }
        return { steps: maxSteps, error: null };
      }),
    );
  }

  status() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        return { ...(yield* this.load()), alarmAt: yield* this.storage.getAlarm };
      }),
    );
  }
}

// ---------------- projection: one ViewRunner per shard over every wh: table ----------------

export class WarehouseProjection extends ViewRunner<WarehouseEnv, unknown> {
  protected override idleMs = 500;
  protected view(): ViewDefinition<unknown> {
    const env = this.env;
    return {
      name: PROJECTION_VIEW,
      prefix: utf8("wh:"),
      maxSeqs: 500,
      // External side effect (Iceberg commits) only; idempotent by construction (rebuilt buckets).
      apply: (batch, read) => lakeOf(env).pipe(Effect.flatMap((lake) => projectBatch(batch, TABLES, read, lake)), Effect.as([])),
    };
  }
}

// ---------------- routes ----------------

const warehouseEnv = WorkerEnv.pipe(Effect.map((e) => e as WarehouseEnv));
const promise = <A>(f: () => Promise<A>) => Effect.promise(f);

const warehouse = Effect.gen(function* () {
  const env = yield* warehouseEnv;
  const req = yield* HttpServerRequest.HttpServerRequest;
  const parts = new URL(req.url, "http://slate").pathname.split("/").filter(Boolean);
  const op = parts[2];
  if (req.method === "POST" && op === "sync" && parts[3]) {
    yield* requireRole("admin");
    const t = TABLES.get(`wh:${parts[3]}`);
    if (!t) return json({ error: "NotFound", message: `unknown table ${parts[3]}` }, 404);
    return json(yield* promise(() => syncRunner(env, t).sync(domain(t))));
  }
  if (req.method === "POST" && op === "project") {
    yield* requireRole("admin");
    const out: Record<string, unknown> = {};
    for (const s of new Set([...TABLES.values()].map((t) => shardOfTable(env, t)))) out[s] = yield* promise(() => projection(env, s).drain(s));
    return json(out);
  }
  if (req.method === "GET" && op === "status") {
    yield* requireRole("read");
    const lake = yield* lakeOf(env);
    const tables = [];
    for (const t of TABLES.values()) {
      const shard = shardOfTable(env, t);
      const loaded = yield* lake.catalog.loadTable(NAMESPACE, icebergTable(t));
      const head = loaded?.metadata.snapshots?.find((s: { "snapshot-id": number }) => s["snapshot-id"] === loaded.metadata["current-snapshot-id"]);
      tables.push({
        table: domain(t),
        shard,
        checkpoint: yield* readCheckpoint(t, shardClient(env, shard)),
        sync: yield* promise(() => syncRunner(env, t).status()),
        iceberg: loaded ? { table: `${NAMESPACE}.${icebergTable(t)}`, snapshots: loaded.metadata.snapshots.length, records: Number(head?.summary?.["total-records"] ?? 0), files: Number(head?.summary?.["total-data-files"] ?? 0), asOfSeq: Number(head?.summary?.["wh.as_of_seq"] ?? 0) } : null,
      });
    }
    const views: Record<string, unknown> = {};
    for (const s of new Set(tables.map((t) => t.shard))) views[s] = yield* promise(() => projection(env, s).status());
    return json({ tables, projection: views });
  }
  return json({ error: "NotFound" }, 404);
});

/** /iceberg/* → the catalog objects, web Request/Response untouched (engine admin token unless the catalog has its own auth). */
const passthrough = (req: Request, env: WarehouseEnv): Effect.Effect<Response | null> => {
  if (!new URL(req.url).pathname.startsWith("/iceberg/")) return Effect.succeed(null);
  return Effect.gen(function* () {
    if (!env.CATALOG_AUTH_SECRET) yield* authenticate(req.headers.get("authorization"), env.SLATE_API_TOKENS, "admin");
    return yield* routeCatalog(req, env);
  }).pipe(Effect.catch((x) => Effect.succeed(Response.json({ error: x._tag, message: x.message }, { status: x._tag === "Unauthorized" ? 401 : 403 }))));
};

export default createSlateHandler<WarehouseEnv>({ routes: HttpRouter.add("*", "/warehouse/v1/*", respond(warehouse)), passthrough, health: () => ({ app: "warehouse-sources" }) });
