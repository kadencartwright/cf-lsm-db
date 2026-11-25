/**
 * Analytics POC host Worker. Composition only: the generic engine host
 * (@slate/lsm-r2-db/cloudflare), the generic Iceberg catalog
 * (@slate/lake-iceberg/catalog/worker), and this app's routes + export
 * coordinator. The engine itself is unchanged and unaware of any of it.
 *
 *   POST /analytics/v1/capture   {team, events: [...], requestId?}     (write)
 *   POST /analytics/v1/identify  {team, a, b}                          (write)
 *   GET  /analytics/v1/status                                          (read)
 *   POST /analytics/v1/export/<shard>   drain the shard's export now   (admin)
 *   POST /analytics/v1/query     {team, sql, setup?, receipts?}        (read)  fresh query: Iceberg ∪ DB tail,
 *                                SQL executed by lake-compute (Rust/DataFusion)
 *   POST /analytics/v1/compact   run layout compaction + maintenance now      (admin)
 *   GET  /analytics/v1/person?team=&distinct_id=   canonical person id          (read)
 *   /__lake-s3/...               DEV ONLY (LAKE_GATEWAY_KEY set): the R2 buckets in
 *                                R2_GATEWAY_BUCKETS over the S3 subset lake-compute uses,
 *                                for a local Docker container (in production the container's
 *                                outbound handler serves the same thing, no route exists)
 *   /iceberg/v1/...              Iceberg REST catalog (its own OAuth2 if
 *                                CATALOG_AUTH_SECRET is set, else engine admin token)
 *   everything else              the engine API (/v1, /admin, /test)
 */
import { type CatalogEnv, IcebergCatalogDO, routeCatalog } from "@slate/lake-iceberg/catalog/worker";
import { utf8 } from "@slate/lsm-r2-db";
import { authenticate, createSlateHandler, type Env as EngineEnv, ShardOwner, shardStub, unwrapRpc } from "@slate/lsm-r2-db/cloudflare";
import { shardFor } from "@slate/lsm-r2-db";
import { handleS3Gateway, type LakeComputeContainer } from "@slate/lake-iceberg/compute/container";
import { ExportCoordinator, type ShardStatus } from "./coordinator.ts";
import { FreshQuery } from "./fresh-query.ts";
import { Identity, type IdentityKV } from "./identity.ts";
import { computeConfigured, computeFor, lakeHandles, shardTailPort } from "./lake-env.ts";
import { LayoutCompactor } from "./layout.ts";
import { eventKey, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";

export { ExportCoordinator, IcebergCatalogDO, LayoutCompactor, ShardOwner };

export interface AnalyticsEnv extends EngineEnv, CatalogEnv {
  EXPORTER: DurableObjectNamespace<ExportCoordinator>;
  /** "1": install the opt-in retention policy that evicts exported events from the DB tail. */
  ANALYTICS_TAIL_EVICTION?: string;
  EXPORT_IDLE_MS?: string;
  EXPORT_TUNING?: string;
  EXPORTER_CLIENT_ID?: string;
  EXPORTER_CLIENT_SECRET?: string;
  COMPACTOR: DurableObjectNamespace<LayoutCompactor>;
  COMPACTOR_CLIENT_ID?: string;
  COMPACTOR_CLIENT_SECRET?: string;
  COMPACT_INTERVAL_MS?: string;
  COMPACT_MIN_FILES?: string;
  COMPACT_MAX_ROWS_PER_FILE?: string;
  COMPACT_SNAPSHOT_AGE_MS?: string;
  COMPACT_FILE_GRACE_MS?: string;
  /** lake-compute: a URL (development: local Docker container) or the container-backed DO. */
  LAKE_COMPUTE_URL?: string;
  LAKE_COMPUTE_TOKEN?: string;
  LAKE_COMPUTE?: DurableObjectNamespace<LakeComputeContainer>;
  /** Development only: enables /__lake-s3 for a local container; it signs with this access key id. */
  LAKE_GATEWAY_KEY?: string;
  /** {"<bucket>": "<R2 binding>"}: buckets lake-compute may read/write. */
  R2_GATEWAY_BUCKETS?: string;
}

const json = (v: unknown, status = 200) => Response.json(v, { status });
const coordinator = (env: AnalyticsEnv, shard: number) => env.EXPORTER.get(env.EXPORTER.idFromName(`export-${shard}`));
const shards = (env: AnalyticsEnv) => Number(env.SHARD_COUNT ?? "4");
/** Per-isolate poke throttle: at most one coordinator call per shard per second from each isolate. */
const lastPoke = new Map<number, number>();

interface CaptureEvent {
  event: string;
  distinct_id: string;
  timestamp?: number;
  uuid?: string;
  session_id?: string;
  properties?: Record<string, unknown>;
}

const compactor = (env: AnalyticsEnv) => env.COMPACTOR.get(env.COMPACTOR.idFromName(`layout-${NAMESPACE}.${TABLE}`));
/** Per-isolate: arm the compactor's alarm once (cheap idempotent call). */
let compactorArmed = false;

/** Identity facts on the owning shard (one routing segment per team). */
function identityKV(env: AnalyticsEnv): IdentityKV {
  return {
    put: (key, value, requestId) => unwrapRpc(shardStub(env, shardFor(key, shards(env))).write(shardFor(key, shards(env)), [{ kind: "put", key, value }], requestId)),
    async *scanKeys(prefix) {
      const s = shardFor(prefix, shards(env));
      const end = prefix.slice();
      end[end.length - 1]!++;
      let start = prefix;
      for (;;) {
        const page = (await unwrapRpc(shardStub(env, s).scan(s, { start, end, limit: 1000 }))) as { items: { key: Uint8Array }[]; more: boolean };
        for (const it of page.items) yield it.key;
        if (!page.more || !page.items.length) return;
        const last = page.items[page.items.length - 1]!.key;
        start = new Uint8Array(last.length + 1);
        start.set(last);
      }
    },
  };
}

async function analytics(req: Request, env: AnalyticsEnv, ctx: ExecutionContext): Promise<Response | null> {
  const u = new URL(req.url);
  if (u.pathname.startsWith("/__lake-s3/") && env.LAKE_GATEWAY_KEY) return handleS3Gateway(req, env as never, { pathPrefix: "/__lake-s3", accessKey: env.LAKE_GATEWAY_KEY });
  if (!compactorArmed && computeConfigured(env)) {
    compactorArmed = true;
    ctx.waitUntil(compactor(env).ensureScheduled().catch(() => (compactorArmed = false)));
  }
  if (u.pathname.startsWith("/iceberg/")) {
    if (!env.CATALOG_AUTH_SECRET) await authenticate(req, env.SLATE_API_TOKENS, "admin");
    return routeCatalog(req, env);
  }
  if (!u.pathname.startsWith("/analytics/v1/")) return null;
  const parts = u.pathname.split("/").filter(Boolean);
  const op = parts[2];
  if (req.method === "POST" && op === "capture") {
    await authenticate(req, env.SLATE_API_TOKENS, "write");
    const b = (await req.json()) as { team: number; events: CaptureEvent[]; requestId?: string };
    if (!Number.isSafeInteger(b.team) || b.team <= 0 || !Array.isArray(b.events) || !b.events.length || b.events.length > 500) return json({ error: "InvalidRequest", message: "team and 1..500 events required" }, 400);
    const now = Date.now();
    const ops = b.events.map((e, i) => {
      if (typeof e.event !== "string" || typeof e.distinct_id !== "string") throw new Error("event and distinct_id are required");
      const ts = e.timestamp ?? now;
      const uuid = e.uuid ?? `${b.requestId ?? crypto.randomUUID()}-${i}`;
      const row = { uuid, team_id: b.team, event: e.event, distinct_id: e.distinct_id, timestamp: ts, session_id: e.session_id ?? "", browser: String(e.properties?.$browser ?? ""), os: String(e.properties?.$os ?? ""), country: String(e.properties?.$geoip_country_code ?? ""), current_url: String(e.properties?.$current_url ?? ""), properties: JSON.stringify(e.properties ?? {}) };
      return { kind: "put" as const, key: utf8(eventKey(b.team, ts, uuid)), value: utf8(JSON.stringify(row)) };
    });
    const shard = shardFor(ops[0]!.key, shards(env));
    const receipt = await unwrapRpc(shardStub(env, shard).write(shard, ops, b.requestId));
    if ((lastPoke.get(shard) ?? 0) + 1000 < now) {
      lastPoke.set(shard, now);
      ctx.waitUntil(coordinator(env, shard).poke(shard).catch(() => undefined));
    }
    return json(receipt);
  }
  if (req.method === "POST" && op === "identify") {
    await authenticate(req, env.SLATE_API_TOKENS, "write");
    const b = (await req.json()) as { team: number; a: string; b: string };
    if (!Number.isSafeInteger(b.team)) return json({ error: "InvalidRequest", message: "team required" }, 400);
    return json(await new Identity(identityKV(env)).link(b.team, String(b.a), String(b.b)));
  }
  if (req.method === "GET" && op === "person") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    const team = Number(u.searchParams.get("team"));
    const d = u.searchParams.get("distinct_id") ?? "";
    if (!Number.isSafeInteger(team) || !d) return json({ error: "InvalidRequest", message: "team and distinct_id required" }, 400);
    return json({ team, distinct_id: d, person: await new Identity(identityKV(env)).personOf(team, d) });
  }
  if (req.method === "POST" && op === "query") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
    const b = (await req.json()) as { team: number; sql: string; setup?: string[]; receipts?: { shard: number; seq: number }[] };
    if (!Number.isSafeInteger(b.team) || typeof b.sql !== "string") return json({ error: "InvalidRequest", message: "team and sql required" }, 400);
    const h = lakeHandles(env);
    const fq = new FreshQuery({ tail: shardTailPort(env), catalog: h.catalog, appender: h.appender, store: h.store, keyFor: h.keyFor, compute: computeFor(env), shardOf: (t) => shardFor(utf8(`ev:${t}/`), shards(env)) });
    const t0 = Date.now();
    const r = await fq.team(b.team, b.sql, b.receipts ?? [], b.setup ?? []);
    return json({ ...r, ms: Date.now() - t0 });
  }
  if (req.method === "POST" && op === "compact") {
    await authenticate(req, env.SLATE_API_TOKENS, "admin");
    if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
    return json(await compactor(env).run());
  }
  if (req.method === "GET" && op === "status") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    const t = await routeCatalog(new Request(`http://x/iceberg/v1/namespaces/${NAMESPACE}/tables/${TABLE}`), env);
    const md = t.ok ? ((await t.json()) as { metadata: { properties: Record<string, string>; snapshots: unknown[] } }).metadata : null;
    const out = [];
    for (let s = 0; s < shards(env); s++) {
      const st = (await unwrapRpc(shardStub(env, s).status(s))) as ShardStatus;
      out.push({ shard: s, lastSeq: st.lastSeq, flushedSeq: st.flushedSeq, cursor: st.cursors[EXPORT_CURSOR]?.seq ?? null, watermark: Number(md?.properties[`slate.export.shard.${s}`] ?? 0), policies: st.policies, coordinator: await coordinator(env, s).status() });
    }
    return json({ table: md ? { snapshots: md.snapshots.length } : null, shards: out, compactor: await compactor(env).status() });
  }
  if (req.method === "POST" && op === "export" && parts[3] !== undefined) {
    await authenticate(req, env.SLATE_API_TOKENS, "admin");
    const shard = Number(parts[3]);
    return json(await coordinator(env, shard).drain(shard));
  }
  if (req.method === "POST" && op === "test-fault" && parts[3] !== undefined && env.TEST_HOOKS === "1") {
    await authenticate(req, env.SLATE_API_TOKENS, "admin");
    const shard = Number(parts[3]);
    return json(await coordinator(env, shard).testFault(shard));
  }
  return json({ error: "NotFound" }, 404);
}

export default createSlateHandler<AnalyticsEnv>({ routes: [analytics], health: () => ({ app: "product-analytics-poc" }) });
