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
 *   /iceberg/v1/...              Iceberg REST catalog (its own OAuth2 if
 *                                CATALOG_AUTH_SECRET is set, else engine admin token)
 *   everything else              the engine API (/v1, /admin, /test)
 */
import { type CatalogEnv, IcebergCatalogDO, routeCatalog } from "@slate/lake-iceberg/catalog/worker";
import { utf8 } from "@slate/lsm-r2-db";
import { authenticate, createSlateHandler, type Env as EngineEnv, ShardOwner, shardStub, unwrapRpc } from "@slate/lsm-r2-db/cloudflare";
import { shardFor } from "@slate/lsm-r2-db";
import { ExportCoordinator, type ShardStatus } from "./coordinator.ts";
import { eventKey, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";

export { ExportCoordinator, IcebergCatalogDO, ShardOwner };

export interface AnalyticsEnv extends EngineEnv, CatalogEnv {
  EXPORTER: DurableObjectNamespace<ExportCoordinator>;
  /** "1": install the opt-in retention policy that evicts exported events from the DB tail. */
  ANALYTICS_TAIL_EVICTION?: string;
  EXPORT_IDLE_MS?: string;
  EXPORT_TUNING?: string;
  EXPORTER_CLIENT_ID?: string;
  EXPORTER_CLIENT_SECRET?: string;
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

async function analytics(req: Request, env: AnalyticsEnv, ctx: ExecutionContext): Promise<Response | null> {
  const u = new URL(req.url);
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
    const [x, y] = b.a < b.b ? [b.a, b.b] : [b.b, b.a];
    const key = utf8(`pid:${b.team}/edge/${x}\0${y}`);
    const shard = shardFor(key, shards(env));
    return json(await unwrapRpc(shardStub(env, shard).write(shard, [{ kind: "put", key, value: utf8("1") }], `pid:${b.team}:${x}:${y}`.slice(0, 128))));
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
    return json({ table: md ? { snapshots: md.snapshots.length } : null, shards: out });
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
