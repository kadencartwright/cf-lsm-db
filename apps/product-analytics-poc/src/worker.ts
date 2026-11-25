/**
 * Analytics POC host Worker. Composition only: the generic engine host
 * (@slate/lsm-r2-db/cloudflare), the generic Iceberg catalog
 * (@slate/lake-iceberg/catalog/worker), and this app's routes + export
 * coordinator. The engine itself is unchanged and unaware of any of it.
 *
 *   POST /analytics/v1/capture   {team, events: [...], requestId?}     (write)
 *   POST /analytics/v1/identify  {team, anon, user}  (or {team, a, b}) (write)  link + mark `user` identified
 *   POST /analytics/v1/alias     {team, a, b}                          (write)  link
 *   POST /analytics/v1/merge     {team, a, b, force?}                  (write)  link; force passes the
 *                                identified-persons guard (also releases an already parked link)
 *   POST /analytics/v1/unmerge   {team, a, b}                          (admin)  retract a link
 *   GET  /analytics/v1/identity?team=                                  (read)   materializer status + parked links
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
import { appliedThrough, checkDistinctId, IDENTITY_CURSOR, IdentityError, idfKey, latestPairOp, overridesPrefix, pairFactKey, parkedPrefix, personOf, precheckLink } from "./identity.ts";
import { IdentityMaterializer, shardIdentityStore } from "./identity-materializer.ts";
import { computeConfigured, computeFor, lakeHandles, shardTailPort } from "./lake-env.ts";
import { LayoutCompactor } from "./layout.ts";
import { eventKey, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";

export { ExportCoordinator, IcebergCatalogDO, IdentityMaterializer, LayoutCompactor, ShardOwner };

export interface AnalyticsEnv extends EngineEnv, CatalogEnv {
  EXPORTER: DurableObjectNamespace<ExportCoordinator>;
  /** "1": install the opt-in retention policy that evicts exported events from the DB tail. */
  ANALYTICS_TAIL_EVICTION?: string;
  EXPORT_IDLE_MS?: string;
  EXPORT_TUNING?: string;
  EXPORTER_CLIENT_ID?: string;
  EXPORTER_CLIENT_SECRET?: string;
  COMPACTOR: DurableObjectNamespace<LayoutCompactor>;
  IDENTITY: DurableObjectNamespace<IdentityMaterializer>;
  IDENTITY_MAX_GROUP?: string;
  IDENTITY_IDLE_MS?: string;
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

const identityShard = (env: AnalyticsEnv, team: number) => shardFor(utf8(`pid:${team}/`), shards(env));
const materializer = (env: AnalyticsEnv, shard: number) => env.IDENTITY.get(env.IDENTITY.idFromName(`identity-${shard}`));
const lastIdentityPoke = new Map<number, number>();

/** Identity facts are append-only and write-once: write those not yet present (one atomic batch on the team's shard). */
async function writeFacts(env: AnalyticsEnv, ctx: ExecutionContext, team: number, facts: { key: string; value: string | null }[], requestId: string) {
  const shard = identityShard(env, team);
  const owner = shardStub(env, shard);
  const ops = [];
  for (const f of facts) {
    const cur = (await unwrapRpc(owner.get(shard, utf8(f.key)))) as { value: Uint8Array | null };
    if (f.value === null ? cur.value !== null : cur.value === null) ops.push(f.value === null ? { kind: "del" as const, key: utf8(f.key) } : { kind: "put" as const, key: utf8(f.key), value: utf8(f.value) });
  }
  const receipt = ops.length ? await unwrapRpc(owner.write(shard, ops, requestId.slice(0, 128))) : null;
  const now = Date.now();
  if (ops.length && (lastIdentityPoke.get(shard) ?? 0) + 250 < now) {
    lastIdentityPoke.set(shard, now);
    ctx.waitUntil(materializer(env, shard).poke(shard).catch(() => undefined));
  }
  return { written: ops.length, receipt };
}

async function identityWatermark(env: AnalyticsEnv, team: number) {
  const shard = identityShard(env, team);
  const st = (await unwrapRpc(shardStub(env, shard).status(shard))) as ShardStatus;
  return { shard, watermark: st.cursors[IDENTITY_CURSOR]?.seq ?? 0, lastSeq: st.lastSeq };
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
  if (req.method === "POST" && (op === "identify" || op === "alias" || op === "merge" || op === "unmerge")) {
    await authenticate(req, env.SLATE_API_TOKENS, op === "unmerge" ? "admin" : "write");
    const b = (await req.json()) as { team: number; anon?: string; user?: string; a?: string; b?: string; force?: boolean };
    try {
      if (!Number.isSafeInteger(b.team) || b.team <= 0) throw new IdentityError(400, "team required");
      const a = checkDistinctId(op === "identify" ? (b.anon ?? b.a) : b.a);
      const c = checkDistinctId(op === "identify" ? (b.user ?? b.b) : b.b);
      if (a === c) return json({ op, linked: false, reason: "same id" });
      const t = b.team;
      const store = shardIdentityStore(env, identityShard(env, t));
      const last = await latestPairOp(store, t, a, c);
      const next = (o: "link" | "unlink" | "force", extra: Record<string, unknown> = {}) => ({ key: pairFactKey(t, a, c, last.gen + 1), value: JSON.stringify({ op: o, p: a, ...extra }) });
      const rid = `${op}:${t}:${a < c ? a : c}:${a < c ? c : a}:${last.gen + 1}`;
      if (op === "unmerge") {
        if (last.op === null || last.op === "unlink") return json({ op, written: 0, reason: "not linked" });
        return json({ op, ...(await writeFacts(env, ctx, t, [next("unlink")], rid)) });
      }
      const parked = (await store.get(`${parkedPrefix(t)}${a < c ? `${a}\0${c}` : `${c}\0${a}`}`)) !== null;
      if (op === "merge" && b.force && parked) return json({ op, released: true, ...(await writeFacts(env, ctx, t, [next("force")], rid)) });
      const facts: { key: string; value: string }[] = [];
      let pre = { sameGroup: false };
      if (last.op === null || last.op === "unlink") {
        pre = await precheckLink(store, t, a, c, { force: Boolean(b.force), maxGroup: Number(env.IDENTITY_MAX_GROUP ?? 1000), identifying: op === "identify" ? c : undefined });
        facts.push(next("link", b.force ? { f: true } : {}));
      }
      if (op === "identify") facts.push({ key: idfKey(t, c), value: "1" });
      return json({ op, sameGroup: pre.sameGroup, ...(await writeFacts(env, ctx, t, facts, rid)) });
    } catch (x) {
      if (x instanceof IdentityError) return json({ error: x.status === 409 ? "Conflict" : "InvalidRequest", message: x.message }, x.status);
      throw x;
    }
  }
  if (req.method === "GET" && op === "person") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    const team = Number(u.searchParams.get("team"));
    const d = u.searchParams.get("distinct_id") ?? "";
    if (!Number.isSafeInteger(team) || !d) return json({ error: "InvalidRequest", message: "team and distinct_id required" }, 400);
    const shard = identityShard(env, team);
    const store = shardIdentityStore(env, shard);
    return json({ team, distinct_id: d, person: await personOf(store, team, d), appliedThrough: await appliedThrough(store, team), ...(await identityWatermark(env, team)) });
  }
  if (req.method === "GET" && op === "identity") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    const team = Number(u.searchParams.get("team"));
    if (!Number.isSafeInteger(team)) return json({ error: "InvalidRequest", message: "team required" }, 400);
    const shard = identityShard(env, team);
    const store = shardIdentityStore(env, shard);
    const parked = (await store.scan(parkedPrefix(team))).map((x) => ({ pair: x.key.slice(parkedPrefix(team).length).split("\0"), ...JSON.parse(x.value) }));
    return json({ team, ...(await identityWatermark(env, team)), appliedThrough: await appliedThrough(store, team), materializer: await materializer(env, shard).status(), parked });
  }
  if (req.method === "POST" && op === "identity-drain" && env.TEST_HOOKS === "1") {
    await authenticate(req, env.SLATE_API_TOKENS, "admin");
    const team = Number(u.searchParams.get("team"));
    const shard = identityShard(env, team);
    return json(await materializer(env, shard).drain(shard));
  }
  if (req.method === "POST" && op === "query") {
    await authenticate(req, env.SLATE_API_TOKENS, "read");
    if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
    const b = (await req.json()) as { team: number; sql: string; setup?: string[]; receipts?: { shard: number; seq: number }[] };
    if (!Number.isSafeInteger(b.team) || typeof b.sql !== "string") return json({ error: "InvalidRequest", message: "team and sql required" }, 400);
    const h = lakeHandles(env);
    const identity = {
      overrides: async (team: number) => {
        const store = shardIdentityStore(env, identityShard(env, team));
        const rows = (await store.scan(overridesPrefix(team))).map((x) => ({ distinct_id: x.key.slice(overridesPrefix(team).length), person_id: `person:${x.value}` }));
        return { rows, watermark: (await identityWatermark(env, team)).watermark };
      },
    };
    const fq = new FreshQuery({ tail: shardTailPort(env), catalog: h.catalog, appender: h.appender, store: h.store, keyFor: h.keyFor, compute: computeFor(env), identity, shardOf: (t) => shardFor(utf8(`ev:${t}/`), shards(env)) });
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
