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
import { handleS3Gateway, type LakeComputeContainer } from "@slate/lake-iceberg/compute/container";
import { shardFor, utf8 } from "@slate/lsm-r2-db";
import { authenticate, bodyJson, createSlateHandler, type Env as EngineEnv, json, requireRole, respond, type RouteLayer, ShardOwner, shardClient, WorkerContext, WorkerEnv } from "@slate/lsm-r2-db/cloudflare";
import { Effect, Schema } from "effect";
import { HttpRouter, HttpServerRequest } from "effect/http";
import { biDomain, discover, runInsight, savedStore } from "./insights/run.ts";
import { Insight, InsightResult, SavedInsight } from "./insights/spec.ts";
import { ExportCoordinator } from "./coordinator.ts";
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

/** Run `f` after the response (ctx.waitUntil); failures are ignored. */
const background = (f: () => Promise<unknown>) => WorkerContext.pipe(Effect.map((ctx) => ctx.waitUntil(f().catch(() => undefined))));
const invalid = (message: string) => json({ error: "InvalidRequest", message }, 400);
const promise = <A>(f: () => Promise<A>) => Effect.promise(f);

/** Identity facts are append-only and write-once: write those not yet present (one atomic batch on the team's shard). */
const writeFacts = (env: AnalyticsEnv, team: number, facts: { key: string; value: string | null }[], requestId: string) =>
  Effect.gen(function* () {
    const shard = identityShard(env, team);
    const owner = shardClient(env, shard);
    const ops = [];
    for (const f of facts) {
      const cur = yield* owner.get(utf8(f.key));
      if (f.value === null ? cur.value !== null : cur.value === null) ops.push(f.value === null ? { kind: "del" as const, key: utf8(f.key) } : { kind: "put" as const, key: utf8(f.key), value: utf8(f.value) });
    }
    const receipt = ops.length ? yield* owner.write(ops, requestId.slice(0, 128)) : null;
    const now = Date.now();
    if (ops.length && (lastIdentityPoke.get(shard) ?? 0) + 250 < now) {
      lastIdentityPoke.set(shard, now);
      yield* background(() => materializer(env, shard).poke(shard));
    }
    return { written: ops.length, receipt };
  });

const identityWatermark = (env: AnalyticsEnv, team: number) =>
  Effect.gen(function* () {
    const shard = identityShard(env, team);
    const st = yield* shardClient(env, shard).status();
    return { shard, watermark: st.cursors[IDENTITY_CURSOR]?.seq ?? 0, lastSeq: st.lastSeq };
  });

const analyticsEnv = WorkerEnv.pipe(Effect.map((e) => e as AnalyticsEnv));

/** Fresh queries for one team: Iceberg ∪ DB tail, identity-merged `person_id`, SQL on lake-compute. */
const teamQuery = (env: AnalyticsEnv, team: number, receipts: { shard: number; seq: number }[] = []) =>
  Effect.gen(function* () {
    const h = yield* lakeHandles(env);
    const identity = {
      overrides: (t: number) =>
        Effect.gen(function* () {
          const store = shardIdentityStore(env, identityShard(env, t));
          const rows = (yield* store.scan(overridesPrefix(t))).map((x) => ({ distinct_id: x.key.slice(overridesPrefix(t).length), person_id: `person:${x.value}` }));
          return { rows, watermark: (yield* identityWatermark(env, t)).watermark };
        }),
    };
    const fq = new FreshQuery({ tail: shardTailPort(env), catalog: h.catalog, appender: h.appender, store: h.store, keyFor: h.keyFor, compute: yield* computeFor(env), identity, shardOf: (t) => shardFor(utf8(`ev:${t}/`), shards(env)) });
    return (sql: string, setup: string[] = []) => fq.team(team, sql, receipts, setup);
  });

/**
 * The self-serve insights API (the BI app's backend):
 *   POST   /analytics/v1/insights/run           {team, insight}           (read)   → result
 *   GET    /analytics/v1/insights/schema?team=                            (read)   → events + property keys
 *   GET    /analytics/v1/insights/saved?team=                             (read)   → {insights, dashboards}
 *   PUT    /analytics/v1/insights/saved/<id>    {team, name, insight}     (write)
 *   DELETE /analytics/v1/insights/saved/<id>?team=                        (write)  (also removed from dashboards)
 *   PUT    /analytics/v1/dashboards/<id>        {team, name, insightIds}  (write)
 *   DELETE /analytics/v1/dashboards/<id>?team=                            (write)
 */
const OBJECT_ID = /^[A-Za-z0-9_-]{1,64}$/;
const insightRoutes = (env: AnalyticsEnv, method: string, rest: string[], u: URL) =>
  Effect.gen(function* () {
    const [kind, sub, id] = rest;
    const teamOf = (v: unknown) => (Number.isSafeInteger(Number(v)) && Number(v) > 0 ? Number(v) : null);
    if (kind === "insights" && sub === "run" && method === "POST") {
      yield* requireRole("read");
      if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
      const b = yield* bodyJson<{ team: number; insight: unknown }>();
      const team = teamOf(b.team);
      const insight = Schema.decodeUnknownOption(Insight)(b.insight);
      if (team === null || insight._tag === "None") return invalid(`team and a valid insight are required${insight._tag === "None" ? "" : ""}`);
      const query = yield* teamQuery(env, team);
      return yield* runInsight(insight.value, query).pipe(
        Effect.map((r) => json(Schema.encodeSync(InsightResult)(r))),
        Effect.catchTag("InsightError", (e) => Effect.succeed(invalid(e.message))),
      );
    }
    const team = teamOf(u.searchParams.get("team"));
    if (kind === "insights" && sub === "schema" && method === "GET") {
      yield* requireRole("read");
      if (team === null) return invalid("team required");
      if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
      return json(yield* discover(yield* teamQuery(env, team)));
    }
    const saved = (t: number) => savedStore(shardClient(env, shardFor(utf8(`${biDomain(t)}/x`), shards(env))), t);
    if (kind === "insights" && sub === "saved" && method === "GET") {
      yield* requireRole("read");
      if (team === null) return invalid("team required");
      const s = saved(team);
      return json({ insights: (yield* s.insights).map((x) => Schema.encodeSync(SavedInsight)(x)), dashboards: yield* s.dashboards });
    }
    if (kind === "insights" && sub === "saved" && id && OBJECT_ID.test(id) && method === "PUT") {
      yield* requireRole("write");
      const b = yield* bodyJson<{ team: number; name: string; insight: unknown }>();
      const t = teamOf(b.team);
      const insight = Schema.decodeUnknownOption(Insight)(b.insight);
      if (t === null || insight._tag === "None" || typeof b.name !== "string" || !b.name.trim() || b.name.length > 120) return invalid("team, name and a valid insight are required");
      const s: SavedInsight = { id, name: b.name.trim(), insight: insight.value, updatedAt: Date.now() };
      yield* saved(t).putInsight(s);
      return json(Schema.encodeSync(SavedInsight)(s));
    }
    if (kind === "insights" && sub === "saved" && id && OBJECT_ID.test(id) && method === "DELETE") {
      yield* requireRole("write");
      if (team === null) return invalid("team required");
      yield* saved(team).deleteInsight(id);
      return json({ deleted: id });
    }
    if (kind === "dashboards" && sub && OBJECT_ID.test(sub) && method === "PUT") {
      yield* requireRole("write");
      const b = yield* bodyJson<{ team: number; name: string; insightIds: unknown }>();
      const t = teamOf(b.team);
      const ids = Array.isArray(b.insightIds) && b.insightIds.length <= 50 && b.insightIds.every((x) => typeof x === "string" && OBJECT_ID.test(x)) ? (b.insightIds as string[]) : null;
      if (t === null || ids === null || typeof b.name !== "string" || !b.name.trim() || b.name.length > 120) return invalid("team, name and insightIds are required");
      const d = { id: sub, name: b.name.trim(), insightIds: ids, updatedAt: Date.now() };
      yield* saved(t).putDashboard(d);
      return json(d);
    }
    if (kind === "dashboards" && sub && OBJECT_ID.test(sub) && method === "DELETE") {
      yield* requireRole("write");
      if (team === null) return invalid("team required");
      yield* saved(team).deleteDashboard(sub);
      return json({ deleted: sub });
    }
    return json({ error: "NotFound" }, 404);
  });

/** /analytics/v1/* */
const analytics = Effect.gen(function* () {
  const env = yield* analyticsEnv;
  const req = yield* HttpServerRequest.HttpServerRequest;
  const u = new URL(req.url, "http://slate");
  if (!compactorArmed && computeConfigured(env)) {
    compactorArmed = true;
    yield* background(() => compactor(env).ensureScheduled().catch(() => (compactorArmed = false)));
  }
  const parts = u.pathname.split("/").filter(Boolean);
  const op = parts[2];
  const m = req.method;
  if (m === "POST" && op === "capture") {
    yield* requireRole("write");
    const b = yield* bodyJson<{ team: number; events: CaptureEvent[]; requestId?: string }>();
    if (!Number.isSafeInteger(b.team) || b.team <= 0 || !Array.isArray(b.events) || !b.events.length || b.events.length > 500) return invalid("team and 1..500 events required");
    if (b.events.some((e) => typeof e.event !== "string" || typeof e.distinct_id !== "string")) return invalid("event and distinct_id are required");
    const now = Date.now();
    const ops = b.events.map((e, i) => {
      const ts = e.timestamp ?? now;
      const uuid = e.uuid ?? `${b.requestId ?? crypto.randomUUID()}-${i}`;
      const row = { uuid, team_id: b.team, event: e.event, distinct_id: e.distinct_id, timestamp: ts, session_id: e.session_id ?? "", browser: String(e.properties?.$browser ?? ""), os: String(e.properties?.$os ?? ""), country: String(e.properties?.$geoip_country_code ?? ""), current_url: String(e.properties?.$current_url ?? ""), properties: JSON.stringify(e.properties ?? {}) };
      return { kind: "put" as const, key: utf8(eventKey(b.team, ts, uuid)), value: utf8(JSON.stringify(row)) };
    });
    const shard = shardFor(ops[0]!.key, shards(env));
    const receipt = yield* shardClient(env, shard).write(ops, b.requestId);
    if ((lastPoke.get(shard) ?? 0) + 1000 < now) {
      lastPoke.set(shard, now);
      yield* background(() => coordinator(env, shard).poke(shard));
    }
    return json(receipt);
  }
  if (m === "POST" && (op === "identify" || op === "alias" || op === "merge" || op === "unmerge")) {
    yield* requireRole(op === "unmerge" ? "admin" : "write");
    const b = yield* bodyJson<{ team: number; anon?: string; user?: string; a?: string; b?: string; force?: boolean }>();
    return yield* Effect.gen(function* () {
      if (!Number.isSafeInteger(b.team) || b.team <= 0) return yield* new IdentityError({ status: 400, message: "team required" });
      const a = yield* checkDistinctId(op === "identify" ? (b.anon ?? b.a) : b.a);
      const c = yield* checkDistinctId(op === "identify" ? (b.user ?? b.b) : b.b);
      if (a === c) return json({ op, linked: false, reason: "same id" });
      const t = b.team;
      const store = shardIdentityStore(env, identityShard(env, t));
      const last = yield* latestPairOp(store, t, a, c);
      const next = (o: "link" | "unlink" | "force", extra: Record<string, unknown> = {}) => ({ key: pairFactKey(t, a, c, last.gen + 1), value: JSON.stringify({ op: o, p: a, ...extra }) });
      const rid = `${op}:${t}:${a < c ? a : c}:${a < c ? c : a}:${last.gen + 1}`;
      if (op === "unmerge") {
        if (last.op === null || last.op === "unlink") return json({ op, written: 0, reason: "not linked" });
        return json({ op, ...(yield* writeFacts(env, t, [next("unlink")], rid)) });
      }
      const parked = (yield* store.get(`${parkedPrefix(t)}${a < c ? `${a}\0${c}` : `${c}\0${a}`}`)) !== null;
      if (op === "merge" && b.force && parked) return json({ op, released: true, ...(yield* writeFacts(env, t, [next("force")], rid)) });
      const facts: { key: string; value: string }[] = [];
      let pre = { sameGroup: false };
      if (last.op === null || last.op === "unlink") {
        pre = yield* precheckLink(store, t, a, c, { force: Boolean(b.force), maxGroup: Number(env.IDENTITY_MAX_GROUP ?? 1000), identifying: op === "identify" ? c : undefined });
        facts.push(next("link", b.force ? { f: true } : {}));
      }
      if (op === "identify") facts.push({ key: idfKey(t, c), value: "1" });
      return json({ op, sameGroup: pre.sameGroup, ...(yield* writeFacts(env, t, facts, rid)) });
    }).pipe(Effect.catchTag("IdentityError", (x) => Effect.succeed(json({ error: x.status === 409 ? "Conflict" : "InvalidRequest", message: x.message }, x.status))));
  }
  if (m === "GET" && op === "person") {
    yield* requireRole("read");
    const team = Number(u.searchParams.get("team"));
    const d = u.searchParams.get("distinct_id") ?? "";
    if (!Number.isSafeInteger(team) || !d) return invalid("team and distinct_id required");
    const store = shardIdentityStore(env, identityShard(env, team));
    return json({ team, distinct_id: d, person: yield* personOf(store, team, d), appliedThrough: yield* appliedThrough(store, team), ...(yield* identityWatermark(env, team)) });
  }
  if (m === "GET" && op === "identity") {
    yield* requireRole("read");
    const team = Number(u.searchParams.get("team"));
    if (!Number.isSafeInteger(team)) return invalid("team required");
    const shard = identityShard(env, team);
    const store = shardIdentityStore(env, shard);
    const parked = (yield* store.scan(parkedPrefix(team))).map((x) => ({ pair: x.key.slice(parkedPrefix(team).length).split("\0"), ...JSON.parse(x.value) }));
    return json({ team, ...(yield* identityWatermark(env, team)), appliedThrough: yield* appliedThrough(store, team), materializer: yield* promise(() => materializer(env, shard).status()), parked });
  }
  if (m === "POST" && op === "identity-drain" && env.TEST_HOOKS === "1") {
    yield* requireRole("admin");
    const shard = identityShard(env, Number(u.searchParams.get("team")));
    return json(yield* promise(() => materializer(env, shard).drain(shard)));
  }
  if (m === "POST" && op === "query") {
    yield* requireRole("read");
    if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
    const b = yield* bodyJson<{ team: number; sql: string; setup?: string[]; receipts?: { shard: number; seq: number }[] }>();
    if (!Number.isSafeInteger(b.team) || typeof b.sql !== "string") return invalid("team and sql required");
    const t0 = Date.now();
    const r = yield* (yield* teamQuery(env, b.team, b.receipts ?? []))(b.sql, b.setup ?? []);
    return json({ ...r, ms: Date.now() - t0 });
  }
  if (op === "insights" || op === "dashboards") return yield* insightRoutes(env, req.method, parts.slice(2), u);
  if (m === "POST" && op === "compact") {
    yield* requireRole("admin");
    if (!computeConfigured(env)) return json({ error: "Unavailable", message: "lake-compute is not configured" }, 503);
    const r = (yield* promise(() => compactor(env).run())) as { ok: boolean; run?: unknown; error?: string };
    return r.ok ? json(r.run) : json({ error: "Internal", message: r.error }, 500);
  }
  if (m === "GET" && op === "status") {
    yield* requireRole("read");
    const t = yield* routeCatalog(new Request(`http://x/iceberg/v1/namespaces/${NAMESPACE}/tables/${TABLE}`), env);
    const md = t.ok ? ((yield* promise(() => t.json())) as { metadata: { properties: Record<string, string>; snapshots: unknown[] } }).metadata : null;
    const out = [];
    for (let s = 0; s < shards(env); s++) {
      const st = yield* shardClient(env, s).status();
      out.push({ shard: s, lastSeq: st.lastSeq, flushedSeq: st.flushedSeq, cursor: st.cursors[EXPORT_CURSOR]?.seq ?? null, watermark: Number(md?.properties[`slate.export.shard.${s}`] ?? 0), policies: st.policies, coordinator: yield* promise(() => coordinator(env, s).status()) });
    }
    return json({ table: md ? { snapshots: md.snapshots.length } : null, shards: out, compactor: yield* promise(() => compactor(env).status()) });
  }
  if (m === "POST" && op === "export" && parts[3] !== undefined) {
    yield* requireRole("admin");
    const shard = Number(parts[3]);
    return json(yield* promise(() => coordinator(env, shard).drain(shard)));
  }
  if (m === "POST" && op === "test-fault" && parts[3] !== undefined && env.TEST_HOOKS === "1") {
    yield* requireRole("admin");
    const shard = Number(parts[3]);
    return json(yield* promise(() => coordinator(env, shard).testFault(shard)));
  }
  return json({ error: "NotFound" }, 404);
});

/**
 * Pass-through (web Request/Response untouched, before routing):
 *  /iceberg/*    → the catalog DOs (its own OAuth2 when CATALOG_AUTH_SECRET is set, else the engine admin token);
 *  /__lake-s3/*  → DEV ONLY (LAKE_GATEWAY_KEY set): the S3 subset lake-compute uses, for a local container.
 */
const passthrough = (req: Request, env: AnalyticsEnv): Effect.Effect<Response | null> => {
  const path = new URL(req.url).pathname;
  if (path.startsWith("/__lake-s3/") && env.LAKE_GATEWAY_KEY) return handleS3Gateway(req, env as never, { pathPrefix: "/__lake-s3", accessKey: env.LAKE_GATEWAY_KEY });
  if (!path.startsWith("/iceberg/")) return Effect.succeed(null);
  return Effect.gen(function* () {
    if (!env.CATALOG_AUTH_SECRET) yield* authenticate(req.headers.get("authorization"), env.SLATE_API_TOKENS, "admin");
    return yield* routeCatalog(req, env);
  }).pipe(Effect.catch((x) => Effect.succeed(errorResponseWeb(x))));
};
const errorResponseWeb = (x: { _tag: string; message: string }) => Response.json({ error: x._tag, message: x.message }, { status: x._tag === "Unauthorized" ? 401 : x._tag === "Forbidden" ? 403 : 500 });

const routes: RouteLayer = HttpRouter.add("*", "/analytics/v1/*", respond(analytics));

export default createSlateHandler<AnalyticsEnv>({ routes, passthrough, health: () => ({ app: "product-analytics-poc" }) });
