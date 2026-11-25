/**
 * Engine HTTP API (Workers) on effect/http. Routes current reads/writes to
 * shard-owner Durable Objects (typed Effect clients) and serves fixed-snapshot /
 * published reads from R2 directly through a lease-protected independent reader.
 * Hosts compose it with `createSlateHandler({ routes })`, adding their own route
 * layers without the engine knowing about them; the Worker env and execution
 * context are services (`WorkerEnv`, `WorkerContext`) available to every route.
 */
import { Context, Effect, Layer } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { fromBase64, fromUtf8, prefixEnd, toBase64, utf8 } from "../core/bytes.ts";
import type { CompactionMessage } from "../core/engine.ts";
import { err, errorBody, isSlateError, type SlateError, statusOf } from "../core/errors.ts";
import { type LeasePort, SnapshotReader } from "../core/reader.ts";
import { countingStore, type CountingStore, r2Store } from "../core/store.ts";
import { RangeCache } from "../core/tables.ts";
import type { Op } from "../core/types.ts";
import { shardFor, shardObjectName } from "../routing.ts";
import { authenticate, type Role } from "./auth.ts";
import { compactionCounters, configFromEnv, consumeCompactions, type Env, shardClient } from "./shard-owner.ts";
import { fromWire } from "./wire.ts";

/** The Worker's bindings, provided to every route. */
export class WorkerEnv extends Context.Service<WorkerEnv, Env>()("slate/WorkerEnv") {}
/** The invocation's ExecutionContext (waitUntil), provided to every route. */
export class WorkerContext extends Context.Service<WorkerContext, ExecutionContext>()("slate/WorkerContext") {}

/** Lease port backed by the shard owners (reader-only clients use the same RPCs). */
export function ownerLeasePort(env: Pick<Env, "SHARD">): LeasePort {
  return {
    acquire: (shard, o) => shardClient(env, shard).acquireReadLease(o),
    renew: (shard, id, ttlMs) => shardClient(env, shard).renewReadLease(id, ttlMs),
    release: (shard, id) => shardClient(env, shard).releaseReadLease(id),
  };
}

let readerStore: CountingStore | null = null;
let reader: SnapshotReader | null = null;
let readerClockOffset = 0;
/** The independent reader's own immutable-range cache (separate from the owner DO's). */
let readerCache: RangeCache | null = null;
const readerCounters = { requests: 0 };

function getReader(env: Env) {
  if (!reader) {
    const cfg = configFromEnv(env);
    readerCache = new RangeCache(cfg.cacheBytes);
    readerStore = countingStore(r2Store(env.SLATE_BUCKET));
    // Protected mode: every read holds a (shared, amortized) reader lease from the owner.
    reader = new SnapshotReader(readerStore, { maxManifestAgeMs: Math.min(1000, cfg.gcGraceMs / 4), clock: () => Date.now() + readerClockOffset, leases: ownerLeasePort(env) as LeasePort<unknown>, historyRetainMs: cfg.historyRetainMs }, readerCache);
  }
  return reader;
}

export const json = (v: unknown, status = 200) => HttpServerResponse.jsonUnsafe(v, { status });
/** The JSON error response for an engine error (or a 500 for anything else). */
export const errorResponse = (x: unknown) => (isSlateError(x) ? json(errorBody(x), statusOf[x._tag]) : json({ error: "Internal", message: String((x as { message?: string })?.message ?? x) }, 500));
/** Run a route body, turning engine errors into their JSON responses. */
export const respond = <R>(e: Effect.Effect<HttpServerResponse.HttpServerResponse, unknown, R>) => e.pipe(Effect.catch((x) => Effect.succeed(errorResponse(x))), Effect.catchDefect((x) => Effect.succeed(errorResponse(x))));

type Enc = "utf8" | "base64";
const decodeBytes = (s: unknown, enc: Enc, what: string): Uint8Array => {
  if (typeof s !== "string") throw err.invalid(`${what} must be a string`);
  return enc === "base64" ? fromBase64(s) : utf8(s);
};
const encodeBytes = (b: Uint8Array, enc: Enc) => {
  if (enc === "base64") return toBase64(b);
  try {
    return fromUtf8(b);
  } catch {
    return toBase64(b);
  }
};

function intParam(u: URL, name: string): number | undefined {
  const v = u.searchParams.get(name);
  if (v === null || v === "") return undefined;
  const n = Number(v);
  if (!Number.isSafeInteger(n) || n < 0) throw err.invalid(`${name} must be a non-negative integer`);
  return n;
}

const shardCount = (env: Env) => Number(env.SHARD_COUNT ?? "4");

function resolveShard(env: Env, u: URL, keys: Uint8Array[]): number {
  const n = shardCount(env);
  const explicit = intParam(u, "shard");
  if (explicit !== undefined) {
    if (explicit >= n) throw err.invalid(`shard must be < ${n}`);
    return explicit;
  }
  if (!keys.length) throw err.invalid("shard (or a routable key/prefix) is required");
  const s = shardFor(keys[0]!, n);
  for (const k of keys) if (shardFor(k, n) !== s) throw err.invalid("batch spans shards; cross-shard transactions are not supported");
  return s;
}

const compare = (a: Uint8Array, b: Uint8Array) => {
  for (let i = 0; i < Math.min(a.length, b.length); i++) if (a[i] !== b[i]) return a[i]! - b[i]!;
  return a.length - b.length;
};

function scanOptions(u: URL, enc: Enc) {
  const prefix = u.searchParams.get("prefix");
  const start = u.searchParams.get("start");
  const end = u.searchParams.get("end");
  const after = u.searchParams.get("after");
  const limit = Math.min(intParam(u, "limit") ?? 100, 1000);
  let s = start !== null ? decodeBytes(start, enc, "start") : undefined;
  let e = end !== null ? decodeBytes(end, enc, "end") : undefined;
  if (prefix !== null) {
    const p = decodeBytes(prefix, enc, "prefix");
    if (!s || compare(s, p) < 0) s = p;
    const pe = prefixEnd(p);
    if (!e || (pe && compare(pe, e) < 0)) e = pe;
  }
  if (after !== null) {
    // Exclusive continuation: smallest key strictly greater than `after`.
    const a = decodeBytes(after, enc, "after");
    const next = new Uint8Array(a.length + 1);
    next.set(a);
    s = next;
  }
  const routeKey = prefix !== null ? decodeBytes(prefix, enc, "prefix") : s;
  return { o: { start: s, end: e, limit }, routeKey };
}

function scanJson(r: { items: { key: Uint8Array; value: Uint8Array; seq: number }[]; more: boolean }, enc: Enc, extra: Record<string, unknown>) {
  const items = r.items.map((x) => ({ key: encodeBytes(x.key, enc), value: encodeBytes(x.value, enc), versionSeq: x.seq }));
  return { ...extra, items, more: r.more, nextAfter: r.more && items.length ? items[items.length - 1]!.key : null };
}

/** Minimum role per engine route. */
function requiredRole(m: string, parts: string[]): Role {
  if (parts[0] === "admin" || parts[0] === "test") return "admin";
  if (parts[1] === "batch" || (parts[1] === "kv" && (m === "PUT" || m === "DELETE"))) return "write";
  return "read";
}

/** The current request's JSON body (InvalidRequest when malformed; `fallback` when empty and allowed). */
export const bodyJson = <A = Record<string, unknown>>(fallback?: A) =>
  HttpServerRequest.HttpServerRequest.pipe(
    Effect.flatMap((r) => r.text),
    Effect.mapError((e) => err.invalid(`malformed request: ${String(e)}`)),
    Effect.flatMap((t) => {
      if (!t && fallback !== undefined) return Effect.succeed(fallback);
      try {
        return Effect.succeed(JSON.parse(t) as A);
      } catch (e) {
        return Effect.fail(err.invalid(`malformed request: ${String(e)}`));
      }
    }),
  );

/** Authenticate the current request for `role` (Unauthorized / Forbidden otherwise). */
export const requireRole = (role: Role) =>
  Effect.gen(function* () {
    const req = yield* HttpServerRequest.HttpServerRequest;
    const env = yield* WorkerEnv;
    return yield* authenticate(req.headers["authorization"], env.SLATE_API_TOKENS, role);
  });

const engineHandler = Effect.gen(function* () {
  const req = yield* HttpServerRequest.HttpServerRequest;
  const env = yield* WorkerEnv;
  const u = new URL(req.url, "http://slate");
  const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
  const enc: Enc = u.searchParams.get("enc") === "base64" ? "base64" : "utf8";
  const m = req.method;
  yield* requireRole(requiredRole(m, parts));
  const owner = (shard: number) => shardClient(env, shard);
  const ok = <A>(e: Effect.Effect<A, SlateError>) => e.pipe(Effect.map((v) => json(v)));
  const sync = <A>(f: () => A) => Effect.try({ try: f, catch: (x) => (isSlateError(x) ? x : err.invalid(String(x))) });

  if (parts[0] === "v1") {
    // ---- writes ----
    if (m === "POST" && parts[1] === "batch") {
      const body = yield* bodyJson<{ ops: { op: string; key: string; value?: string }[]; requestId?: string; enc?: Enc }>();
      const be: Enc = body.enc === "base64" ? "base64" : "utf8";
      if (!Array.isArray(body.ops)) return json(errorBody(err.invalid("ops must be an array")), 400);
      const ops = yield* sync((): Op[] =>
        body.ops.map((o) => {
          if (o.op === "put") return { kind: "put", key: decodeBytes(o.key, be, "key"), value: decodeBytes(o.value ?? "", be, "value") };
          if (o.op === "delete") return { kind: "del", key: decodeBytes(o.key, be, "key") };
          throw err.invalid(`unknown op ${o.op}`);
        }),
      );
      const shard = yield* sync(() => resolveShard(env, u, ops.map((o) => o.key)));
      return yield* ok(owner(shard).write(ops, body.requestId ?? req.headers["idempotency-key"] ?? undefined));
    }
    if (parts[1] === "kv" && parts[2] !== undefined) {
      const key = yield* sync(() => decodeBytes(parts.slice(2).join("/"), enc, "key"));
      const shard = yield* sync(() => resolveShard(env, u, [key]));
      const idem = req.headers["idempotency-key"] ?? undefined;
      if (m === "PUT") {
        const value = new Uint8Array(yield* req.arrayBuffer.pipe(Effect.mapError((e) => err.invalid(String(e)))));
        return yield* ok(owner(shard).write([{ kind: "put", key, value }], idem));
      }
      if (m === "DELETE") return yield* ok(owner(shard).write([{ kind: "del", key }], idem));
      if (m === "GET") {
        const v = yield* owner(shard).get(key, yield* sync(() => intParam(u, "minSeq")));
        return json({ shard: v.shard, seq: v.seq, found: v.value !== null, value: v.value === null ? null : encodeBytes(v.value, enc), versionSeq: v.versionSeq }, v.value === null ? 404 : 200);
      }
    }
    if (m === "GET" && parts[1] === "scan") {
      const { o, routeKey } = yield* sync(() => scanOptions(u, enc));
      const shard = yield* sync(() => resolveShard(env, u, routeKey ? [routeKey] : []));
      const r = yield* owner(shard).scan(o, yield* sync(() => intParam(u, "minSeq")));
      return json(scanJson(r, enc, { shard, seq: r.seq }));
    }
    if (m === "GET" && parts[1] === "route" && u.searchParams.get("key") !== null) {
      return json({ shard: shardFor(yield* sync(() => decodeBytes(u.searchParams.get("key"), enc, "key")), shardCount(env)) });
    }
    // ---- snapshots (lease mgmt via owner; reads via independent reader) ----
    if (parts[1] === "snapshots") {
      if (m === "POST" && parts.length === 2) {
        const body = yield* bodyJson<{ shard?: number; ttlMs?: number; minSeq?: number }>({});
        if (typeof body.shard !== "number") return json(errorBody(err.invalid("shard is required")), 400);
        return yield* ok(owner(body.shard).createSnapshot(body.ttlMs, body.minSeq));
      }
      const shard = Number(parts[2]);
      const id = parts[3];
      if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env) || !id) return json(errorBody(err.invalid("bad snapshot path")), 400);
      if (m === "DELETE" && parts.length === 4) return yield* ok(owner(shard).releaseSnapshot(id));
      if (m === "POST" && parts[4] === "renew") {
        const body = yield* bodyJson<{ ttlMs?: number }>({});
        return yield* ok(owner(shard).renewSnapshot(id, body.ttlMs));
      }
      readerCounters.requests++;
      if (m === "GET" && parts[4] === "kv" && parts[5] !== undefined) {
        const key = yield* sync(() => decodeBytes(parts.slice(5).join("/"), enc, "key"));
        const r = yield* getReader(env).getAt(shard, id, key);
        return json({ shard, snapshot: id, seq: r.seq, expiresAt: r.expiresAt, found: r.result !== null, value: r.result === null ? null : encodeBytes(r.result, enc) }, r.result === null ? 404 : 200);
      }
      if (m === "GET" && parts[4] === "scan") {
        const { o } = yield* sync(() => scanOptions(u, enc));
        const r = yield* getReader(env).scanAt(shard, id, o);
        return json(scanJson(r.result, enc, { shard, snapshot: id, seq: r.seq, expiresAt: r.expiresAt }));
      }
    }
    // ---- reader leases (for reader-only clients reading R2 directly) ----
    if (parts[1] === "leases") {
      if (m === "POST" && parts.length === 2) {
        const body = yield* bodyJson<{ shard?: number; ttlMs?: number; minSeq?: number; shared?: boolean }>({});
        if (typeof body.shard !== "number") return json(errorBody(err.invalid("shard is required")), 400);
        return yield* ok(owner(body.shard).acquireReadLease({ ttlMs: body.ttlMs, minSeq: body.minSeq, shared: body.shared }));
      }
      const shard = Number(parts[2]);
      const id = parts[3];
      if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env) || !id) return json(errorBody(err.invalid("bad lease path")), 400);
      if (m === "POST" && parts[4] === "renew") return yield* ok(owner(shard).renewReadLease(id, (yield* bodyJson<{ ttlMs?: number }>({})).ttlMs));
      if (m === "DELETE" && parts.length === 4) return yield* ok(owner(shard).releaseReadLease(id));
    }
    // ---- change reads (seq range, includes the unflushed tail) ----
    if (m === "GET" && parts[1] === "changes") {
      const [shard, from, to] = yield* sync(() => [intParam(u, "shard"), intParam(u, "from"), intParam(u, "to")] as const);
      if (shard === undefined || from === undefined || to === undefined || shard >= shardCount(env)) return json(errorBody(err.invalid("shard, from and to are required")), 400);
      const after = u.searchParams.get("after");
      const prefix = u.searchParams.get("prefix");
      const r = yield* owner(shard).changes({ from, to, limit: yield* sync(() => intParam(u, "limit")), after: after === null ? undefined : yield* sync(() => decodeBytes(after, enc, "after")), prefix: prefix === null ? undefined : yield* sync(() => decodeBytes(prefix, enc, "prefix")) });
      const items = r.items.map((x) => ({ key: encodeBytes(x.key, enc), value: x.value === null ? null : encodeBytes(x.value, enc), seq: x.seq }));
      return json({ shard, seq: r.seq, items, more: r.more, nextAfter: r.more && items.length ? items[items.length - 1]!.key : null });
    }
    if (m === "GET" && parts[1] === "published" && parts[3] === "kv" && parts[4] !== undefined) {
      readerCounters.requests++;
      const shard = Number(parts[2]);
      const key = yield* sync(() => decodeBytes(parts.slice(4).join("/"), enc, "key"));
      const r = yield* getReader(env).getPublished(shard, key, (yield* sync(() => intParam(u, "minSeq"))) ?? 0);
      return json({ shard, seq: r.seq, gen: r.gen, found: r.value !== null, value: r.value === null ? null : encodeBytes(r.value, enc) }, r.value === null ? 404 : 200);
    }
  }

  if (parts[0] === "admin") {
    if (parts[1] === "reader" && m === "GET")
      return json({ r2: readerStore?.counts ?? null, reader: reader?.stats ?? null, cache: readerCache ? { bytes: readerCache.size, hits: readerCache.hits, misses: readerCache.misses } : null, ...readerCounters, compaction: { r2: compactionCounters.store?.counts ?? null, jobs: compactionCounters.jobs, retries: compactionCounters.retries } });
    if (parts[1] === "reader" && m === "DELETE") {
      readerStore?.reset();
      compactionCounters.store?.reset();
      readerCache = null;
      reader = null;
      readerStore = null;
      return json({ reset: true });
    }
    const shard = Number(parts[1]);
    if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env)) return json(errorBody(err.invalid("bad shard")), 400);
    const s = owner(shard);
    const op = parts[2];
    if (m === "GET" && op === "status") return yield* ok(s.status());
    if (m === "POST") {
      if (op === "flush") return yield* ok(s.flush());
      if (op === "compact") return yield* ok(s.compact(u.searchParams.get("force") !== "0"));
      if (op === "gc") return yield* ok(s.gc());
      if (op === "checkpoint") return yield* ok(s.checkpoint());
      if (op === "maintain") return yield* ok(s.maintain());
      if (op === "reset-counters") return yield* ok(s.resetCounters());
      if (op === "reclaim-history") return yield* ok(s.reclaimHistory());
      if (op === "activate-runs") return yield* ok(s.activateRunFormat());
      if (op === "cursors" && parts.length === 3) {
        const b = yield* bodyJson<{ name: string; from?: "now" | number; pinsChanges?: boolean }>();
        return yield* ok(s.registerCursor(b.name, { from: b.from, pinsChanges: b.pinsChanges }));
      }
      if (op === "cursors" && parts[4] === "advance") {
        const b = yield* bodyJson<{ from: number; upTo: number; ref?: string }>();
        return yield* ok(s.advanceCursor(parts[3]!, b.from, b.upTo, b.ref ?? ""));
      }
      if (op === "retention") {
        const b = yield* bodyJson<{ id: string; prefix: string; cursor: string }>();
        return yield* ok(s.setRetentionPolicy({ id: b.id, prefix: yield* sync(() => decodeBytes(b.prefix, enc, "prefix")), cursor: b.cursor }));
      }
    }
    if (m === "GET" && op === "cursors" && parts[3]) return yield* ok(s.consumerPlan(parts[3], yield* sync(() => intParam(u, "maxSeqs"))));
    if (m === "DELETE" && op === "cursors" && parts[3]) return yield* ok(s.dropCursor(parts[3]));
    if (m === "DELETE" && op === "retention" && parts[3]) return yield* ok(s.dropRetentionPolicy(parts[3]));
  }

  if (parts[0] === "test" && env.TEST_HOOKS === "1") {
    if (parts[1] === "reader-clock" && m === "POST") {
      readerClockOffset = Number((yield* bodyJson<{ offsetMs: number }>()).offsetMs);
      return json({ offsetMs: readerClockOffset });
    }
    const shard = Number(parts[1]);
    const st = env.SHARD.get(env.SHARD.idFromName(shardObjectName(shard)));
    const op = parts[2];
    if (m === "POST" && op === "faults") {
      const rules = (yield* bodyJson<{ rules: never[] }>()).rules;
      return yield* ok(fromWire(() => st.testFaults(rules)));
    }
    if (m === "GET" && op === "fired") return yield* ok(fromWire(() => st.testFired()));
    if (m === "POST" && op === "clock") {
      const offsetMs = (yield* bodyJson<{ offsetMs: number }>()).offsetMs;
      return yield* ok(fromWire(() => st.testClock(offsetMs)));
    }
    if (m === "POST" && op === "restart") {
      const config = (yield* bodyJson<{ config?: never }>({})).config;
      return yield* ok(fromWire(() => st.testRestart(config)));
    }
    if (m === "GET" && op === "local") return yield* ok(fromWire(() => st.testLocalState()));
    if (m === "POST" && op === "move-tables") {
      const b = yield* bodyJson<{ ids: string[]; toLevel: number }>();
      return yield* ok(fromWire(() => st.testMoveTables(shard, b.ids, b.toLevel)));
    }
    if (m === "POST" && op === "range-cache") {
      const o = yield* bodyJson<Parameters<typeof st.testRangeCache>[0]>({});
      return yield* ok(fromWire(() => st.testRangeCache(o)));
    }
    if (m === "GET" && op === "do-id") return json({ id: env.SHARD.idFromName(shardObjectName(shard)).toString() });
    if (m === "POST" && op === "erase-local") {
      // abort() surfaces as an error to the caller: that is the expected outcome.
      yield* Effect.promise(() => env.SHARD.get(env.SHARD.idFromName(shardObjectName(shard))).testEraseLocal().catch(() => undefined));
      return json({ erased: true });
    }
  }
  return json({ error: "NotFound" }, 404);
});

/** The engine's routes (`/v1`, `/admin`, `/test`). */
export const engineRoutes = Layer.mergeAll(
  HttpRouter.add("*", "/v1/*", respond(engineHandler)),
  HttpRouter.add("*", "/admin/*", respond(engineHandler)),
  HttpRouter.add("*", "/test/*", respond(engineHandler)),
);

/** A layer of routes that may use the Worker env and execution context. */
export type RouteLayer = Layer.Layer<never, never, HttpRouter.HttpRouter | HttpRouter.Request.From<"Requires", WorkerEnv | WorkerContext>>;

export interface SlateHandlerOptions<E extends Env> {
  /** Host route layers (the engine never inspects them). Routes read the env via `WorkerEnv`. */
  routes?: RouteLayer;
  /** Extra health fields. */
  health?: (env: E) => Record<string, unknown>;
  /**
   * Requests served before routing, with web Request/Response passed through
   * untouched (proxies and gateways whose headers must survive exactly, e.g.
   * Content-Length on HEAD). Return null to fall through to the routes.
   */
  passthrough?: (req: Request, env: E, ctx: ExecutionContext) => Effect.Effect<Response | null>;
}

/** Compose the engine's Worker entry (fetch + compaction queue consumer). */
export function createSlateHandler<E extends Env = Env>(o: SlateHandlerOptions<E> = {}) {
  const health = HttpRouter.add(
    "GET",
    "/health",
    WorkerEnv.pipe(Effect.map((env) => json({ ok: true, mode: "LOCAL-EMULATED", shards: shardCount(env), ...(o.health?.(env as E) ?? {}) }))),
  );
  const notFound = HttpRouter.add("*", "/*", Effect.succeed(json({ error: "NotFound" }, 404)));
  const app: RouteLayer = Layer.mergeAll(health, engineRoutes, notFound, o.routes ?? Layer.empty);
  const make = () => HttpRouter.toWebHandler(app, { disableLogger: true });
  let web: ReturnType<typeof make> | null = null;
  return {
    fetch(req: Request, env: E, ctx: ExecutionContext): Promise<Response> {
      web ??= make();
      const routed = () => web!.handler(req, Context.make(WorkerEnv, env as Env).pipe(Context.add(WorkerContext, ctx)));
      if (!o.passthrough) return routed();
      return Effect.runPromise(o.passthrough(req, env, ctx)).then((r) => r ?? routed());
    },
    queue(batch: MessageBatch<CompactionMessage>, env: E): Promise<void> {
      return Effect.runPromise(consumeCompactions(batch, env));
    },
  } satisfies ExportedHandler<E, CompactionMessage>;
}
