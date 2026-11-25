/**
 * Engine HTTP API (Workers). Routes current reads/writes to shard-owner Durable
 * Objects and serves fixed-snapshot / published reads from R2 directly through a
 * lease-protected independent reader. Hosts compose it with `createSlateHandler`
 * and may add their own routes (e.g. an application layer) without the engine
 * knowing about them.
 */
import { fromBase64, fromUtf8, prefixEnd, toBase64, utf8 } from "../core/bytes.ts";
import type { CompactionMessage } from "../core/engine.ts";
import { SnapshotReader } from "../core/reader.ts";
import { CountingStore, R2Store } from "../core/store.ts";
import { RangeCache } from "../core/tables.ts";
import { type Op, SlateError } from "../core/types.ts";
import { shardFor, shardObjectName } from "../routing.ts";
import { authenticate, type Role } from "./auth.ts";
import { compactionCounters, configFromEnv, consumeCompactions, type Env, type RpcResult, unwrapRpc } from "./shard-owner.ts";
import type { LeasePort } from "../core/reader.ts";

/** Lease port backed by the shard owners (reader-only clients use the same RPCs). */
export function ownerLeasePort(env: Pick<Env, "SHARD">): LeasePort {
  const st = (shard: number) => env.SHARD.get(env.SHARD.idFromName(shardObjectName(shard)));
  return {
    acquire: (shard, o) => unwrapRpc(st(shard).acquireReadLease(shard, o)),
    renew: (shard, id, ttlMs) => unwrapRpc(st(shard).renewReadLease(shard, id, ttlMs)),
    release: (shard, id) => unwrapRpc(st(shard).releaseReadLease(shard, id)),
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
    readerStore = new CountingStore(new R2Store(env.SLATE_BUCKET));
    // Protected mode: every read holds a (shared, amortized) reader lease from the owner.
    reader = new SnapshotReader(readerStore, { maxManifestAgeMs: Math.min(1000, cfg.gcGraceMs / 4), clock: () => Date.now() + readerClockOffset, leases: ownerLeasePort(env), historyRetainMs: cfg.historyRetainMs }, readerCache);
  }
  return reader;
}

const json = (v: unknown, status = 200) => new Response(JSON.stringify(v), { status, headers: { "content-type": "application/json" } });
const fail = (e: { code: string; message: string; status: number; details?: unknown }) => json({ error: e.code, message: e.message, details: e.details }, e.status);
const bad = (m: string) => fail({ code: "InvalidRequest", message: m, status: 400 });

async function rpc<T>(p: Promise<RpcResult<T>>): Promise<Response> {
  const r = await p;
  return r.ok ? json(r.value) : fail(r.error);
}

type Enc = "utf8" | "base64";
const decodeBytes = (s: unknown, enc: Enc, what: string): Uint8Array => {
  if (typeof s !== "string") throw new SlateError("InvalidRequest", `${what} must be a string`, 400);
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
  if (!Number.isSafeInteger(n) || n < 0) throw new SlateError("InvalidRequest", `${name} must be a non-negative integer`, 400);
  return n;
}

function stub(env: Env, shard: number) {
  return env.SHARD.get(env.SHARD.idFromName(shardObjectName(shard)));
}

function shardCount(env: Env) {
  return Number(env.SHARD_COUNT ?? "4");
}

function resolveShard(env: Env, u: URL, keys: Uint8Array[]): number {
  const n = shardCount(env);
  const explicit = intParam(u, "shard");
  if (explicit !== undefined) {
    if (explicit >= n) throw new SlateError("InvalidRequest", `shard must be < ${n}`, 400);
    return explicit;
  }
  if (!keys.length) throw new SlateError("InvalidRequest", "shard (or a routable key/prefix) is required", 400);
  const s = shardFor(keys[0]!, n);
  for (const k of keys) if (shardFor(k, n) !== s) throw new SlateError("InvalidRequest", "batch spans shards; cross-shard transactions are not supported", 400);
  return s;
}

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
const compare = (a: Uint8Array, b: Uint8Array) => {
  for (let i = 0; i < Math.min(a.length, b.length); i++) if (a[i] !== b[i]) return a[i]! - b[i]!;
  return a.length - b.length;
};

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

async function handle(req: Request, env: Env): Promise<Response | null> {
  const u = new URL(req.url);
  const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
  const enc: Enc = u.searchParams.get("enc") === "base64" ? "base64" : "utf8";
  const m = req.method;

  if (parts[0] !== "v1" && parts[0] !== "admin" && parts[0] !== "test") return null;
  await authenticate(req, env.SLATE_API_TOKENS, requiredRole(m, parts));

  if (parts[0] === "v1") {
    // ---- writes ----
    if (m === "POST" && parts[1] === "batch") {
      const body = (await req.json()) as { ops: { op: string; key: string; value?: string }[]; requestId?: string; enc?: Enc };
      const be: Enc = body.enc === "base64" ? "base64" : "utf8";
      if (!Array.isArray(body.ops)) return bad("ops must be an array");
      const ops: Op[] = body.ops.map((o) =>
        o.op === "put" ? { kind: "put", key: decodeBytes(o.key, be, "key"), value: decodeBytes(o.value ?? "", be, "value") } : o.op === "delete" ? { kind: "del", key: decodeBytes(o.key, be, "key") } : (() => {
              throw new SlateError("InvalidRequest", `unknown op ${o.op}`, 400);
            })(),
      );
      const shard = resolveShard(env, u, ops.map((o) => o.key));
      return rpc(stub(env, shard).write(shard, ops, body.requestId ?? req.headers.get("idempotency-key") ?? undefined));
    }
    if (parts[1] === "kv" && parts[2] !== undefined) {
      const key = decodeBytes(parts.slice(2).join("/"), enc, "key");
      const shard = resolveShard(env, u, [key]);
      const idem = req.headers.get("idempotency-key") ?? undefined;
      if (m === "PUT") return rpc(stub(env, shard).write(shard, [{ kind: "put", key, value: new Uint8Array(await req.arrayBuffer()) }], idem));
      if (m === "DELETE") return rpc(stub(env, shard).write(shard, [{ kind: "del", key }], idem));
      if (m === "GET") {
        const r = await stub(env, shard).get(shard, key, intParam(u, "minSeq"));
        if (!r.ok) return fail((r as unknown as { error: never }).error);
        const v = r.value;
        return json({ shard: v.shard, seq: v.seq, found: v.value !== null, value: v.value === null ? null : encodeBytes(v.value, enc), versionSeq: v.versionSeq }, v.value === null ? 404 : 200);
      }
    }
    if (m === "GET" && parts[1] === "scan") {
      const { o, routeKey } = scanOptions(u, enc);
      const shard = resolveShard(env, u, routeKey ? [routeKey] : []);
      const r = await stub(env, shard).scan(shard, o, intParam(u, "minSeq"));
      return r.ok ? json(scanJson(r.value, enc, { shard, seq: r.value.seq })) : fail((r as unknown as { error: never }).error);
    }
    if (m === "GET" && parts[1] === "route" && u.searchParams.get("key") !== null) {
      return json({ shard: shardFor(decodeBytes(u.searchParams.get("key"), enc, "key"), shardCount(env)) });
    }
    // ---- snapshots (lease mgmt via owner; reads via independent reader) ----
    if (parts[1] === "snapshots") {
      if (m === "POST" && parts.length === 2) {
        const body = (await req.json().catch(() => ({}))) as { shard?: number; ttlMs?: number; minSeq?: number };
        if (typeof body.shard !== "number") return bad("shard is required");
        return rpc(stub(env, body.shard).createSnapshot(body.shard, body.ttlMs, body.minSeq));
      }
      const shard = Number(parts[2]);
      const id = parts[3];
      if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env) || !id) return bad("bad snapshot path");
      if (m === "DELETE" && parts.length === 4) return rpc(stub(env, shard).releaseSnapshot(shard, id));
      if (m === "POST" && parts[4] === "renew") {
        const body = (await req.json().catch(() => ({}))) as { ttlMs?: number };
        return rpc(stub(env, shard).renewSnapshot(shard, id, body.ttlMs));
      }
      readerCounters.requests++;
      if (m === "GET" && parts[4] === "kv" && parts[5] !== undefined) {
        const key = decodeBytes(parts.slice(5).join("/"), enc, "key");
        const r = await getReader(env).getAt(shard, id, key);
        return json({ shard, snapshot: id, seq: r.seq, expiresAt: r.expiresAt, found: r.result !== null, value: r.result === null ? null : encodeBytes(r.result, enc) }, r.result === null ? 404 : 200);
      }
      if (m === "GET" && parts[4] === "scan") {
        const { o } = scanOptions(u, enc);
        const r = await getReader(env).scanAt(shard, id, o);
        return json(scanJson(r.result, enc, { shard, snapshot: id, seq: r.seq, expiresAt: r.expiresAt }));
      }
    }
    // ---- reader leases (for reader-only clients reading R2 directly) ----
    if (parts[1] === "leases") {
      if (m === "POST" && parts.length === 2) {
        const body = (await req.json().catch(() => ({}))) as { shard?: number; ttlMs?: number; minSeq?: number; shared?: boolean };
        if (typeof body.shard !== "number") return bad("shard is required");
        return rpc(stub(env, body.shard).acquireReadLease(body.shard, { ttlMs: body.ttlMs, minSeq: body.minSeq, shared: body.shared }));
      }
      const shard = Number(parts[2]);
      const id = parts[3];
      if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env) || !id) return bad("bad lease path");
      if (m === "POST" && parts[4] === "renew") return rpc(stub(env, shard).renewReadLease(shard, id, ((await req.json().catch(() => ({}))) as { ttlMs?: number }).ttlMs));
      if (m === "DELETE" && parts.length === 4) return rpc(stub(env, shard).releaseReadLease(shard, id));
    }
    // ---- change reads (seq range, includes the unflushed tail) ----
    if (m === "GET" && parts[1] === "changes") {
      const shard = intParam(u, "shard");
      const from = intParam(u, "from");
      const to = intParam(u, "to");
      if (shard === undefined || from === undefined || to === undefined || shard >= shardCount(env)) return bad("shard, from and to are required");
      const after = u.searchParams.get("after");
      const prefix = u.searchParams.get("prefix");
      const r = await stub(env, shard).changes(shard, { from, to, limit: intParam(u, "limit"), after: after === null ? undefined : decodeBytes(after, enc, "after"), prefix: prefix === null ? undefined : decodeBytes(prefix, enc, "prefix") });
      if (!r.ok) return fail((r as unknown as { error: never }).error);
      const items = r.value.items.map((x) => ({ key: encodeBytes(x.key, enc), value: x.value === null ? null : encodeBytes(x.value, enc), seq: x.seq }));
      return json({ shard, seq: r.value.seq, items, more: r.value.more, nextAfter: r.value.more && items.length ? items[items.length - 1]!.key : null });
    }
    if (m === "GET" && parts[1] === "published" && parts[3] === "kv" && parts[4] !== undefined) {
      readerCounters.requests++;
      const shard = Number(parts[2]);
      const key = decodeBytes(parts.slice(4).join("/"), enc, "key");
      const r = await getReader(env).getPublished(shard, key, intParam(u, "minSeq") ?? 0);
      return json({ shard, seq: r.seq, gen: r.gen, found: r.value !== null, value: r.value === null ? null : encodeBytes(r.value, enc) }, r.value === null ? 404 : 200);
    }
  }

  if (parts[0] === "admin") {
    if (parts[1] === "reader" && m === "GET") return json({ r2: readerStore?.counts ?? null, reader: reader?.stats ?? null, cache: readerCache ? { bytes: readerCache.size, hits: readerCache.hits, misses: readerCache.misses } : null, ...readerCounters, compaction: { r2: compactionCounters.store?.counts ?? null, jobs: compactionCounters.jobs, retries: compactionCounters.retries } });
    if (parts[1] === "reader" && m === "DELETE") {
      readerStore?.reset();
      compactionCounters.store?.reset();
      readerCache = null;
      reader = null;
      readerStore = null;
      return json({ reset: true });
    }
    const shard = Number(parts[1]);
    if (!Number.isSafeInteger(shard) || shard < 0 || shard >= shardCount(env)) return bad("bad shard");
    const s = stub(env, shard);
    const op = parts[2];
    if (m === "GET" && op === "status") return rpc(s.status(shard));
    if (m === "POST") {
      if (op === "flush") return rpc(s.flush(shard));
      if (op === "compact") return rpc(s.compact(shard, u.searchParams.get("force") !== "0"));
      if (op === "gc") return rpc(s.gc(shard));
      if (op === "checkpoint") return rpc(s.checkpoint(shard));
      if (op === "maintain") return rpc(s.maintain(shard));
      if (op === "reset-counters") return rpc(s.resetCounters(shard));
      if (op === "reclaim-history") return rpc(s.reclaimHistory(shard));
      if (op === "cursors" && parts.length === 3) {
        const b = (await req.json()) as { name: string; from?: "now" | number; pinsChanges?: boolean };
        return rpc(s.registerCursor(shard, b.name, { from: b.from, pinsChanges: b.pinsChanges }));
      }
      if (op === "cursors" && parts[4] === "advance") {
        const b = (await req.json()) as { from: number; upTo: number; ref?: string };
        return rpc(s.advanceCursor(shard, parts[3]!, b.from, b.upTo, b.ref ?? ""));
      }
      if (op === "retention") {
        const b = (await req.json()) as { id: string; prefix: string; cursor: string };
        return rpc(s.setRetentionPolicy(shard, { id: b.id, prefix: decodeBytes(b.prefix, enc, "prefix"), cursor: b.cursor }));
      }
    }
    if (m === "GET" && op === "cursors" && parts[3]) return rpc(s.consumerPlan(shard, parts[3], intParam(u, "maxSeqs")));
    if (m === "DELETE" && op === "cursors" && parts[3]) return rpc(s.dropCursor(shard, parts[3]));
    if (m === "DELETE" && op === "retention" && parts[3]) return rpc(s.dropRetentionPolicy(shard, parts[3]));
  }

  if (parts[0] === "test" && env.TEST_HOOKS === "1") {
    if (parts[1] === "reader-clock" && m === "POST") {
      readerClockOffset = Number(((await req.json()) as { offsetMs: number }).offsetMs);
      return json({ offsetMs: readerClockOffset });
    }
    const shard = Number(parts[1]);
    const s = stub(env, shard);
    const op = parts[2];
    if (m === "POST" && op === "faults") return rpc(s.testFaults(((await req.json()) as { rules: never[] }).rules));
    if (m === "GET" && op === "fired") return rpc(s.testFired());
    if (m === "POST" && op === "clock") return rpc(s.testClock(((await req.json()) as { offsetMs: number }).offsetMs));
    if (m === "POST" && op === "restart") return rpc(s.testRestart(((await req.json().catch(() => ({}))) as { config?: never }).config));
    if (m === "GET" && op === "local") return rpc(s.testLocalState());
    if (m === "GET" && op === "do-id") return json({ id: env.SHARD.idFromName(shardObjectName(shard)).toString() });
    if (m === "POST" && op === "erase-local") {
      try {
        await s.testEraseLocal();
      } catch {
        /* abort() surfaces as an error to the caller */
      }
      return json({ erased: true });
    }
  }
  return json({ error: "NotFound" }, 404);
}

/** An extra route handler: return null to fall through to the engine routes. */
export type HostRoute<E> = (req: Request, env: E, ctx: ExecutionContext) => Promise<Response | null> | Response | null;

export interface SlateHandlerOptions<E extends Env> {
  /** Host routes tried before the engine's (the engine never inspects them). */
  routes?: HostRoute<E>[];
  /** Extra health fields. */
  health?: (env: E) => Record<string, unknown>;
}

export const errorResponse = (x: unknown) => {
  if (x instanceof SlateError) return fail({ code: x.code, message: x.message, status: x.status, details: x.details });
  if (x instanceof SyntaxError) return bad(`malformed request: ${x.message}`);
  return fail({ code: "Internal", message: String((x as Error)?.stack ?? x), status: 500 });
};

/** Compose the engine's Worker entry (fetch + compaction queue consumer). */
export function createSlateHandler<E extends Env = Env>(o: SlateHandlerOptions<E> = {}) {
  return {
    async fetch(req: Request, env: E, ctx: ExecutionContext): Promise<Response> {
      try {
        const u = new URL(req.url);
        if (u.pathname === "/health") return json({ ok: true, mode: "LOCAL-EMULATED", shards: shardCount(env), ...(o.health?.(env) ?? {}) });
        for (const r of o.routes ?? []) {
          const res = await r(req, env, ctx);
          if (res) return res;
        }
        return (await handle(req, env)) ?? json({ error: "NotFound" }, 404);
      } catch (x) {
        return errorResponse(x);
      }
    },
    async queue(batch: MessageBatch<CompactionMessage>, env: E) {
      await consumeCompactions(batch, env);
    },
  } satisfies ExportedHandler<E, CompactionMessage>;
}
