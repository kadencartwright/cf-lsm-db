/**
 * Object storage. The engine needs only this narrow surface, which maps 1:1 onto
 * the R2 Workers binding. `ObjectStore` is the service; `r2Store` is the production
 * adapter, `memStore` an in-memory store for model tests, `countingStore` counts
 * operations (R2 pricing classes), `faultStore` injects crashes, lost responses,
 * delays and pauses into any store (tests).
 */
import { Clock, Context, Deferred, Effect, Layer } from "effect";
import { CrashFault, InjectedFault, type StorageError, StoreError } from "./errors.ts";

export interface ObjectInfo {
  key: string;
  size: number;
  /** Upload time in ms since epoch (from the store). */
  uploaded: number;
}

export type ByteRange = { offset: number; length: number } | { suffix: number };

export interface ListPage {
  objects: ObjectInfo[];
  cursor: string | undefined;
}
export interface ListOptions {
  startAfter?: string;
  cursor?: string;
  limit?: number;
}

export interface ObjectStoreShape {
  get(key: string, range?: ByteRange): Effect.Effect<Uint8Array | null, StorageError>;
  head(key: string): Effect.Effect<ObjectInfo | null, StorageError>;
  /** Unconditional put. Used only for uniquely named immutable artifacts and advisory hints. */
  put(key: string, data: Uint8Array): Effect.Effect<void, StorageError>;
  /** Conditional create (If-None-Match: *). `false` when the key already exists. */
  putIfAbsent(key: string, data: Uint8Array): Effect.Effect<boolean, StorageError>;
  list(prefix: string, opts?: ListOptions): Effect.Effect<ListPage, StorageError>;
  delete(keys: string[]): Effect.Effect<void, StorageError>;
}

/** The object store the engine runs on. */
export class ObjectStore extends Context.Service<ObjectStore, ObjectStoreShape>()("slate/ObjectStore") {}

const attempt = <A>(op: string, key: string, f: () => Promise<A>) =>
  Effect.tryPromise({ try: f, catch: (e) => new StoreError({ op, key, message: String(e) }) });

/** The R2 Workers binding as an object store. */
export function r2Store(bucket: R2Bucket): ObjectStoreShape {
  return {
    get: (key, range) =>
      attempt("get", key, async () => {
        const obj = await bucket.get(key, range ? { range } : undefined);
        return obj ? new Uint8Array(await obj.arrayBuffer()) : null;
      }),
    head: (key) =>
      attempt("head", key, async () => {
        const h = await bucket.head(key);
        return h ? { key: h.key, size: h.size, uploaded: h.uploaded.getTime() } : null;
      }),
    put: (key, data) => attempt("put", key, () => bucket.put(key, data)).pipe(Effect.asVoid),
    putIfAbsent: (key, data) => attempt("putIfAbsent", key, async () => (await bucket.put(key, data, { onlyIf: { etagDoesNotMatch: "*" } })) !== null),
    list: (prefix, opts = {}) =>
      attempt("list", prefix, async () => {
        const r = await bucket.list({ prefix, limit: opts.limit ?? 1000, ...(opts.cursor ? { cursor: opts.cursor } : opts.startAfter ? { startAfter: opts.startAfter } : {}) });
        return { objects: r.objects.map((o) => ({ key: o.key, size: o.size, uploaded: o.uploaded.getTime() })), cursor: r.truncated ? r.cursor : undefined };
      }),
    // R2 delete accepts up to 1000 keys per call.
    delete: (keys) =>
      Effect.forEach(
        Array.from({ length: Math.ceil(keys.length / 1000) }, (_, i) => keys.slice(i * 1000, i * 1000 + 1000)),
        (chunk) => attempt("delete", chunk[0] ?? "", () => bucket.delete(chunk)),
        { discard: true },
      ),
  };
}
export const layerR2 = (bucket: R2Bucket) => Layer.succeed(ObjectStore, r2Store(bucket));

/** In-memory store (strongly consistent, like R2). Upload times come from `Clock`. */
export interface MemStore extends ObjectStoreShape {
  readonly objects: Map<string, { data: Uint8Array; uploaded: number }>;
}
/** `now` overrides upload times (tests with a semantic fake clock); default: the Effect Clock. */
export function memStore(now?: () => number): MemStore {
  const objects = new Map<string, { data: Uint8Array; uploaded: number }>();
  const time = now ? Effect.sync(now) : Clock.currentTimeMillis;
  const put = (key: string, data: Uint8Array) => time.pipe(Effect.map((t) => void objects.set(key, { data: data.slice(), uploaded: t })));
  return {
    objects,
    get: (key, range) =>
      Effect.sync(() => {
        const o = objects.get(key);
        if (!o) return null;
        if (!range) return o.data.slice();
        if ("suffix" in range) return o.data.slice(Math.max(0, o.data.length - range.suffix));
        return o.data.slice(range.offset, range.offset + range.length);
      }),
    head: (key) =>
      Effect.sync(() => {
        const o = objects.get(key);
        return o ? { key, size: o.data.length, uploaded: o.uploaded } : null;
      }),
    put,
    // Check-and-set when the effect runs (not when it is built): atomic like R2's If-None-Match.
    putIfAbsent: (key, data) =>
      time.pipe(
        Effect.map((t) => {
          if (objects.has(key)) return false;
          objects.set(key, { data: data.slice(), uploaded: t });
          return true;
        }),
      ),
    list: (prefix, opts = {}) =>
      Effect.sync(() => {
        const after = opts.cursor ?? opts.startAfter ?? "";
        const limit = opts.limit ?? 1000;
        const keys = [...objects.keys()].filter((k) => k.startsWith(prefix) && k > after).sort();
        const page = keys.slice(0, limit);
        return { objects: page.map((k) => ({ key: k, size: objects.get(k)!.data.length, uploaded: objects.get(k)!.uploaded })), cursor: keys.length > limit ? page[page.length - 1] : undefined };
      }),
    delete: (keys) => Effect.sync(() => keys.forEach((k) => objects.delete(k))),
  };
}
export const layerMemory = Layer.sync(ObjectStore, () => memStore());

// ---------------- counting ----------------

export interface OpCounts {
  get: number;
  rangeGet: number;
  head: number;
  put: number;
  putIfAbsent: number;
  putIfAbsentConflict: number;
  list: number;
  delete: number;
  deletedKeys: number;
  bytesRead: number;
  bytesWritten: number;
  /** R2 pricing classes: A = put/list (and conditional put), B = get/head. Deletes are free. */
  classA: number;
  classB: number;
}
export const emptyCounts = (): OpCounts => ({ get: 0, rangeGet: 0, head: 0, put: 0, putIfAbsent: 0, putIfAbsentConflict: 0, list: 0, delete: 0, deletedKeys: 0, bytesRead: 0, bytesWritten: 0, classA: 0, classB: 0 });

export interface CountingStore extends ObjectStoreShape {
  counts: OpCounts;
  reset(): OpCounts;
}
export function countingStore(inner: ObjectStoreShape): CountingStore {
  const s: CountingStore = {
    counts: emptyCounts(),
    reset() {
      const c = s.counts;
      s.counts = emptyCounts();
      return c;
    },
    get: (key, range) =>
      Effect.suspend(() => {
        range ? s.counts.rangeGet++ : s.counts.get++;
        s.counts.classB++;
        return inner.get(key, range).pipe(Effect.tap((r) => Effect.sync(() => void (r && (s.counts.bytesRead += r.length)))));
      }),
    head: (key) =>
      Effect.suspend(() => {
        s.counts.head++;
        s.counts.classB++;
        return inner.head(key);
      }),
    put: (key, data) =>
      Effect.suspend(() => {
        s.counts.put++;
        s.counts.classA++;
        s.counts.bytesWritten += data.length;
        return inner.put(key, data);
      }),
    putIfAbsent: (key, data) =>
      Effect.suspend(() => {
        s.counts.putIfAbsent++;
        s.counts.classA++;
        s.counts.bytesWritten += data.length;
        return inner.putIfAbsent(key, data).pipe(Effect.tap((ok) => Effect.sync(() => void (ok || s.counts.putIfAbsentConflict++))));
      }),
    list: (prefix, opts) =>
      Effect.suspend(() => {
        s.counts.list++;
        s.counts.classA++;
        return inner.list(prefix, opts);
      }),
    delete: (keys) =>
      Effect.suspend(() => {
        s.counts.delete++;
        s.counts.deletedKeys += keys.length;
        return inner.delete(keys);
      }),
  };
  return s;
}

// ---------------- fault injection (tests) ----------------

export type StoreOp = "get" | "head" | "put" | "putIfAbsent" | "list" | "delete";
export interface FaultContext {
  op: StoreOp;
  key: string;
  phase: "before" | "after";
}
/**
 * A fault rule. `before` faults happen without performing the operation; `after`
 * faults perform it and then lose the response (an ambiguous outcome).
 */
export interface FaultRule {
  op?: StoreOp | StoreOp[];
  keyIncludes?: string;
  phase: "before" | "after";
  action: "error" | "crash" | "delay" | "pause";
  /** How many times the rule fires (default 1). */
  times?: number;
  /** Matching operations to let through before the rule starts firing (default 0). */
  skip?: number;
  delayMs?: number;
  /** For `pause`: the operation waits until this completes. */
  gate?: Deferred.Deferred<void>;
  /** Invoked when the rule fires (e.g. to signal a test that a writer is paused). */
  onFire?: (ctx: FaultContext) => void;
}
export interface FaultStore extends ObjectStoreShape {
  rules: FaultRule[];
  fired: FaultContext[];
  add(rule: FaultRule): FaultStore;
  clear(): void;
}
export function faultStore(inner: ObjectStoreShape): FaultStore {
  const hit = (op: StoreOp, key: string, phase: "before" | "after"): Effect.Effect<void, InjectedFault | CrashFault> =>
    Effect.gen(function* () {
      for (const r of s.rules) {
        if (r.phase !== phase || (r.times ?? 1) <= 0) continue;
        const ops = r.op === undefined ? undefined : Array.isArray(r.op) ? r.op : [r.op];
        if (ops && !ops.includes(op)) continue;
        if (r.keyIncludes !== undefined && !key.includes(r.keyIncludes)) continue;
        if ((r.skip ?? 0) > 0) {
          r.skip!--;
          continue;
        }
        r.times = (r.times ?? 1) - 1;
        const ctx = { op, key, phase };
        s.fired.push(ctx);
        r.onFire?.(ctx);
        switch (r.action) {
          case "error":
            return yield* new InjectedFault({ message: `injected ${phase} ${op} ${key}` });
          case "crash":
            return yield* new CrashFault({ message: `crash ${phase} ${op} ${key}` });
          case "delay":
            yield* Effect.sleep(r.delayMs ?? 10);
            break;
          case "pause":
            if (r.gate) yield* Deferred.await(r.gate);
            break;
        }
      }
    });
  const wrap = <A>(op: StoreOp, key: string, f: Effect.Effect<A, StorageError>) => hit(op, key, "before").pipe(Effect.andThen(f), Effect.tap(() => hit(op, key, "after")));
  const s: FaultStore = {
    rules: [],
    fired: [],
    add(rule) {
      s.rules.push({ times: 1, ...rule });
      return s;
    },
    clear() {
      s.rules = [];
    },
    get: (key, range) => wrap("get", key, inner.get(key, range)),
    head: (key) => wrap("head", key, inner.head(key)),
    put: (key, data) => wrap("put", key, inner.put(key, data)),
    putIfAbsent: (key, data) => wrap("putIfAbsent", key, inner.putIfAbsent(key, data)),
    list: (prefix, opts) => wrap("list", prefix, inner.list(prefix, opts)),
    delete: (keys) => wrap("delete", keys.join(","), inner.delete(keys)),
  };
  return s;
}

/** A pause gate for `faultStore` rules. */
export const gate = Deferred.make<void>();
