/** SST access via targeted ranged reads, with a disposable immutable-range cache. */
import { Deferred, Effect, Exit } from "effect";
import { compareBytes, CorruptionError } from "./bytes.ts";
import { Corruption, MissingObject, type StorageError } from "./errors.ts";
import { concat, type Pull } from "./pull.ts";
import { compareVersion, decodeBlock, SstTail, type SstRef } from "./sst.ts";
import type { ObjectStoreShape } from "./store.ts";
import type { Version } from "./types.ts";

/** Marker: a cached-only lookup needs I/O. */
export const MISS: unique symbol = Symbol("MISS");

/** Everything a table read can fail with. */
export type ReadError = StorageError | MissingObject | Corruption;

/** Run a pure decoder; codec corruption becomes a typed `Corruption`. */
export const decode = <A>(f: () => A): Effect.Effect<A, Corruption> =>
  Effect.try({ try: f, catch: (e) => (e instanceof CorruptionError ? new Corruption({ message: e.message }) : new Corruption({ message: String(e) })) });

/**
 * Byte-weighted LRU keyed by immutable object identity + byte range. Objects
 * are never rewritten under the same key, so entries never need invalidation;
 * the cache can be dropped at any time.
 */
export class RangeCache {
  private map = new Map<string, { v: unknown; w: number }>();
  private used = 0;
  hits = 0;
  misses = 0;
  constructor(public capacity: number) {}
  get<T>(k: string): T | undefined {
    const e = this.map.get(k);
    if (!e) {
      this.misses++;
      return undefined;
    }
    this.hits++;
    this.map.delete(k);
    this.map.set(k, e);
    return e.v as T;
  }
  set(k: string, v: unknown, w: number) {
    if (w > this.capacity) return;
    const old = this.map.get(k);
    if (old) {
      this.used -= old.w;
      this.map.delete(k);
    }
    this.map.set(k, { v, w });
    this.used += w;
    for (const [key, e] of this.map) {
      if (this.used <= this.capacity) break;
      this.map.delete(key);
      this.used -= e.w;
    }
  }
  clear() {
    this.map.clear();
    this.used = 0;
  }
  get size() {
    return this.used;
  }
}

/** One cache per isolate; safe to share between shards/readers because keys are immutable identities. */
export const isolateCache = new RangeCache(16 * 1024 * 1024);

export class TableReader {
  /** Single-flight: concurrent misses on the same immutable range share one GET. */
  private inflight = new Map<string, Deferred.Deferred<unknown, ReadError>>();
  constructor(
    private readonly store: ObjectStoreShape,
    private readonly cache: RangeCache = isolateCache,
  ) {}

  private once<A>(ck: string, f: Effect.Effect<A, ReadError>): Effect.Effect<A, ReadError> {
    return Effect.suspend(() => {
      const p = this.inflight.get(ck);
      if (p) return Deferred.await(p) as Effect.Effect<A, ReadError>;
      const d = Deferred.makeUnsafe<unknown, ReadError>();
      this.inflight.set(ck, d);
      return f.pipe(
        Effect.onExit((exit) =>
          Effect.sync(() => {
            this.inflight.delete(ck);
            Deferred.doneUnsafe(d, exit as Exit.Exit<unknown, ReadError>);
          }),
        ),
      );
    });
  }

  tail(ref: SstRef): Effect.Effect<SstTail, ReadError> {
    return Effect.suspend(() => {
      const ck = `${ref.key}@${ref.tailOffset}+${ref.bytes - ref.tailOffset}`;
      const hit = this.cache.get<SstTail>(ck);
      if (hit) return Effect.succeed(hit);
      return this.once(
        ck,
        Effect.gen({ self: this }, function* () {
          const b = yield* this.store.get(ref.key, { offset: ref.tailOffset, length: ref.bytes - ref.tailOffset });
          if (!b) return yield* new MissingObject({ key: ref.key });
          const t = yield* decode(() => SstTail.decode(b, ref.tailOffset, ref.footerCrc));
          this.cache.set(ck, t, b.length + 256);
          return t;
        }),
      );
    });
  }

  block(ref: SstRef, tail: SstTail, i: number): Effect.Effect<Version[], ReadError> {
    return Effect.suspend(() => {
      const e = tail.index[i]!;
      const ck = `${ref.key}@${e.offset}+${e.length + 4}`;
      const hit = this.cache.get<Version[]>(ck);
      if (hit) return Effect.succeed(hit);
      return this.once(
        ck,
        Effect.gen({ self: this }, function* () {
          const b = yield* this.store.get(ref.key, { offset: e.offset, length: e.length + 4 });
          if (!b) return yield* new MissingObject({ key: ref.key });
          const vs = yield* decode(() => decodeBlock(b));
          this.cache.set(ck, vs, b.length + vs.length * 48);
          return vs;
        }),
      );
    });
  }

  /**
   * Synchronous lookup using only cached ranges: the version (or undefined when
   * absent), or MISS when a needed range is not cached (use `get`).
   */
  getCached(ref: SstRef, key: Uint8Array, atSeq: number): Version | undefined | typeof MISS {
    const tail = this.cache.get<SstTail>(`${ref.key}@${ref.tailOffset}+${ref.bytes - ref.tailOffset}`);
    if (!tail) return MISS;
    if (!tail.bloom.mayContain(key)) return undefined;
    for (let i = tail.seekBlock(key, atSeq); i < tail.index.length; i++) {
      const e = tail.index[i]!;
      if (compareBytes(e.firstKey, key) > 0) return undefined;
      const vs = this.cache.get<Version[]>(`${ref.key}@${e.offset}+${e.length + 4}`);
      if (!vs) return MISS;
      for (const v of vs) {
        const c = compareBytes(v.key, key);
        if (c > 0) return undefined;
        if (c === 0 && v.seq <= atSeq) return v;
      }
    }
    return undefined;
  }

  /** Newest version of `key` with seq <= atSeq in this table. */
  get(ref: SstRef, key: Uint8Array, atSeq: number): Effect.Effect<Version | undefined, ReadError> {
    return Effect.gen({ self: this }, function* () {
      const tail = yield* this.tail(ref);
      if (!tail.bloom.mayContain(key)) return undefined;
      for (let i = tail.seekBlock(key, atSeq); i < tail.index.length; i++) {
        if (compareBytes(tail.index[i]!.firstKey, key) > 0) return undefined;
        for (const v of yield* this.block(ref, tail, i)) {
          const c = compareBytes(v.key, key);
          if (c > 0) return undefined;
          if (c === 0 && v.seq <= atSeq) return v;
        }
      }
      return undefined;
    });
  }

  /**
   * Versions in composite order for keys in [start, end), one block (or one
   * read-ahead span) per chunk. By default reads one block per ranged GET (cached).
   * With `readaheadBytes`, consecutive blocks are fetched in one ranged GET of at
   * most that many bytes (uncached streaming, used by compaction).
   */
  iterate(ref: SstRef, start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): Pull<Version, ReadError> {
    let tail: SstTail | undefined;
    let i = -1;
    let finished = false;
    const self = this;
    return Effect.gen(function* () {
      if (finished) return undefined;
      if (!tail) {
        tail = yield* self.tail(ref);
        i = start ? tail.seekBlock(start, Number.MAX_SAFE_INTEGER) : 0;
      }
      const t = tail;
      while (i < t.index.length) {
        if (end && compareBytes(t.index[i]!.firstKey, end) >= 0) break;
        let blocks: Version[][];
        if (readaheadBytes > 0) {
          let j = i;
          const off = t.index[i]!.offset;
          let len = 0;
          while (j < t.index.length && (j === i || len + t.index[j]!.length + 4 <= readaheadBytes) && !(end && compareBytes(t.index[j]!.firstKey, end) >= 0)) {
            len += t.index[j]!.length + 4;
            j++;
          }
          const b = yield* self.store.get(ref.key, { offset: off, length: len });
          if (!b || b.length !== len) return yield* new MissingObject({ key: ref.key });
          const from = i;
          blocks = yield* decode(() => {
            const out: Version[][] = [];
            for (let k = from; k < j; k++) {
              const e = t.index[k]!;
              out.push(decodeBlock(b.subarray(e.offset - off, e.offset - off + e.length + 4)));
            }
            return out;
          });
          i = j;
        } else {
          blocks = [yield* self.block(ref, t, i)];
          i++;
        }
        const out: Version[] = [];
        for (const vs of blocks)
          for (const v of vs) {
            if (start && compareVersion(v.key, v.seq, start, Number.MAX_SAFE_INTEGER) < 0) continue;
            if (end && compareBytes(v.key, end) >= 0) {
              finished = true;
              return out.length ? out : undefined;
            }
            out.push(v);
          }
        if (out.length) return out;
      }
      finished = true;
      return undefined;
    });
  }
}

const hexOf = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

/** Tables of a sorted, non-overlapping run that may intersect [start, end). */
export function l1Overlapping(l1: readonly SstRef[], start?: Uint8Array, end?: Uint8Array): SstRef[] {
  const s = start ? hexOf(start) : undefined;
  const e = end ? hexOf(end) : undefined;
  return l1.filter((t) => (s === undefined || t.maxKey >= s) && (e === undefined || t.minKey < e));
}

/** Concatenated iteration over a sorted run. */
export function iterateRun(reader: TableReader, run: readonly SstRef[], start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): Pull<Version, ReadError> {
  return concat(l1Overlapping(run, start, end).map((t) => () => reader.iterate(t, start, end, readaheadBytes)));
}

export function pointTables(l0: readonly SstRef[], l1: readonly SstRef[], key: Uint8Array): SstRef[] {
  const h = hexOf(key);
  const out = l0.filter((t) => t.minKey <= h && t.maxKey >= h);
  const l1t = l1.find((t) => t.minKey <= h && t.maxKey >= h);
  if (l1t) out.push(l1t);
  return out;
}
