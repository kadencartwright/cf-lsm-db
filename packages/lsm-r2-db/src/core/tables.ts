/** SST and WAL access via targeted ranged reads, with a disposable immutable-range cache and optional tiers below it. */
import { Deferred, Effect, Exit } from "effect";
import { compareBytes, CorruptionError, sha256Hex } from "./bytes.ts";
import { Corruption, MissingObject, type StorageError } from "./errors.ts";
import { decodeWal } from "./log.ts";
import { concat, type Pull } from "./pull.ts";
import { compareVersion, decodeBlock, SstTail, type SstRef } from "./sst.ts";
import { emptyTierStats, type ImmutableRange, type LocalRangeTier, rangeId, type RangeSource, type ReadIntent, storeSource, type SyncProbe, type TableTiers, type TierStats } from "./ranges.ts";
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

type Parsed<A> = { ok: true; value: A } | { ok: false };
const trySync = <A>(f: () => A): Parsed<A> => {
  try {
    return { ok: true, value: f() };
  } catch {
    return { ok: false };
  }
};
const crcHex = (n: number) => (n >>> 0).toString(16).padStart(8, "0");
const tailKey = (ref: SstRef) => `${ref.key}@${ref.tailOffset}+${ref.bytes - ref.tailOffset}`;
const blockKey = (ref: SstRef, e: { offset: number; length: number }) => `${ref.key}@${e.offset}+${e.length + 4}`;
const tailRange = (ref: SstRef, intent: ReadIntent): ImmutableRange => ({ key: ref.key, check: crcHex(ref.footerCrc), offset: ref.tailOffset, length: ref.bytes - ref.tailOffset, kind: "tail", intent });
const blockRange = (ref: SstRef, e: { offset: number; length: number }, intent: ReadIntent): ImmutableRange => ({ key: ref.key, check: crcHex(ref.footerCrc), offset: e.offset, length: e.length + 4, kind: "block", intent });
const tailWeight = (b: Uint8Array) => b.length + 256;
const blockWeight = (b: Uint8Array, vs: Version[]) => b.length + vs.length * 48;

/** Decoded WAL entries. */
export type WalEntries = ReturnType<typeof decodeWal>;

/**
 * Reads SST tails/blocks and WAL objects: decoded RAM cache, then the optional
 * local tier, then the range source. RAM keys and the RAM fast path are as before.
 */
export class TableReader {
  /** Single-flight: concurrent misses on the same immutable range share one probe and one GET. */
  private inflight = new Map<string, Deferred.Deferred<unknown, ReadError>>();
  readonly source: RangeSource;
  private readonly local: LocalRangeTier | undefined;
  private readonly syncProbe: SyncProbe;
  private readonly probeMemo: boolean;
  /** Ranges the sync path just missed locally (bounded; consumed by the async path). */
  private readonly syncMissed = new Set<string>();
  stats: TierStats = emptyTierStats();
  constructor(
    store: ObjectStoreShape,
    private readonly cache: RangeCache = isolateCache,
    tiers: TableTiers = {},
  ) {
    this.source = tiers.source ?? storeSource(store);
    this.local = tiers.local;
    this.syncProbe = tiers.local ? (tiers.syncProbe ?? "none") : "none";
    this.probeMemo = tiers.probeMemo ?? true;
  }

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

  // ---- local tier (never fails a read) ----

  private probeSync(id: string): Uint8Array | undefined {
    try {
      const b = this.local!.getSync(id);
      if (b) this.stats.syncLocalHits++;
      else {
        this.stats.syncLocalMisses++;
        if (this.syncMissed.size >= 4096) this.syncMissed.clear();
        this.syncMissed.add(id);
      }
      return b;
    } catch {
      this.stats.localErrors++;
      return undefined;
    }
  }

  private probe(id: string): Uint8Array | undefined {
    if (!this.local) return undefined;
    if (this.syncMissed.delete(id)) {
      if (this.probeMemo) {
        this.stats.memoSkips++;
        return undefined;
      }
      this.stats.duplicateProbes++;
    }
    try {
      const b = this.local.getSync(id);
      b ? this.stats.localHits++ : this.stats.localMisses++;
      return b;
    } catch {
      this.stats.localErrors++;
      return undefined;
    }
  }

  private corrupt(id: string) {
    this.stats.localCorrupt++;
    try {
      this.local!.drop(id);
    } catch {
      this.stats.localErrors++;
    }
  }

  private offer(id: string, b: Uint8Array, r: ImmutableRange) {
    if (!this.local || r.intent === "compaction") return;
    try {
      this.local.offer(id, b, r);
      this.stats.offers++;
    } catch {
      this.stats.localErrors++;
    }
  }

  /** RAM miss: local tier (verified), else the source; cache the decoded value and offer the verified bytes. */
  private load<A>(ck: string, r: ImmutableRange, parse: (b: Uint8Array) => Effect.Effect<A, ReadError>, weight: (b: Uint8Array, a: A) => number): Effect.Effect<A, ReadError> {
    return this.once(
      ck,
      Effect.gen({ self: this }, function* () {
        const id = rangeId(r);
        const lb = this.probe(id);
        if (lb) {
          const x = yield* Effect.exit(parse(lb));
          if (x._tag === "Success") {
            this.cache.set(ck, x.value, weight(lb, x.value));
            return x.value;
          }
          this.corrupt(id);
        }
        this.stats.sourceGets++;
        const b = yield* this.source.get(r);
        if (!b) return yield* new MissingObject({ key: r.key });
        const a = yield* parse(b);
        this.cache.set(ck, a, weight(b, a));
        this.offer(id, b, r);
        return a;
      }),
    );
  }

  tail(ref: SstRef, intent: ReadIntent = "point"): Effect.Effect<SstTail, ReadError> {
    return Effect.suspend(() => {
      const ck = tailKey(ref);
      const hit = this.cache.get<SstTail>(ck);
      if (hit) return Effect.succeed(hit);
      return this.load(ck, tailRange(ref, intent), (b) => decode(() => SstTail.decode(b, ref.tailOffset, ref.footerCrc)), tailWeight);
    });
  }

  block(ref: SstRef, tail: SstTail, i: number, intent: ReadIntent = "point"): Effect.Effect<Version[], ReadError> {
    return Effect.suspend(() => {
      const e = tail.index[i]!;
      const ck = blockKey(ref, e);
      const hit = this.cache.get<Version[]>(ck);
      if (hit) return Effect.succeed(hit);
      return this.load(ck, blockRange(ref, e, intent), (b) => decode(() => decodeBlock(b)), blockWeight);
    });
  }

  /** Decoded entries of an immutable WAL object (verified against its sha256). */
  wal(w: { key: string; sha256: string }): Effect.Effect<WalEntries, ReadError> {
    return Effect.suspend(() => {
      const ck = `wal:${w.key}#${w.sha256}`;
      const hit = this.cache.get<WalEntries>(ck);
      if (hit) return Effect.succeed(hit);
      return this.load(
        ck,
        { key: w.key, check: w.sha256, offset: 0, length: null, kind: "wal", intent: "point" },
        (b) =>
          Effect.gen(function* () {
            if ((yield* sha256Hex(b)) !== w.sha256) return yield* new Corruption({ message: `WAL ${w.key} hash mismatch` });
            return yield* decode(() => decodeWal(b));
          }),
        (b) => b.length * 2,
      );
    });
  }

  // ---- synchronous path ----

  private syncTail(ref: SstRef, ck: string): SstTail | undefined {
    const id = rangeId(tailRange(ref, "point"));
    const b = this.probeSync(id);
    if (!b) return undefined;
    const t = trySync(() => SstTail.decode(b, ref.tailOffset, ref.footerCrc));
    if (!t.ok) return void this.corrupt(id);
    this.cache.set(ck, t.value, tailWeight(b));
    return t.value;
  }

  private syncBlock(ref: SstRef, e: { offset: number; length: number }, ck: string): Version[] | undefined {
    const id = rangeId(blockRange(ref, e, "point"));
    const b = this.probeSync(id);
    if (!b) return undefined;
    const vs = trySync(() => decodeBlock(b));
    if (!vs.ok) return void this.corrupt(id);
    this.cache.set(ck, vs.value, blockWeight(b, vs.value));
    return vs.value;
  }

  /**
   * Synchronous lookup using only RAM (and, per `syncProbe`, the local tier):
   * the version (or undefined when absent), or MISS when a range must be read (use `get`).
   */
  getCached(ref: SstRef, key: Uint8Array, atSeq: number): Version | undefined | typeof MISS {
    const tck = tailKey(ref);
    let tail = this.cache.get<SstTail>(tck);
    if (!tail) {
      if (this.syncProbe === "none") return MISS;
      tail = this.syncTail(ref, tck);
      if (!tail) return MISS;
    }
    if (!tail.bloom.mayContain(key)) return undefined;
    for (let i = tail.seekBlock(key, atSeq); i < tail.index.length; i++) {
      const e = tail.index[i]!;
      if (compareBytes(e.firstKey, key) > 0) return undefined;
      const bck = blockKey(ref, e);
      let vs = this.cache.get<Version[]>(bck);
      if (!vs) {
        if (this.syncProbe !== "all") return MISS;
        vs = this.syncBlock(ref, e, bck);
        if (!vs) return MISS;
      }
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
   * read-ahead span) per chunk. By default reads one block per ranged GET (cached,
   * intent "scan"). With `readaheadBytes`, consecutive blocks are fetched in one
   * ranged GET of at most that many bytes (uncached streaming, used by compaction).
   */
  iterate(ref: SstRef, start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): Pull<Version, ReadError> {
    let tail: SstTail | undefined;
    let i = -1;
    let finished = false;
    const self = this;
    const intent: ReadIntent = readaheadBytes > 0 ? "compaction" : "scan";
    return Effect.gen(function* () {
      if (finished) return undefined;
      if (!tail) {
        tail = yield* self.tail(ref, intent);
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
          self.stats.sourceGets++;
          const b = yield* self.source.get({ key: ref.key, check: crcHex(ref.footerCrc), offset: off, length: len, kind: "span", intent });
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
          blocks = [yield* self.block(ref, t, i, intent)];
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
