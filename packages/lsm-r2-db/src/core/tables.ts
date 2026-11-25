/** SST and WAL access via targeted ranged reads, with a disposable immutable-range cache and optional tiers below it. */
import { Deferred, Effect, Exit } from "effect";
import { compareBytes, CorruptionError, sha256Hex } from "./bytes.ts";
import { Corruption, MissingObject, type StorageError } from "./errors.ts";
import { decodeWal } from "./log.ts";
import { concat, type Pull } from "./pull.ts";
import { compareVersion, decodeBlock, SstTail, type SstRef } from "./sst.ts";
import { type AdmissionConfig, defaultAdmission, emptyTierStats, type ImmutableRange, type LocalRangeTier, rangeId, type RangeSource, type ReadIntent, SeenSet, storeSource, type SyncProbe, type TableTiers, type TierStats } from "./ranges.ts";
import type { ObjectStoreShape } from "./store.ts";
import type { Version } from "./types.ts";

/** Marker: a cached-only lookup needs I/O. */
export const MISS: unique symbol = Symbol("MISS");

/** Everything a table read can fail with. */
export type ReadError = StorageError | MissingObject | Corruption;

/** Run a pure decoder; codec corruption becomes a typed `Corruption`. */
export const decode = <A>(f: () => A): Effect.Effect<A, Corruption> =>
  Effect.try({ try: f, catch: (e) => (e instanceof CorruptionError ? new Corruption({ message: e.message }) : new Corruption({ message: String(e) })) });

/** A RAM cache entry. `hits` counts RAM hits; `raw`/`admitted` serve late admission (meta-repeat). */
export interface CacheEntry {
  v: unknown;
  w: number;
  hits: number;
  raw?: Uint8Array;
  admitted?: boolean;
}

/**
 * Byte-weighted LRU keyed by immutable object identity + byte range. Objects
 * are never rewritten under the same key, so entries never need invalidation;
 * the cache can be dropped at any time.
 */
export class RangeCache {
  private map = new Map<string, CacheEntry>();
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
  /** Like `get`, returning the entry and counting the hit on it. */
  entry(k: string): CacheEntry | undefined {
    const e = this.map.get(k);
    if (!e) {
      this.misses++;
      return undefined;
    }
    this.hits++;
    e.hits++;
    this.map.delete(k);
    this.map.set(k, e);
    return e;
  }
  set(k: string, v: unknown, w: number, extra?: { raw?: Uint8Array; admitted?: boolean }): CacheEntry | undefined {
    if (w > this.capacity) return undefined;
    const old = this.map.get(k);
    if (old) {
      this.used -= old.w;
      this.map.delete(k);
    }
    const e: CacheEntry = { v, w, hits: 0, ...extra };
    this.map.set(k, e);
    this.used += w;
    for (const [key, x] of this.map) {
      if (this.used <= this.capacity) break;
      this.map.delete(key);
      this.used -= x.w;
    }
    return e;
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
type Kind = "tail" | "block" | "wal";
const kindOf = (r: ImmutableRange): Kind => (r.kind === "span" ? "block" : r.kind);

/**
 * Reads SST tails/blocks and WAL objects: decoded RAM cache, then the optional
 * local tier, then the range source. Without a local tier the RAM path is
 * exactly as before (no hit counting, no admission work).
 */
export class TableReader {
  /** Single-flight: concurrent misses on the same immutable range share one probe and one GET. */
  private inflight = new Map<string, Deferred.Deferred<unknown, ReadError>>();
  readonly source: RangeSource;
  private readonly local: LocalRangeTier | undefined;
  private readonly syncProbe: SyncProbe;
  private readonly probeMemo: boolean;
  private readonly admission: AdmissionConfig;
  private readonly seen: SeenSet | null;
  private readonly lateAdmit: boolean;
  readonly shortScanBlocks: number;
  /** Ranges the sync path just missed locally (bounded; consumed by the async path). */
  private readonly syncMissed = new Set<string>();
  /** Ranges dropped as corrupt, awaiting their re-read (bounded). */
  private readonly repairs = new Set<string>();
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
    this.admission = { ...defaultAdmission, ...tiers.admission };
    this.admission.repeat = Math.max(2, this.admission.repeat);
    this.seen = tiers.local && this.admission.policy !== "all" ? new SeenSet(this.admission.seenEntries) : null;
    this.lateAdmit = !!tiers.local && this.admission.policy === "meta-repeat";
    this.shortScanBlocks = tiers.shortScanBlocks ?? 4;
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

  // ---- RAM (hit counting and late admission only with a local tier) ----

  private ram<T>(ck: string, kind: Kind): T | undefined {
    if (!this.local) return this.cache.get<T>(ck);
    const e = this.cache.entry(ck);
    if (!e) return undefined;
    this.stats.byKind[kind].ram++;
    return e.v as T;
  }

  private ramBlock(ck: string, ref: SstRef, ie: { offset: number; length: number }, intent: ReadIntent): Version[] | undefined {
    if (!this.local) return this.cache.get<Version[]>(ck);
    const e = this.cache.entry(ck);
    if (!e) return undefined;
    this.stats.byKind.block.ram++;
    // meta-repeat: the repeat-th logical access offers the bytes RAM already holds (no refetch, no re-encoding).
    if (this.lateAdmit && !e.admitted && e.raw && e.hits + 1 >= this.admission.repeat && (intent === "point" || intent === "scan")) {
      const r = blockRange(ref, ie, intent);
      e.admitted = this.offer(rangeId(r), e.raw, r);
      if (e.admitted) this.stats.lateOffers++;
      e.raw = undefined;
    }
    return e.v as Version[];
  }

  // ---- local tier (never fails a read) ----

  private probeSync(id: string, kind: Kind): Uint8Array | undefined {
    try {
      const b = this.local!.getSync(id);
      if (b) {
        this.stats.syncLocalHits++;
        this.stats.byKind[kind].local++;
      } else {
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

  private probe(id: string, kind: Kind): Uint8Array | undefined {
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
      if (b) {
        this.stats.localHits++;
        this.stats.byKind[kind].local++;
      } else this.stats.localMisses++;
      return b;
    } catch {
      this.stats.localErrors++;
      return undefined;
    }
  }

  private corrupt(id: string) {
    this.stats.localCorrupt++;
    if (this.repairs.size >= 4096) this.repairs.clear();
    this.repairs.add(id);
    try {
      this.local!.drop(id);
    } catch {
      this.stats.localErrors++;
    }
  }

  private offer(id: string, b: Uint8Array, r: ImmutableRange): boolean {
    try {
      this.local!.offer(id, b, r);
      this.stats.offers++;
      this.stats.byKind[kindOf(r)].offers++;
      return true;
    } catch {
      this.stats.localErrors++;
      return false;
    }
  }

  /** Admission at a source read: offer now, and/or keep the raw bytes in RAM for a later offer. */
  private admit(id: string, r: ImmutableRange): { now: boolean; keepRaw: boolean } {
    const a = this.admission;
    if (r.intent !== "point" && r.intent !== "scan") return { now: false, keepRaw: false };
    if (r.kind === "wal") return { now: a.wal, keepRaw: false };
    if (r.kind === "tail") return { now: a.policy === "second-fetch" ? this.seen!.seen(id) : true, keepRaw: false };
    if (a.policy === "all") return { now: true, keepRaw: false };
    const again = this.seen!.seen(id);
    return { now: again, keepRaw: !again && a.policy === "meta-repeat" };
  }

  /**
   * RAM miss: local tier (verified), else the source; cache the decoded value
   * (unless `fill` is false: bulk scans) and offer the verified bytes per the
   * admission policy.
   */
  private load<A>(ck: string, r: ImmutableRange, parse: (b: Uint8Array) => Effect.Effect<A, ReadError>, weight: (b: Uint8Array, a: A) => number, fill = true): Effect.Effect<A, ReadError> {
    return this.once(
      ck,
      Effect.gen({ self: this }, function* () {
        const kind = kindOf(r);
        const id = rangeId(r);
        const lb = r.intent === "compaction" ? undefined : this.probe(id, kind);
        if (lb) {
          const x = yield* Effect.exit(parse(lb));
          if (x._tag === "Success") {
            if (fill) this.cache.set(ck, x.value, weight(lb, x.value), { admitted: true });
            return x.value;
          }
          this.corrupt(id);
        }
        this.stats.sourceGets++;
        if (this.local) this.stats.byKind[kind].source++;
        const b = yield* this.source.get(r);
        if (!b) return yield* new MissingObject({ key: r.key });
        const a = yield* parse(b);
        if (!fill) this.stats.bulkReads++;
        if (!this.local) {
          if (fill) this.cache.set(ck, a, weight(b, a));
          return a;
        }
        // A range found corrupt locally was admitted before: re-offer the good bytes whatever the policy.
        const d = this.repairs.delete(id) ? { now: true, keepRaw: false } : this.admit(id, r);
        const admitted = d.now && this.offer(id, b, r);
        if (!d.now) this.stats.notAdmitted++;
        if (fill) this.cache.set(ck, a, weight(b, a), d.keepRaw ? { raw: b } : { admitted });
        return a;
      }),
    );
  }

  tail(ref: SstRef, intent: ReadIntent = "point"): Effect.Effect<SstTail, ReadError> {
    return Effect.suspend(() => {
      const ck = tailKey(ref);
      const hit = this.ram<SstTail>(ck, "tail");
      if (hit) return Effect.succeed(hit);
      return this.load(ck, tailRange(ref, intent), (b) => decode(() => SstTail.decode(b, ref.tailOffset, ref.footerCrc)), tailWeight);
    });
  }

  block(ref: SstRef, tail: SstTail, i: number, intent: ReadIntent = "point"): Effect.Effect<Version[], ReadError> {
    return Effect.suspend(() => {
      const e = tail.index[i]!;
      const ck = blockKey(ref, e);
      const hit = this.ramBlock(ck, ref, e, intent);
      if (hit) return Effect.succeed(hit);
      return this.load(ck, blockRange(ref, e, intent), (b) => decode(() => decodeBlock(b)), blockWeight, intent !== "bulk");
    });
  }

  /** Decoded entries of an immutable WAL object (verified against its sha256). */
  wal(w: { key: string; sha256: string }): Effect.Effect<WalEntries, ReadError> {
    return Effect.suspend(() => {
      const ck = `wal:${w.key}#${w.sha256}`;
      const hit = this.ram<WalEntries>(ck, "wal");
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
    const b = this.probeSync(id, "tail");
    if (!b) return undefined;
    const t = trySync(() => SstTail.decode(b, ref.tailOffset, ref.footerCrc));
    if (!t.ok) return void this.corrupt(id);
    this.cache.set(ck, t.value, tailWeight(b), { admitted: true });
    return t.value;
  }

  private syncBlock(ref: SstRef, e: { offset: number; length: number }, ck: string): Version[] | undefined {
    const id = rangeId(blockRange(ref, e, "point"));
    const b = this.probeSync(id, "block");
    if (!b) return undefined;
    const vs = trySync(() => decodeBlock(b));
    if (!vs.ok) return void this.corrupt(id);
    this.cache.set(ck, vs.value, blockWeight(b, vs.value), { admitted: true });
    return vs.value;
  }

  /**
   * Synchronous lookup using only RAM (and, per `syncProbe`, the local tier):
   * the version (or undefined when absent), or MISS when a range must be read (use `get`).
   */
  getCached(ref: SstRef, key: Uint8Array, atSeq: number): Version | undefined | typeof MISS {
    const tck = tailKey(ref);
    let tail = this.ram<SstTail>(tck, "tail");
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
      let vs = this.ramBlock(bck, ref, e, "point");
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
   * read-ahead span) per chunk. By default reads one block per ranged GET: the
   * first `shortScanBlocks` with intent "scan" (cached, admissible), the rest
   * "bulk" (RAM and local hits used, neither filled). With `readaheadBytes`,
   * consecutive blocks are fetched in one ranged GET of at most that many bytes
   * (uncached streaming, used by compaction).
   */
  iterate(ref: SstRef, start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): Pull<Version, ReadError> {
    let tail: SstTail | undefined;
    let i = -1;
    let finished = false;
    let read = 0;
    const self = this;
    const compaction = readaheadBytes > 0;
    return Effect.gen(function* () {
      if (finished) return undefined;
      if (!tail) {
        tail = yield* self.tail(ref, compaction ? "compaction" : "scan");
        i = start ? tail.seekBlock(start, Number.MAX_SAFE_INTEGER) : 0;
      }
      const t = tail;
      while (i < t.index.length) {
        if (end && compareBytes(t.index[i]!.firstKey, end) >= 0) break;
        let blocks: Version[][];
        if (compaction) {
          let j = i;
          const off = t.index[i]!.offset;
          let len = 0;
          while (j < t.index.length && (j === i || len + t.index[j]!.length + 4 <= readaheadBytes) && !(end && compareBytes(t.index[j]!.firstKey, end) >= 0)) {
            len += t.index[j]!.length + 4;
            j++;
          }
          self.stats.sourceGets++;
          const b = yield* self.source.get({ key: ref.key, check: crcHex(ref.footerCrc), offset: off, length: len, kind: "span", intent: "compaction" });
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
          blocks = [yield* self.block(ref, t, i, read++ < self.shortScanBlocks ? "scan" : "bulk")];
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
export function l1Overlapping(run: readonly SstRef[], start?: Uint8Array, end?: Uint8Array): SstRef[] {
  const s = start ? hexOf(start) : undefined;
  const e = end ? hexOf(end) : undefined;
  return run.filter((t) => (s === undefined || t.maxKey >= s) && (e === undefined || t.minKey < e));
}

/** Concatenated iteration over a sorted run. */
export function iterateRun(reader: TableReader, run: readonly SstRef[], start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): Pull<Version, ReadError> {
  return concat(l1Overlapping(run, start, end).map((t) => () => reader.iterate(t, start, end, readaheadBytes)));
}

export function pointTables(l0: readonly SstRef[], runs: readonly (readonly SstRef[])[], key: Uint8Array): SstRef[] {
  const h = hexOf(key);
  const out = l0.filter((t) => t.minKey <= h && t.maxKey >= h);
  for (const run of runs) {
    const t = run.find((x) => x.minKey <= h && x.maxKey >= h);
    if (t) out.push(t);
  }
  return out;
}
