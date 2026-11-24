/** SST access via targeted ranged reads, with a disposable immutable-range cache. */
import { compareBytes } from "./bytes.ts";
import { compareVersion, decodeBlock, SstTail, type SstRef } from "./sst.ts";
import type { ObjectStore } from "./store.ts";
import type { Version } from "./types.ts";

export class MissingObjectError extends Error {
  override name = "MissingObjectError";
  constructor(readonly key: string) {
    super(`object ${key} is missing`);
  }
}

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
  private inflight = new Map<string, Promise<unknown>>();
  private once<T>(ck: string, f: () => Promise<T>): Promise<T> {
    const p = this.inflight.get(ck);
    if (p) return p as Promise<T>;
    const q = f().finally(() => this.inflight.delete(ck));
    this.inflight.set(ck, q);
    return q;
  }
  constructor(
    private readonly store: ObjectStore,
    private readonly cache: RangeCache = isolateCache,
  ) {}

  async tail(ref: SstRef): Promise<SstTail> {
    const ck = `${ref.key}@${ref.tailOffset}+${ref.bytes - ref.tailOffset}`;
    const hit = this.cache.get<SstTail>(ck);
    if (hit) return hit;
    return this.once(ck, async () => {
      const b = await this.store.get(ref.key, { offset: ref.tailOffset, length: ref.bytes - ref.tailOffset });
      if (!b) throw new MissingObjectError(ref.key);
      const t = SstTail.decode(b, ref.tailOffset, ref.footerCrc);
      this.cache.set(ck, t, b.length + 256);
      return t;
    });
  }

  async block(ref: SstRef, tail: SstTail, i: number): Promise<Version[]> {
    const e = tail.index[i]!;
    const ck = `${ref.key}@${e.offset}+${e.length + 4}`;
    const hit = this.cache.get<Version[]>(ck);
    if (hit) return hit;
    return this.once(ck, async () => {
      const b = await this.store.get(ref.key, { offset: e.offset, length: e.length + 4 });
      if (!b) throw new MissingObjectError(ref.key);
      const vs = decodeBlock(b);
      this.cache.set(ck, vs, b.length + vs.length * 48);
      return vs;
    });
  }

  /** Newest version of `key` with seq <= atSeq in this table. */
  async get(ref: SstRef, key: Uint8Array, atSeq: number): Promise<Version | undefined> {
    const tail = await this.tail(ref);
    if (!tail.bloom.mayContain(key)) return undefined;
    for (let i = tail.seekBlock(key, atSeq); i < tail.index.length; i++) {
      if (compareBytes(tail.index[i]!.firstKey, key) > 0) return undefined;
      for (const v of await this.block(ref, tail, i)) {
        const c = compareBytes(v.key, key);
        if (c > 0) return undefined;
        if (c === 0 && v.seq <= atSeq) return v;
      }
    }
    return undefined;
  }

  /**
   * Versions in composite order for keys in [start, end). By default reads one
   * block per ranged GET (cached). With `readaheadBytes`, consecutive blocks are
   * fetched in one ranged GET of at most that many bytes (uncached streaming,
   * used by compaction): memory stays bounded by one chunk per source.
   */
  async *iterate(ref: SstRef, start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): AsyncGenerator<Version> {
    const tail = await this.tail(ref);
    const first = start ? tail.seekBlock(start, Number.MAX_SAFE_INTEGER) : 0;
    for (let i = first; i < tail.index.length; ) {
      if (end && compareBytes(tail.index[i]!.firstKey, end) >= 0) return;
      let blocks: Version[][];
      if (readaheadBytes > 0) {
        let j = i;
        const off = tail.index[i]!.offset;
        let len = 0;
        while (j < tail.index.length && (j === i || len + tail.index[j]!.length + 4 <= readaheadBytes) && !(end && compareBytes(tail.index[j]!.firstKey, end) >= 0)) {
          len += tail.index[j]!.length + 4;
          j++;
        }
        const b = await this.store.get(ref.key, { offset: off, length: len });
        if (!b || b.length !== len) throw new MissingObjectError(ref.key);
        blocks = [];
        for (let k = i; k < j; k++) {
          const e = tail.index[k]!;
          blocks.push(decodeBlock(b.subarray(e.offset - off, e.offset - off + e.length + 4)));
        }
        i = j;
      } else {
        blocks = [await this.block(ref, tail, i)];
        i++;
      }
      for (const vs of blocks)
        for (const v of vs) {
          if (start && compareVersion(v.key, v.seq, start, Number.MAX_SAFE_INTEGER) < 0) continue;
          if (end && compareBytes(v.key, end) >= 0) return;
          yield v;
        }
    }
  }
}

const hexOf = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

/** Tables of a sorted, non-overlapping run that may intersect [start, end). */
export function l1Overlapping(l1: readonly SstRef[], start?: Uint8Array, end?: Uint8Array): SstRef[] {
  const s = start ? hexOf(start) : undefined;
  const e = end ? hexOf(end) : undefined;
  return l1.filter((t) => (s === undefined || t.maxKey >= s) && (e === undefined || t.minKey < e));
}

/** Concatenate iteration over a sorted run. */
export async function* iterateRun(reader: TableReader, run: readonly SstRef[], start?: Uint8Array, end?: Uint8Array, readaheadBytes = 0): AsyncGenerator<Version> {
  for (const t of l1Overlapping(run, start, end)) yield* reader.iterate(t, start, end, readaheadBytes);
}

export function pointTables(l0: readonly SstRef[], l1: readonly SstRef[], key: Uint8Array): SstRef[] {
  const h = hexOf(key);
  const out = l0.filter((t) => t.minKey <= h && t.maxKey >= h);
  const l1t = l1.find((t) => t.minKey <= h && t.maxKey >= h);
  if (l1t) out.push(l1t);
  return out;
}
