/** Merge iteration, MVCC visibility and snapshot-aware retention (pure). */
import { compareBytes } from "./bytes.ts";
import { compareVersion } from "./sst.ts";
import type { Version } from "./types.ts";

export type VersionSource = AsyncIterator<Version> | Iterator<Version>;

/**
 * K-way merge of sources each sorted in composite order. Sources are given
 * newest-first; on an exact (key, seq) duplicate the earlier source wins.
 */
export async function* mergeSources(sources: VersionSource[]): AsyncGenerator<Version> {
  const heads: (Version | undefined)[] = await Promise.all(sources.map(async (s) => (await s.next()).value as Version | undefined));
  const live = () => heads.some((h) => h !== undefined);
  while (live()) {
    let best = -1;
    for (let i = 0; i < heads.length; i++) {
      const h = heads[i];
      if (!h) continue;
      if (best < 0) best = i;
      else {
        const b = heads[best]!;
        if (compareVersion(h.key, h.seq, b.key, b.seq) < 0) best = i;
      }
    }
    const v = heads[best]!;
    // Drop exact duplicates from older sources.
    for (let i = 0; i < heads.length; i++) {
      if (i === best) continue;
      while (heads[i] && heads[i]!.seq === v.seq && compareBytes(heads[i]!.key, v.key) === 0) {
        heads[i] = (await sources[i]!.next()).value as Version | undefined;
      }
    }
    heads[best] = (await sources[best]!.next()).value as Version | undefined;
    yield v;
  }
}

/** Newest visible value per key at `atSeq`; tombstones hide older versions. */
export async function* visible(src: AsyncIterable<Version>, atSeq: number): AsyncGenerator<{ key: Uint8Array; value: Uint8Array; seq: number }> {
  let cur: Uint8Array | null = null;
  let resolved = false;
  for await (const v of src) {
    if (!cur || compareBytes(cur, v.key) !== 0) {
      cur = v.key;
      resolved = false;
    }
    if (resolved || v.seq > atSeq) continue;
    resolved = true;
    if (v.value !== null) yield { key: v.key, value: v.value, seq: v.seq };
  }
}

/**
 * Snapshot-aware retention for one key's versions (newest first). Keeps the
 * newest version overall plus, for each retained snapshot seq, the newest version
 * at or below it. When `bottommost` (no older data for this key exists outside
 * the inputs), trailing tombstones are dropped: absence and a tombstone are then
 * indistinguishable to every retained reader, so nothing can be resurrected.
 */
export interface RetainExtra {
  /** Keep every version with seq > keepAbove (unread changes of a registered consumer). */
  keepAbove?: number;
  /** Opt-in eviction cutoff for this key: versions with seq <= cutoff are dropped unless a snapshot can see them. */
  evictCutoff?: number;
  /** Highest live snapshot seq (any snapshot >= a version's seq may see it). */
  maxSnapshotSeq?: number;
}

export function retainVersions(versions: Version[], snapshotSeqsDesc: readonly number[], bottommost: boolean, extra: RetainExtra = {}): Version[] {
  const keep = new Set<number>();
  if (versions.length) keep.add(0);
  let vi = 0;
  for (const s of snapshotSeqsDesc) {
    while (vi < versions.length && versions[vi]!.seq > s) vi++;
    if (vi < versions.length) keep.add(vi);
  }
  if (extra.keepAbove !== undefined) for (let i = 0; i < versions.length; i++) if (versions[i]!.seq > extra.keepAbove) keep.add(i);
  let kept = versions.filter((_, i) => keep.has(i));
  if (extra.evictCutoff !== undefined) {
    const cut = extra.evictCutoff;
    const snap = extra.maxSnapshotSeq ?? -1;
    kept = kept.filter((v) => !(v.seq <= cut && v.seq > snap));
  }
  if (bottommost) while (kept.length && kept[kept.length - 1]!.value === null) kept.pop();
  return kept;
}

/** Group a composite-ordered stream by key and apply `retainVersions`. */
export async function* retain(
  src: AsyncIterable<Version>,
  snapshotSeqsDesc: readonly number[],
  bottommost: boolean,
  opts: { keepAbove?: number; keepAboveFor?: (key: Uint8Array) => number | undefined; maxSnapshotSeq?: number; evictFor?: (key: Uint8Array) => number | undefined } = {},
): AsyncGenerator<Version> {
  let group: Version[] = [];
  const keepAbove = (key: Uint8Array) => {
    const scoped = opts.keepAboveFor?.(key);
    if (scoped === undefined) return opts.keepAbove;
    return opts.keepAbove === undefined ? scoped : Math.min(opts.keepAbove, scoped);
  };
  const flush = () => retainVersions(group, snapshotSeqsDesc, bottommost, { keepAbove: keepAbove(group[0]!.key), maxSnapshotSeq: opts.maxSnapshotSeq, evictCutoff: opts.evictFor?.(group[0]!.key) });
  for await (const v of src) {
    if (group.length && compareBytes(group[0]!.key, v.key) !== 0) {
      yield* flush();
      group = [];
    }
    group.push(v);
  }
  if (group.length) yield* flush();
}

/** Byte-prefix test (retention policies are prefix scoped). */
export function hasPrefix(key: Uint8Array, prefix: Uint8Array) {
  if (key.length < prefix.length) return false;
  for (let i = 0; i < prefix.length; i++) if (key[i] !== prefix[i]) return false;
  return true;
}
