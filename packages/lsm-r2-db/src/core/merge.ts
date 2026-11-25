/** Merge iteration, MVCC visibility and snapshot-aware retention (pure). */
import { Effect } from "effect";
import { compareBytes } from "./bytes.ts";
import type { Pull } from "./pull.ts";
import { compareVersion } from "./sst.ts";
import type { Version } from "./types.ts";

/**
 * K-way merge of sources each sorted in composite order (key asc, seq desc).
 * Sources are given newest-first; on an exact (key, seq) duplicate the earlier
 * source wins and the others' copies are dropped. Chunked: the comparison loop is
 * synchronous; a source is pulled only when its current chunk is exhausted.
 */
export function mergeSources<E>(sources: ReadonlyArray<Pull<Version, E>>, chunkSize = 1024): Pull<Version, E> {
  const n = sources.length;
  const bufs: (ReadonlyArray<Version> | undefined)[] = new Array(n).fill(undefined);
  const pos: number[] = new Array(n).fill(0);
  const done: boolean[] = new Array(n).fill(false);
  const refill = (i: number) =>
    Effect.gen(function* () {
      while (!done[i] && (bufs[i] === undefined || pos[i]! >= bufs[i]!.length)) {
        const c = yield* sources[i]!;
        if (c === undefined) {
          done[i] = true;
          bufs[i] = undefined;
        } else {
          bufs[i] = c;
          pos[i] = 0;
        }
      }
    });
  const head = (i: number) => (done[i] ? undefined : bufs[i]![pos[i]!]);
  let started = false;
  return Effect.gen(function* () {
    if (!started) {
      started = true;
      for (let i = 0; i < n; i++) yield* refill(i);
    }
    const out: Version[] = [];
    while (out.length < chunkSize) {
      let best = -1;
      for (let i = 0; i < n; i++) {
        const h = head(i);
        if (!h) continue;
        if (best < 0) best = i;
        else {
          const b = head(best)!;
          if (compareVersion(h.key, h.seq, b.key, b.seq) < 0) best = i;
        }
      }
      if (best < 0) break;
      const v = head(best)!;
      pos[best]!++;
      if (pos[best]! >= bufs[best]!.length) yield* refill(best);
      // Drop exact duplicates from older sources.
      for (let i = 0; i < n; i++) {
        if (i === best) continue;
        for (let h = head(i); h && h.seq === v.seq && compareBytes(h.key, v.key) === 0; h = head(i)) {
          pos[i]!++;
          if (pos[i]! >= bufs[i]!.length) yield* refill(i);
        }
      }
      out.push(v);
    }
    return out.length ? out : undefined;
  });
}

/** Newest visible value per key at `atSeq`; tombstones hide older versions. */
export function visible<E>(src: Pull<Version, E>, atSeq: number): Pull<{ key: Uint8Array; value: Uint8Array; seq: number }, E> {
  let cur: Uint8Array | null = null;
  let resolved = false;
  return Effect.gen(function* () {
    for (;;) {
      const c = yield* src;
      if (c === undefined) return undefined;
      const out: { key: Uint8Array; value: Uint8Array; seq: number }[] = [];
      for (const v of c) {
        if (!cur || compareBytes(cur, v.key) !== 0) {
          cur = v.key;
          resolved = false;
        }
        if (resolved || v.seq > atSeq) continue;
        resolved = true;
        if (v.value !== null) out.push({ key: v.key, value: v.value, seq: v.seq });
      }
      if (out.length) return out;
    }
  });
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

/** Group a composite-ordered pull by key and apply `retainVersions`. */
export function retain<E>(
  src: Pull<Version, E>,
  snapshotSeqsDesc: readonly number[],
  bottommost: boolean,
  opts: { keepAbove?: number; keepAboveFor?: (key: Uint8Array) => number | undefined; maxSnapshotSeq?: number; evictFor?: (key: Uint8Array) => number | undefined } = {},
): Pull<Version, E> {
  const keepAbove = (key: Uint8Array) => {
    const scoped = opts.keepAboveFor?.(key);
    if (scoped === undefined) return opts.keepAbove;
    return opts.keepAbove === undefined ? scoped : Math.min(opts.keepAbove, scoped);
  };
  const flush = (group: Version[]) => retainVersions(group, snapshotSeqsDesc, bottommost, { keepAbove: keepAbove(group[0]!.key), maxSnapshotSeq: opts.maxSnapshotSeq, evictCutoff: opts.evictFor?.(group[0]!.key) });
  let group: Version[] = [];
  let ended = false;
  return Effect.gen(function* () {
    while (!ended) {
      const c = yield* src;
      const out: Version[] = [];
      if (c === undefined) {
        ended = true;
        if (group.length) out.push(...flush(group));
        group = [];
      } else
        for (const v of c) {
          if (group.length && compareBytes(group[0]!.key, v.key) !== 0) {
            out.push(...flush(group));
            group = [];
          }
          group.push(v);
        }
      if (out.length) return out;
    }
    return undefined;
  });
}

/** Byte-prefix test (retention policies are prefix scoped). */
export function hasPrefix(key: Uint8Array, prefix: Uint8Array) {
  if (key.length < prefix.length) return false;
  for (let i = 0; i < prefix.length; i++) if (key[i] !== prefix[i]) return false;
  return true;
}
