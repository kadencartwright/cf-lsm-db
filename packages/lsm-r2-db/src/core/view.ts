/** Read views shared by the owner (current reads) and the independent snapshot reader. */
import { Effect } from "effect";
import type { Memtable } from "./memtable.ts";
import { mergeSources, visible } from "./merge.ts";
import { collect, fromIterator, type Pull } from "./pull.ts";
import type { SstRef } from "./sst.ts";
import { iterateRun, MISS, pointTables, type ReadError, type TableReader } from "./tables.ts";
import type { Version } from "./types.ts";

export interface ReadView {
  /** Newest first. Versions with seq > atSeq are ignored. */
  mem: Memtable[];
  /** Overlapping tables, newest first. */
  l0: readonly SstRef[];
  /** Sorted runs in recency order (lowest level first); each non-overlapping and ordered by minKey. */
  runs: readonly (readonly SstRef[])[];
  atSeq: number;
}

/**
 * Newest visible version of `key` using only memory and cached table ranges:
 * the version (or undefined when absent), or MISS when a table range must be read.
 * Sources hold disjoint, decreasing seq ranges, so the first hit is the newest.
 */
export function viewGetSync(reader: TableReader, view: ReadView, key: Uint8Array): Version | undefined | typeof MISS {
  for (const m of view.mem) {
    const v = m.get(key, view.atSeq);
    if (v) return v;
  }
  for (const t of pointTables(view.l0, view.runs, key)) {
    if (t.minSeq > view.atSeq) continue;
    const v = reader.getCached(t, key, view.atSeq);
    if (v === MISS || v) return v;
  }
  return undefined;
}

/** Newest visible version of `key` (memory and cache first; table reads on a miss). */
export const viewGet = (reader: TableReader, view: ReadView, key: Uint8Array): Effect.Effect<Version | undefined, ReadError> =>
  Effect.suspend(() => {
    const hit = viewGetSync(reader, view, key);
    if (hit !== MISS) return Effect.succeed(hit);
    return Effect.gen(function* () {
      for (const m of view.mem) {
        const v = m.get(key, view.atSeq);
        if (v) return v;
      }
      for (const t of pointTables(view.l0, view.runs, key)) {
        if (t.minSeq > view.atSeq) continue;
        const v = yield* reader.get(t, key, view.atSeq);
        if (v) return v;
      }
      return undefined;
    });
  });

export interface ScanOptions {
  start?: Uint8Array;
  end?: Uint8Array;
  limit: number;
}

export interface ScanResult {
  items: { key: Uint8Array; value: Uint8Array; seq: number }[];
  /** Exclusive-resume key: pass as `start` (with `after: true`) to continue. */
  more: boolean;
}

/**
 * All versions of a view for keys in [start, end), merged in composite order.
 * `chunk` bounds how many merged versions are produced per pull (and so how far
 * the merge reads ahead in every source).
 */
export function viewVersions(reader: TableReader, view: ReadView, start?: Uint8Array, end?: Uint8Array, chunk = 1024): Pull<Version, ReadError> {
  return mergeSources([
    ...view.mem.map((m) => fromIterator(m.range(start, end, view.atSeq))),
    ...view.l0.filter((t) => t.minSeq <= view.atSeq).map((t) => reader.iterate(t, start, end)),
    ...view.runs.map((run) => iterateRun(reader, run, start, end)),
  ], chunk);
}

/** A page of visible items. The merge reads ahead only as far as the page needs (limit + 1 decides `more`). */
export const viewScan = (reader: TableReader, view: ReadView, o: ScanOptions): Effect.Effect<ScanResult, ReadError> =>
  collect(visible(viewVersions(reader, view, o.start, o.end, Math.max(1, Math.min(1024, o.limit + 1))), view.atSeq), o.limit);
