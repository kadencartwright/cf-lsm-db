/**
 * Sorted runs: the persisted shape of the LSM below L0 (format 2; format 1 is
 * the special case of one run "L1" at level 1).
 *
 * A run is an immutable, ordered list of non-overlapping tables with a stable
 * id. `level` is its recency rank: for any key, versions in a run of lower level
 * are newer than versions in a run of higher level, and every L0 table is newer
 * than every run. Levels are unique (one run per level): that is the only shape
 * validated today. L0 sublevels or several runs per level (tiered/hybrid) would
 * need an explicit rank beyond `level` and are NOT supported.
 *
 * Membership changes (compaction outputs, trivial moves) are validated here,
 * independent of any planner: the change must keep every run sorted and
 * non-overlapping, take L0 inputs only from the oldest end, move tables only
 * downward, and never place data below a run that holds newer versions of the
 * same keys (the recency rule below). Table identity (object key) is preserved
 * by moves, so caches, snapshots, leases, pins and GC see the same objects.
 */
import type { SstRef } from "./sst.ts";

export interface SortedRun {
  id: string;
  /** Recency rank (>= 1): lower is newer. Unique per state. */
  level: number;
  /** Ordered by minKey, non-overlapping. */
  tables: SstRef[];
}

/** The format-1 layout: one run at level 1. */
export const V1_RUN_ID = "L1";
export const v1Runs = (l1: SstRef[]): SortedRun[] => [{ id: V1_RUN_ID, level: 1, tables: l1 }];

/** A membership change: compaction outputs and/or trivial moves (format 2 records). */
export interface RunChange {
  jobId?: string;
  /** L0 inputs by id: must be the oldest L0 tables. */
  removeL0: string[];
  /** Per run (existing, or created with this id and level): tables removed and added. */
  runs: { id: string; level: number; remove: string[]; add: SstRef[] }[];
}

export class RunChangeError extends Error {}
const bad = (m: string): never => {
  throw new RunChangeError(m);
};
const byMin = (a: SstRef, b: SstRef) => (a.minKey < b.minKey ? -1 : a.minKey > b.minKey ? 1 : 0);
const overlaps = (a: { minKey: string; maxKey: string }, b: { minKey: string; maxKey: string }) => a.maxKey >= b.minKey && a.minKey <= b.maxKey;
const sameObject = (a: SstRef, b: SstRef) => a.key === b.key && a.bytes === b.bytes && a.footerCrc === b.footerCrc && a.tailOffset === b.tailOffset;

/** Structural invariants of a run list (sorted, non-overlapping, unique levels, ordered by level). */
export function checkRuns(runs: readonly SortedRun[]) {
  const ids = new Set<string>();
  for (let i = 0; i < runs.length; i++) {
    const r = runs[i]!;
    if (!(r.level >= 1) || !Number.isInteger(r.level)) bad(`run ${r.id}: invalid level ${r.level}`);
    if (ids.has(r.id)) bad(`duplicate run id ${r.id}`);
    ids.add(r.id);
    if (i > 0 && runs[i - 1]!.level >= r.level) bad(`runs must be ordered by unique level (${runs[i - 1]!.level} then ${r.level})`);
    for (let j = 1; j < r.tables.length; j++) if (r.tables[j - 1]!.maxKey >= r.tables[j]!.minKey) bad(`run ${r.id}: tables overlap or are unordered`);
  }
}

/**
 * Apply a change to (l0, runs); returns the new layout and the object keys that
 * left the live set (retired). Throws RunChangeError when the change is invalid.
 */
export function applyRunChange(l0: readonly SstRef[], runs: readonly SortedRun[], c: RunChange): { l0: SstRef[]; runs: SortedRun[]; retired: string[] } {
  // L0 inputs: exactly the oldest tables.
  const n = c.removeL0.length;
  const oldest = new Set(l0.slice(l0.length - n).map((t) => t.id));
  if (new Set(c.removeL0).size !== n || !c.removeL0.every((id) => oldest.has(id))) bad("L0 inputs must be the oldest L0 tables");
  const removedFrom = new Map<string, { t: SstRef; level: number }>();
  for (const t of l0.slice(l0.length - n)) removedFrom.set(t.id, { t, level: 0 });

  const byId = new Map(runs.map((r) => [r.id, r]));
  const next = new Map(runs.map((r) => [r.id, { ...r, tables: [...r.tables] }]));
  const added: { t: SstRef; level: number }[] = [];
  const seenRun = new Set<string>();
  for (const e of c.runs) {
    if (seenRun.has(e.id)) bad(`run ${e.id} listed twice`);
    seenRun.add(e.id);
    const cur = byId.get(e.id);
    if (cur && cur.level !== e.level) bad(`run ${e.id} is at level ${cur.level}, not ${e.level}`);
    if (!cur) {
      if (runs.some((r) => r.level === e.level)) bad(`level ${e.level} already has a run`);
      if (e.remove.length) bad(`new run ${e.id} cannot remove tables`);
      next.set(e.id, { id: e.id, level: e.level, tables: [] });
    }
    const run = next.get(e.id)!;
    for (const id of e.remove) {
      const i = run.tables.findIndex((t) => t.id === id);
      if (i < 0) bad(`table ${id} is not in run ${e.id}`);
      if (removedFrom.has(id)) bad(`table ${id} removed twice`);
      removedFrom.set(id, { t: run.tables[i]!, level: e.level });
      run.tables.splice(i, 1);
    }
    for (const t of e.add) added.push({ t, level: e.level });
  }
  const live = new Set([...l0.map((t) => t.id), ...runs.flatMap((r) => r.tables.map((t) => t.id))]);
  const addedIds = new Set<string>();
  for (const { t, level } of added) {
    if (addedIds.has(t.id)) bad(`table ${t.id} added twice`);
    addedIds.add(t.id);
    const from = removedFrom.get(t.id);
    if (from) {
      if (!sameObject(from.t, t)) bad(`moved table ${t.id} changed identity`);
      if (level <= from.level) bad(`table ${t.id} may only move to a deeper level`);
    } else if (live.has(t.id)) bad(`table ${t.id} is already live`);
  }
  for (const e of c.runs) {
    const run = next.get(e.id)!;
    run.tables.push(...e.add);
    run.tables.sort(byMin);
  }
  const out = [...next.values()].filter((r) => r.tables.length > 0).sort((a, b) => a.level - b.level);
  checkRuns(out);

  // Recency: data placed at level L whose newest source was at level S must not pass a
  // remaining run R (S < R.level < L) holding any of the same keys, nor (when moving
  // out of L0) remaining L0 tables older than it (excluded by the oldest-suffix rule).
  const inputs = [...removedFrom.values()].filter((x) => !addedIds.has(x.t.id));
  for (const { t, level } of added) {
    const moved = removedFrom.get(t.id);
    const sources = moved && addedIds.has(t.id) ? [moved] : inputs.filter((x) => overlaps(x.t, t));
    if (!moved && sources.length === 0) bad(`output ${t.id} has no overlapping input`);
    const top = Math.min(...sources.map((x) => x.level));
    if (sources.some((x) => x.level > level)) bad(`output ${t.id} at level ${level} takes data from a deeper level`);
    for (const r of out) if (r.level > top && r.level < level && r.tables.some((u) => overlaps(u, t))) bad(`output ${t.id} would sit below run ${r.id} (level ${r.level}) holding newer versions of its keys`);
  }
  return { l0: l0.slice(0, l0.length - n), runs: out, retired: inputs.map((x) => x.t.key) };
}

/** Tables of a view in read order: L0 newest first, then runs by level. */
export const allTables = (l0: readonly SstRef[], runs: readonly SortedRun[]) => [...l0, ...runs.flatMap((r) => r.tables)];
