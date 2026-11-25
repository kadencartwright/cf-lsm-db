/**
 * Phase 2 / D7: compaction strategy simulator (dev only; production compaction is
 * unchanged). Real SSTs (SstBuilder), the real merge and retention
 * (mergeSources + retain) and real table reads (TableReader) on a counting memory
 * store; only the planners are prototypes.
 *
 *   pnpm --filter @slate/lsm-r2-db compaction-sim [-- ingestMiB=160 keys=1000000]
 *
 * Strategies
 *   current  L0 + one L1 run: the oldest L0 tables (<= 64 MiB) merge with every
 *            overlapping L1 table (today's planner).
 *   leveled  L0 + L1..Ln, L1 target 32 MiB, fanout 10. L0 -> L1 as today; Li -> Li+1
 *            one table at a time (round-robin by key) plus its overlap in Li+1.
 *   leveled+move  the same, plus trivial moves: tables (or an L0 batch) that overlap
 *            nothing in the next level are re-linked there without a rewrite.
 *   tiered   SlateDB-style size-tiered sorted runs: L0 (4 tables) -> a new run;
 *            merge 4..8 adjacent runs whose largest <= 4 x smallest.
 *   hybrid   lazy leveling: tiered runs above one bottom run; the upper runs merge
 *            into the bottom run once they hold >= 1/10 of it.
 * Workloads: uniform overwrites, hot overwrites (90% to 1% of keys), append-only,
 * delete-heavy (30% deletes). Flushes at 2 MiB, compaction keeps up (runs
 * inline). Tombstones are dropped only when an output is bottommost.
 *
 * Measured per (strategy, workload): write amplification (compaction bytes
 * written / user bytes ingested), space amplification (table bytes / the same
 * data fully compacted), jobs and job input sizes, compaction CPU, R2 operations
 * and list-price cost per GiB ingested, runs probed and data-block GETs per
 * point read (tails resident), block GETs per 20-key scan, and correctness of
 * every sampled key against an oracle (catches resurrected deletes).
 */
import { join, resolve } from "node:path";
import { Effect, FileSystem } from "effect";
import { compareBytes, fromUtf8, utf8 } from "../src/core/bytes.ts";
import { mergeSources, retain, visible } from "../src/core/merge.ts";
import { collect, type Pull } from "../src/core/pull.ts";
import { SstBuilder, type SstRef } from "../src/core/sst.ts";
import { countingStore, memStore } from "../src/core/store.ts";
import { type CacheEntry, iterateRun, RangeCache, type ReadError, TableReader } from "../src/core/tables.ts";
import type { Version } from "../src/core/types.ts";
import { runLocal } from "./local.ts";

const arg = (k: string, d: number) => Number(process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d);
const INGEST = arg("ingestMiB", 160) * 2 ** 20;
const KEYS = arg("keys", 1_000_000);
const FLUSH = 2 << 20;
const TABLE = 4 << 20;
const BLOCK = 4096;
const BLOOM = 10;
const RA = 1 << 20;
const L0_TRIGGER = 4;
const L0_MAX_INPUT = 64 << 20;
const L1_TARGET = 32 << 20;
const FANOUT = 10;
const PRICE = { put: 4.5e-6, get: 0.36e-6, cpuMs: 0.02e-6 };
const MAX = Number.MAX_SAFE_INTEGER;

type Run = SstRef[]; // sorted, non-overlapping
interface State {
  l0: SstRef[]; // newest first
  runs: Run[]; // newest/top first; leveled: runs[i] = L(i+1); current: [L1]; hybrid: last = bottom
}
type Planner = (s: State, sim: Sim) => Effect.Effect<boolean, ReadError>;

const keyOf = (i: number) => `k/${String(i).padStart(9, "0")}`;
const hexOf = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
const overlaps = (t: SstRef, lo: string, hi: string) => t.maxKey >= lo && t.minKey <= hi;
const bytesOf = (r: readonly SstRef[]) => r.reduce((a, t) => a + t.bytes, 0);
const span = (ts: readonly SstRef[]) => [ts.reduce((m, t) => (t.minKey < m ? t.minKey : m), "￿"), ts.reduce((m, t) => (t.maxKey > m ? t.maxKey : m), "")] as const;
const sortRun = (r: SstRef[]) => r.sort((a, b) => (a.minKey < b.minKey ? -1 : 1));

class Sim {
  readonly mem = memStore();
  readonly store = countingStore(this.mem);
  private n = 0;
  stats = { jobs: 0, jobInputs: [] as number[], compWritten: 0, compRead: 0, compGets: 0, compPuts: 0, flushPuts: 0, flushBytes: 0, cpuMs: 0, maxRuns: 0 };

  constructor(readonly name: string) {}

  put(bytes: Uint8Array, minKey: string, maxKey: string, meta: { count: number; minSeq: number; maxSeq: number; tailOffset: number; footerCrc: number }) {
    const key = `sim/${this.name}/${String(this.n++).padStart(8, "0")}.sst`;
    return this.store.put(key, bytes).pipe(Effect.as({ id: key, key, bytes: bytes.length, tailOffset: meta.tailOffset, footerCrc: meta.footerCrc, count: meta.count, minKey, maxKey, minSeq: meta.minSeq, maxSeq: meta.maxSeq } satisfies SstRef));
  }

  /** Merge sources (newest first) into a sorted run of tables; delete the inputs. */
  merge(sources: readonly Run[], bottommost: boolean): Effect.Effect<Run, ReadError> {
    const self = this;
    return Effect.gen(function* () {
      const inputs = sources.flat();
      const inBytes = bytesOf(inputs);
      const r0 = self.store.counts.bytesRead;
      const g0 = self.store.counts.rangeGet + self.store.counts.get;
      const c0 = process.cpuUsage();
      const reader = new TableReader(self.store, new RangeCache(0));
      const merged = mergeSources(sources.map((run) => iterateRun(reader, run, undefined, undefined, RA)));
      const kept = retain(merged, [], bottommost);
      const out: Run = [];
      let b = new SstBuilder(BLOCK, BLOOM);
      const finish = Effect.gen(function* () {
        if (b.entries === 0) return;
        const f = b.finish();
        out.push(yield* self.put(f.bytes, f.meta.minKey, f.meta.maxKey, { ...f.meta, tailOffset: f.tailOffset, footerCrc: f.footerCrc }));
        self.stats.compWritten += f.bytes.length;
        self.stats.compPuts++;
        b = new SstBuilder(BLOCK, BLOOM);
      });
      for (;;) {
        const c = yield* kept;
        if (c === undefined) break;
        for (const v of c) {
          if (b.approxBytes >= TABLE && b.lastKey && compareBytes(b.lastKey, v.key) !== 0) yield* finish;
          b.add(v);
        }
      }
      yield* finish;
      const cpu = process.cpuUsage(c0);
      self.stats.cpuMs += (cpu.user + cpu.system) / 1000;
      self.stats.compRead += self.store.counts.bytesRead - r0;
      self.stats.compGets += self.store.counts.rangeGet + self.store.counts.get - g0;
      self.stats.jobs++;
      self.stats.jobInputs.push(inBytes);
      yield* self.store.delete(inputs.map((t) => t.key));
      return out;
    });
  }

  flush(entries: [string, { seq: number; v: string | null }][]): Effect.Effect<SstRef, ReadError> {
    const b = new SstBuilder(BLOCK, BLOOM);
    for (const [k, e] of entries) b.add({ key: utf8(k), seq: e.seq, value: e.v === null ? null : utf8(e.v) });
    const f = b.finish();
    this.stats.flushPuts++;
    this.stats.flushBytes += f.bytes.length;
    return this.put(f.bytes, f.meta.minKey, f.meta.maxKey, { ...f.meta, tailOffset: f.tailOffset, footerCrc: f.footerCrc });
  }
}

// ---------------- planners ----------------

/** The oldest L0 tables up to the input bound (oldest first in the array returned newest first). */
const l0Batch = (s: State) => {
  const out: SstRef[] = [];
  let bytes = 0;
  for (let i = s.l0.length - 1; i >= 0; i--) {
    if (out.length && bytes + s.l0[i]!.bytes > L0_MAX_INPUT) break;
    out.unshift(s.l0[i]!);
    bytes += s.l0[i]!.bytes;
  }
  return out;
};
const deeperOverlap = (s: State, from: number, lo: string, hi: string) => s.runs.slice(from).some((r) => r.some((t) => overlaps(t, lo, hi)));

/** Merge an L0 batch into run `target` (its overlapping tables), replacing them. */
const l0Into = (s: State, sim: Sim, target: number) =>
  Effect.gen(function* () {
    const batch = l0Batch(s);
    const [lo, hi] = span(batch);
    const run = s.runs[target] ?? [];
    const over = run.filter((t) => overlaps(t, lo, hi));
    const out = yield* sim.merge([...batch.map((t) => [t]), over], !deeperOverlap(s, target + 1, lo, hi));
    s.l0 = s.l0.filter((t) => !batch.includes(t));
    s.runs[target] = sortRun([...run.filter((t) => !over.includes(t)), ...out]);
  });

const current: Planner = (s, sim) =>
  Effect.gen(function* () {
    if (s.l0.length < L0_TRIGGER) return false;
    yield* l0Into(s, sim, 0);
    return true;
  });

const cursors = new Map<number, string>();
let moves = 0;
const leveledWith = (trivialMoves: boolean): Planner => (s, sim) =>
  Effect.gen(function* () {
    if (s.l0.length >= L0_TRIGGER) {
      const batch = l0Batch(s);
      const disjoint = batch.every((a, i) => batch.every((b, j) => i === j || !overlaps(a, b.minKey, b.maxKey)));
      if (trivialMoves && disjoint && !(s.runs[0] ?? []).some((t) => batch.some((b) => overlaps(t, b.minKey, b.maxKey)))) {
        s.l0 = s.l0.filter((t) => !batch.includes(t));
        s.runs[0] = sortRun([...(s.runs[0] ?? []), ...batch]);
        moves += batch.length;
        return true;
      }
      yield* l0Into(s, sim, 0);
      return true;
    }
    // The level furthest over its target compacts one table (round-robin by key) into the next level.
    let best = -1;
    let score = 1;
    for (let i = 0; i < s.runs.length; i++) {
      const sc = bytesOf(s.runs[i]!) / (L1_TARGET * FANOUT ** i);
      if (sc > score) [best, score] = [i, sc];
    }
    if (best < 0) return false;
    const run = s.runs[best]!;
    const after = cursors.get(best) ?? "";
    const pick = run.find((t) => t.minKey > after) ?? run[0]!;
    cursors.set(best, pick.maxKey);
    const next = s.runs[best + 1] ?? [];
    const over = next.filter((t) => overlaps(t, pick.minKey, pick.maxKey));
    if (trivialMoves && over.length === 0) {
      s.runs[best] = run.filter((t) => t !== pick);
      s.runs[best + 1] = sortRun([...next, pick]);
      moves++;
      return true;
    }
    const out = yield* sim.merge([[pick], over], !deeperOverlap(s, best + 2, pick.minKey, pick.maxKey));
    s.runs[best] = run.filter((t) => t !== pick);
    s.runs[best + 1] = sortRun([...next.filter((t) => !over.includes(t)), ...out]);
    return true;
  });

/** A window of 4..8 adjacent runs (within `[from, to)`) whose largest <= 4 x smallest; newest windows first. */
const tierWindow = (runs: Run[], from: number, to: number) => {
  for (let i = from; i < to; i++)
    for (let n = Math.min(8, to - i); n >= 4; n--) {
      const sizes = runs.slice(i, i + n).map(bytesOf);
      if (Math.max(...sizes) <= 4 * Math.min(...sizes)) return [i, n] as const;
    }
  return null;
};

const tiered: Planner = (s, sim) =>
  Effect.gen(function* () {
    if (s.l0.length >= L0_TRIGGER) {
      const batch = l0Batch(s);
      const out = yield* sim.merge(batch.map((t) => [t]), s.runs.length === 0 && s.l0.length === batch.length);
      s.l0 = s.l0.filter((t) => !batch.includes(t));
      s.runs.unshift(out);
      return true;
    }
    const w = tierWindow(s.runs, 0, s.runs.length);
    if (!w) return false;
    const [i, n] = w;
    const out = yield* sim.merge(s.runs.slice(i, i + n), i + n === s.runs.length);
    s.runs.splice(i, n, out);
    return true;
  });

const hybrid: Planner = (s, sim) =>
  Effect.gen(function* () {
    if (s.l0.length >= L0_TRIGGER) {
      const batch = l0Batch(s);
      const out = yield* sim.merge(batch.map((t) => [t]), s.runs.length === 0 && s.l0.length === batch.length);
      s.l0 = s.l0.filter((t) => !batch.includes(t));
      s.runs.unshift(out);
      return true;
    }
    if (s.runs.length < 2) return false;
    const bottom = s.runs.length - 1;
    const upper = bytesOf(s.runs.slice(0, bottom).flat());
    // Upper runs fold into the bottom run once they hold >= 1/10 of it (a leveled bottom).
    if (upper * FANOUT >= bytesOf(s.runs[bottom]!)) {
      const out = yield* sim.merge(s.runs, true);
      s.runs = [out];
      return true;
    }
    const w = tierWindow(s.runs, 0, bottom);
    if (!w) return false;
    const [i, n] = w;
    const out = yield* sim.merge(s.runs.slice(i, i + n), false);
    s.runs.splice(i, n, out);
    return true;
  });

// ---------------- workloads ----------------

type Op = { k: number; del: boolean };
interface Workload {
  name: string;
  next: (r: () => number, i: number) => Op;
}
const WORKLOADS: Workload[] = [
  { name: "uniform", next: (r) => ({ k: Math.floor(r() * KEYS), del: false }) },
  { name: "hot", next: (r) => ({ k: r() < 0.9 ? Math.floor(r() * (KEYS / 100)) : Math.floor(r() * KEYS), del: false }) },
  { name: "append", next: (_r, i) => ({ k: i, del: false }) },
  { name: "delete-heavy", next: (r) => ({ k: Math.floor(r() * KEYS), del: r() < 0.3 }) },
];
const ONLY_W = process.argv.find((a) => a.startsWith("workloads="))?.split("=")[1]?.split(",");
const ONLY_S = process.argv.find((a) => a.startsWith("strategies="))?.split("=")[1]?.split(",");
const STRATEGIES_ALL: [string, Planner][] = [
  ["current", current],
  ["leveled", leveledWith(false)],
  ["leveled+move", leveledWith(true)],
  ["tiered", tiered],
  ["hybrid", hybrid],
];
const STRATEGIES = STRATEGIES_ALL.filter(([n]) => !ONLY_S || ONLY_S.includes(n));

/** Reads with tails resident and no block cache: block GETs are what an uncached read costs. */
class TailsOnly extends RangeCache {
  tails = new Set<string>();
  override set(k: string, v: unknown, w: number, extra?: { raw?: Uint8Array; admitted?: boolean }): CacheEntry | undefined {
    return this.tails.has(k) ? super.set(k, v, w, extra) : undefined;
  }
}

const program = Effect.gen(function* () {
  const rows: Record<string, unknown>[] = [];
  for (const wl of WORKLOADS.filter((w) => !ONLY_W || ONLY_W.includes(w.name)))
    for (const [name, plan] of STRATEGIES) {
      cursors.clear();
      moves = 0;
      const sim = new Sim(`${wl.name}-${name}`);
      const s: State = { l0: [], runs: [] };
      const oracle = new Map<number, string | null>();
      let seed = 12345;
      const r = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
      let memtable = new Map<string, { seq: number; v: string | null }>();
      let memBytes = 0;
      let ingested = 0;
      let seq = 0;
      let i = 0;
      while (ingested < INGEST) {
        const op = wl.next(r, i++);
        const k = keyOf(op.k);
        const v = op.del ? null : `v${seq}-`.padEnd(100, "x");
        memtable.set(k, { seq: ++seq, v });
        oracle.set(op.k, v);
        const n = k.length + (v?.length ?? 0) + 12;
        memBytes += n;
        ingested += k.length + (v?.length ?? 0);
        if (memBytes >= FLUSH) {
          s.l0.unshift(yield* sim.flush([...memtable].sort((a, b) => (a[0] < b[0] ? -1 : 1))));
          memtable = new Map();
          memBytes = 0;
          while (yield* plan(s, sim));
          sim.stats.maxRuns = Math.max(sim.stats.maxRuns, s.l0.length + s.runs.filter((x) => x.length).length);
        }
      }
      if (memtable.size) s.l0.unshift(yield* sim.flush([...memtable].sort((a, b) => (a[0] < b[0] ? -1 : 1))));
      while (yield* plan(s, sim));

      // ---- reads: tails resident, blocks uncached ----
      const sources: Run[] = [...s.l0.map((t) => [t]), ...s.runs.filter((x) => x.length)];
      const cache = new TailsOnly(1 << 30);
      for (const t of sources.flat()) cache.tails.add(`${t.key}@${t.tailOffset}+${t.bytes - t.tailOffset}`);
      const reader = new TableReader(sim.store, cache);
      for (const t of sources.flat()) yield* reader.tail(t);
      const gets = () => sim.store.counts.rangeGet + sim.store.counts.get;
      let pointGets = 0;
      let probes = 0;
      let wrong = 0;
      const SAMPLE = 2000;
      for (let q = 0; q < SAMPLE; q++) {
        const kk = wl.name === "append" ? Math.floor(r() * i) : Math.floor(r() * KEYS);
        const key = utf8(keyOf(kk));
        const h = hexOf(key);
        const g0 = gets();
        let found: Version | undefined;
        for (const src of sources) {
          const t = src.find((x) => x.minKey <= h && x.maxKey >= h);
          if (!t) continue;
          probes++;
          found = yield* reader.get(t, key, MAX);
          if (found) break;
        }
        pointGets += gets() - g0;
        const want = oracle.get(kk) ?? null;
        const got = found && found.value ? fromUtf8(found.value) : null;
        if (want !== got) wrong++;
      }
      let scanGets = 0;
      for (let q = 0; q < 300; q++) {
        const start = utf8(keyOf(Math.floor(r() * (wl.name === "append" ? i : KEYS))));
        const g0 = gets();
        const pulls: Pull<Version, ReadError>[] = sources.map((run) => iterateRun(reader, run, start, undefined));
        yield* collect(visible(mergeSources(pulls, 21), MAX), 20);
        scanGets += gets() - g0;
      }
      // ---- space: the same data fully compacted ----
      const tableBytes = bytesOf(sources.flat());
      const full = yield* Effect.gen(function* () {
        // A scratch merge of everything (bottommost), sized but not stored.
        const rd = new TableReader(sim.store, new RangeCache(0));
        const kept = retain(mergeSources(sources.map((run) => iterateRun(rd, run, undefined, undefined, RA))), [], true);
        let b = new SstBuilder(BLOCK, BLOOM);
        let bytes = 0;
        for (;;) {
          const c = yield* kept;
          if (c === undefined) break;
          for (const v of c) {
            if (b.approxBytes >= TABLE && b.lastKey && compareBytes(b.lastKey, v.key) !== 0) {
              bytes += b.finish().bytes.length;
              b = new SstBuilder(BLOCK, BLOOM);
            }
            b.add(v);
          }
        }
        if (b.entries) bytes += b.finish().bytes.length;
        return bytes;
      });
      const st = sim.stats;
      const gib = ingested / 2 ** 30;
      const sorted = [...st.jobInputs].sort((a, b) => a - b);
      const cost = st.compPuts * PRICE.put + st.flushPuts * PRICE.put + st.compGets * PRICE.get + st.cpuMs * PRICE.cpuMs;
      const row = {
        workload: wl.name,
        strategy: name,
        ingestedMiB: Math.round(ingested / 2 ** 20),
        writeAmp: +(st.compWritten / ingested).toFixed(2),
        flushAmp: +(st.flushBytes / ingested).toFixed(2),
        spaceAmp: +(tableBytes / Math.max(1, full)).toFixed(2),
        tableMiB: +(tableBytes / 2 ** 20).toFixed(1),
        runsAtEnd: sources.length,
        maxRuns: st.maxRuns,
        jobs: st.jobs,
        jobInputMedianMiB: +((sorted[Math.floor(sorted.length / 2)] ?? 0) / 2 ** 20).toFixed(1),
        jobInputMaxMiB: +((sorted[sorted.length - 1] ?? 0) / 2 ** 20).toFixed(1),
        compactionCpuS: +(st.cpuMs / 1000).toFixed(1),
        r2PutsPerGiB: Math.round((st.compPuts + st.flushPuts) / gib),
        r2GetsPerGiB: Math.round(st.compGets / gib),
        usdPerGiB: +(cost / gib).toFixed(4),
        probesPerPoint: +(probes / SAMPLE).toFixed(2),
        blockGetsPerPoint: +(pointGets / SAMPLE).toFixed(3),
        blockGetsPerScan20: +(scanGets / 300).toFixed(2),
        wrongReads: wrong,
        trivialMoves: moves,
      };
      rows.push(row);
      yield* Effect.logInfo(JSON.stringify(row));
      yield* sim.store.delete([...sim.mem.objects.keys()]);
    }
  const fs = yield* FileSystem.FileSystem;
  const file = join(resolve(import.meta.dirname, "../../.."), "results", `compaction-sim${process.argv.find((a) => a.startsWith("out="))?.split("=")[1] ?? ""}.json`);
  yield* fs.writeFileString(file, JSON.stringify({ at: new Date().toISOString(), note: "in-process simulator: real SST/merge/retention/reads, prototype planners; uniform keys over `keys`", ingestMiB: INGEST / 2 ** 20, keys: KEYS, flushBytes: FLUSH, tableBytes: TABLE, blockBytes: BLOCK, l0Trigger: L0_TRIGGER, l1Target: L1_TARGET, fanout: FANOUT, prices: PRICE, rows }, null, 2));
  yield* Effect.logInfo(`wrote ${file}`);
});

runLocal(program);
